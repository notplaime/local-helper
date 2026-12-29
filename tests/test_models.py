"""在用哪个本地模型（models.py、vision.py）：只有一个，只有命令换得了，读不出来就一个请求都不发；换了不用重启、不重做；等着不算断了，没问成说得出是哪一种。
模型那头是 basalt.py 那个真的 HTTP 服务，上面两个型号。话全是编的。"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import time
from datetime import timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import testdb
from basalt import MISTRAL, MODELS, QWEN, Basalt, status
from conftest import DSN, note, serving
from decision_fixture import terminal
from test_screen_descriptions import Clock, shot

from local_helper import authorization, cli, config, db, models, projections, vision
from local_helper.config import ROOT, Settings
from local_helper.gateway import Gateway, error_code
from local_helper.inference import NotPermitted
from local_helper.models import THINK_TOKENS, Choice, Model, qwen_code
from local_helper.projections import describe, summary, worker
from local_helper.projections.errand import SOURCE as ERRAND
from local_helper.projections.gateway_codes import SOURCE as GW_SOURCE, TURN
from local_helper.projections.registry import REGISTRY
from local_helper.projections.worker import GIVE, POLL, Worker
from local_helper.secretary import GATEWAY, MESSAGE, SERVER, SOURCE as SECRETARY, ledger
from local_helper.vision import STRING, CutOff, ModelChoiceUnreadable, ModelUnavailable, Silent, TooLong, Vision, asking, make_vision, schema

ASK = [{"type": "text", "text": "编的问话"}]
ONE = schema(answer=STRING)


def filled(s: dict):
    """照 Schema 随便填一份。"""
    kind = s["type"][0] if isinstance(s.get("type"), list) else s.get("type")
    if "enum" in s:
        return s["enum"][0]
    return {"object": lambda: {k: filled(v) for k, v in s.get("properties", {}).items()}, "array": list, "string": lambda: "编的", "integer": lambda: 1,
            "number": lambda: 1, "boolean": lambda: False}[kind]()


def said(model: str, body: dict) -> dict:
    return filled(body["response_format"]["json_schema"]["schema"])


@pytest.fixture()
def basalt():
    s = Basalt(said, loaded=MISTRAL)
    yield s
    s.shutdown()
    s.server_close()


def choosing(tmp_path: Path, basalt: Basalt, default: str = MISTRAL) -> Vision:
    return Vision(basalt.url, default, choice=tmp_path / "choice.json")


# ───────────── 只有一个，只有命令换得了 ─────────────

def test_the_choice_is_one_file_read_every_time(tmp_path, basalt):
    """没有文件：.env 里的那个。换型号不用重启：别的进程写了文件，下一个请求就用新的，跟着结果存的也是它；重新起来还在。"""
    v = choosing(tmp_path, basalt)
    assert v.model == MISTRAL and v.ask(ASK, schema=ONE)[1]["model"] == MISTRAL
    Choice(tmp_path / "choice.json", "别的").use(QWEN)                                # 另一个进程里的 local-helper model use
    assert v.model == QWEN and v.ask(ASK, schema=ONE)[1]["model"] == QWEN
    assert (tmp_path / "choice.json").read_text() == json.dumps({"model": QWEN}) and [p.name for p in tmp_path.iterdir()] == ["choice.json"]
    assert choosing(tmp_path, basalt).model == QWEN
    (tmp_path / "choice.json").unlink()
    v.ping()
    assert [b["model"] for b in basalt.asked] == [MISTRAL, QWEN, MISTRAL]


def test_dying_while_switching_keeps_the_old_one(tmp_path, monkeypatch):
    c = Choice(tmp_path / "choice.json", "x")
    c.use(MISTRAL)
    monkeypatch.setattr(models.os, "replace", lambda *a: (_ for _ in ()).throw(OSError("断在这里")))
    with pytest.raises(OSError):
        c.use(QWEN)
    assert c.read() == MISTRAL


BROKEN = {"以前的格式": json.dumps({"default": QWEN, "jobs": {}}), "以前的格式，单独定过": json.dumps({"default": MISTRAL, "jobs": {"summary": QWEN}}),
          "两样都有": json.dumps({"model": MISTRAL, "jobs": {"summary": QWEN}}), "写了两遍": f'{{"model": "{MISTRAL}", "model": "{QWEN}"}}',
          "只写了一半": '{"model": "mist', "空的": "", "只有空白": " \n", "不是 JSON": MISTRAL, "只有名字": json.dumps(MISTRAL), "一对一对的": json.dumps([["model", MISTRAL]]),
          "没有名字": '{"model": ""}', "不是字": '{"model": 5}', "null": "null", "空的对象": "{}", "大写": json.dumps({"Model": MISTRAL}), "不是 UTF-8": b'{"model": "\xff"}'}


def broken(path: Path, text: str | bytes) -> None:
    path.write_bytes(text if isinstance(text, bytes) else text.encode())


@pytest.mark.parametrize("text", BROKEN.values(), ids=BROKEN)
def test_a_choice_that_cannot_be_read_asks_nothing(tmp_path, text):
    """文件在，可不是正好 {"model": 型号}：一个请求都不发，状态也不看；不退回 .env 的，不用加载着的。说得出怎么修。"""
    came = []
    v = Vision("http://x/v1", MISTRAL, choice=tmp_path / "choice.json", transport=httpx.MockTransport(lambda r: came.append(r) or httpx.Response(200, json={})))
    broken(tmp_path / "choice.json", text)
    for ask in (lambda: v.ask(ASK, schema=ONE), lambda: list(v.stream(ASK, 10, {}, schema=ONE)), v.ping, v.status, lambda: v.tokens("字"), lambda: v.room(10), lambda: v.spec,
                lambda: asking(v, lambda: v.ask(ASK, schema=ONE), 3)):
        with pytest.raises(ModelChoiceUnreadable, match="什么都没问.*local-helper model use"):
            ask()
    assert came == [] and v.model is None
    v.choice.use(MISTRAL)
    assert v.model == MISTRAL


def test_a_choice_that_may_not_be_opened_asks_nothing(tmp_path, basalt):
    v = choosing(tmp_path, basalt)
    v.choice.use(MISTRAL)
    (tmp_path / "choice.json").chmod(0)
    with pytest.raises(ModelChoiceUnreadable):
        v.ping()
    (tmp_path / "choice.json").unlink()
    (tmp_path / "choice.json").mkdir()
    with pytest.raises(ModelChoiceUnreadable):
        v.ping()
    assert basalt.asked == []


@pytest.fixture()
def run(tmp_path, basalt, monkeypatch, capsys):
    """local-helper model …，项目目录是 tmp_path：.env 里写着地址和 MISTRAL，选过的记在 choice.json。返回（退出码，打出来的）。"""
    (tmp_path / ".env").write_text(f"LOCAL_HELPER_VISION_URL={basalt.url}\nLOCAL_HELPER_VISION_MODEL={MISTRAL}\nLOCAL_HELPER_MODEL_CHOICE={tmp_path / 'choice.json'}\n")
    for m in (cli, config):
        monkeypatch.setattr(m, "ROOT", tmp_path)
    monkeypatch.setenv("LOCAL_HELPER_VISION_MODEL", QWEN)                                # 终端里留着的旧型号不算：照 .env，和常驻服务一样
    return lambda *a: (cli.main(["model", *a]), capsys.readouterr())


def test_the_command(tmp_path, basalt, run):
    f = tmp_path / "choice.json"
    code, out = run()
    assert code == 0 and f"在用的：{MISTRAL}\n" in out.out and "加载着的不是它" not in out.out
    (mine,) = [x for x in out.out.splitlines() if x.strip().startswith(MISTRAL)]
    assert all(x in mine for x in ("加载着", "65,536", "能看图", "low、high、max（关不掉）")) and "524,288" in out.out
    code, out = run("use", "没有这个型号")
    assert code == 1 and "服务上没有" in out.err and MISTRAL in out.err and not f.exists()
    for args in (["use", QWEN, "--for", "summary"], ["reset"], ["use"]):                 # 只有这一种换法
        with pytest.raises(SystemExit):
            run(*args)
    code, out = run("use", QWEN)
    assert code == 0 and Choice(f, MISTRAL).read() == QWEN and f"加载着的不是它，是 {MISTRAL}" in out.out
    assert run("use", MISTRAL)[0] == 0 and Choice(f, "x").read() == MISTRAL
    assert run("settings", str(tmp_path / "run/qwen-code.json"))[1].out == f"{MISTRAL}\n"
    broken(f, BROKEN["以前的格式，单独定过"])
    code, out = run()
    assert code == 1 and "什么都没问" in out.err and "524,288" in out.out and "在用的" not in out.out      # 有哪几个照样看得到，好重新定
    code, out = run("settings", str(tmp_path / "again.json"))
    assert code == 1 and out.out == "" and not (tmp_path / "again.json").exists()                    # ./ask、./do 不起
    assert run("use", MISTRAL)[0] == 0 and Choice(f, "x").read() == MISTRAL
    assert basalt.asked == [] and basalt.loads == []                                 # 看、换都不碰模型
    basalt.shutdown()
    basalt.server_close()
    code, out = run()
    assert code == 1 and "连不上模型" in out.err and out.out == f"在用的：{MISTRAL}\n"
    assert run("use", QWEN)[0] == 1 and Choice(f, "x").read() == MISTRAL                 # 看不到有没有它：不换


def test_a_broken_choice_is_put_right_while_a_window_is_open(tmp_path, run):
    """开着的 ./ask、./do 用的是哪个，记在它们占着的那把锁里：选的那个文件读不懂了，照样定得回同一个；换成别的还是不行。"""
    f = tmp_path / "choice.json"
    run("use", QWEN)
    for name in (QWEN, MISTRAL):                                                     # 以前开过、关了的不算
        assert run("use", name)[0] == 0
        with open(f.with_suffix(".open"), "a+") as window:                           # 脚本开着的描述符 9
            assert run("settings", str(tmp_path / "qwen-code.json"), "--hold", str(window.fileno()))[0] == 0
            other = MISTRAL if name == QWEN else QWEN
            for text in (json.dumps({"model": name}), "{}", ""):
                broken(f, text)
                code, out = run("use", other)
                assert code == 1 and "/quit" in out.err and name in out.err and f.read_text() == text
                assert run("use", name)[0] == 0 and Choice(f).read() == name


def test_only_the_file_names_the_model(tmp_path, monkeypatch):
    """型号只照 .env 那个文件里的：终端里以前读进来的旧型号不算，不管哪个命令、哪个脚本、./do 的关卡。文件里没写、没有这个文件：就是没有，什么都不问。"""
    monkeypatch.setattr(config, "ROOT", tmp_path)
    now = lambda: make_vision(Settings.from_env({"LOCAL_HELPER_VISION_URL": "http://x/v1", "LOCAL_HELPER_VISION_MODEL": QWEN})).model           # noqa: E731
    assert now() is None
    (tmp_path / ".env").write_text(f"LOCAL_HELPER_VISION_MODEL={MISTRAL}\n")
    assert now() == MISTRAL
    (tmp_path / ".env").write_text("LOCAL_HELPER_VISION_URL=http://x/v1\n")
    assert now() is None


def test_an_edited_env_counts_for_everyone_at_once(tmp_path, monkeypatch, basalt):
    """没有选过：照 .env 现在写的。改了它，跑着的服务和后起的命令用的还是同一个，不会各问各的、来回挤。那一行没了：什么都不问，说得出怎么办。"""
    monkeypatch.setattr(config, "ROOT", tmp_path)
    started = lambda: make_vision(Settings.from_env({"LOCAL_HELPER_VISION_URL": basalt.url}))           # noqa: E731
    (tmp_path / ".env").write_text(f"LOCAL_HELPER_VISION_MODEL={MISTRAL}\n")
    service = started()
    service.ping()
    (tmp_path / ".env").write_text(f"LOCAL_HELPER_VISION_MODEL={QWEN}\n")
    command = started()
    for v in (service, command) * 2:
        v.ping()
    assert [b["model"] for b in basalt.asked] == [MISTRAL, *[QWEN] * 4] and basalt.loads == [QWEN]
    (tmp_path / ".env").write_text("# 没了\n")
    n = len(basalt.named)
    with pytest.raises(ModelChoiceUnreadable, match="什么都没问.*local-helper model use"):
        service.ping()
    assert len(basalt.named) == n


@pytest.fixture()
def worktree(tmp_path, basalt, monkeypatch):
    """（主目录，它的一个 worktree），真的 git 建的。主目录有 .env；worktree 里没有，和子代理用的一样。终端里留着 Qwen。"""
    main, tree = tmp_path / "main", tmp_path / "tree"
    for args in (["init", "-q", main], ["-C", main, "-c", "user.name=x", "-c", "user.email=x@x", "commit", "-q", "--allow-empty", "-m", "x"], ["-C", main, "worktree", "add", "-q", tree]):
        subprocess.run(["git", *args], check=True, capture_output=True)
    for d in (main, tree):
        for name in ("local_helper", "scripts"):
            shutil.copytree(ROOT / name, d / name, ignore=shutil.ignore_patterns("__pycache__"))
        shutil.copy(ROOT / "ask", d), shutil.copy(ROOT / "qwen-mcp.json", d)
        (d / ".venv").symlink_to(ROOT / ".venv")
    (main / "data").mkdir()
    (main / ".env").write_text(f"LOCAL_HELPER_VISION_URL={basalt.url}\nLOCAL_HELPER_VISION_MODEL={MISTRAL}\n")
    monkeypatch.delenv("LOCAL_HELPER_MODEL_CHOICE")
    for k, v in {"VISION_URL": basalt.url, "VISION_MODEL": QWEN}.items():
        monkeypatch.setenv(f"LOCAL_HELPER_{k}", v)
    return main, tree


def python(d: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([".venv/bin/python", *args], cwd=d, env={**os.environ, "PYTHONPATH": str(d)}, capture_output=True, text=True, timeout=60)


def test_a_worktree_asks_the_one_in_use(worktree, basalt):
    """子代理的 worktree 里起的评测：问的是主目录在用的那一个，没选过、选过都是。终端里留着的旧型号不算；worktree 自己记不下另一个，在那儿也换不了。"""
    main, tree = worktree
    python(tree, "scripts/summary_eval.py")
    assert basalt.loads == [] and {n.model for n in basalt.named if n.raw} == {MISTRAL}
    r = python(tree, "-m", "local_helper.cli", "model", "use", QWEN)
    assert r.returncode == 1 and str(main) in r.stderr and not list(tmp for d in (main, tree) for tmp in d.glob("data/model-choice.json"))
    n = len(basalt.named)
    assert python(main, "-m", "local_helper.cli", "model", "use", QWEN).returncode == 0
    python(tree, "scripts/summary_eval.py")
    assert {n.model for n in basalt.named[n:] if n.raw} == {QWEN}
    (main / "data/model-choice.json").write_text("{}")
    n = len(basalt.named)
    assert "local-helper model use" in python(tree, "scripts/summary_eval.py").stderr and len(basalt.named) == n


def test_a_window_in_a_worktree_holds_the_same_lock(worktree, tmp_path):
    """worktree 里开着的 ./ask 用的也是主目录的那一个：开着的时候，主目录里换不了。"""
    main, tree = worktree
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin/qwen").write_text(f"#!/bin/sh\ncd '{main}' && PYTHONPATH= .venv/bin/python -m local_helper.cli model use {QWEN} >&2\necho $? \"$@\"\n")
    (tmp_path / "bin/qwen").chmod(0o755)
    r = subprocess.run([tree / "ask", "编的"], env={**os.environ, "PYTHONPATH": "", "PATH": f"{tmp_path}/bin:/usr/bin:/bin"}, capture_output=True, text=True, timeout=60)
    assert r.stdout.startswith("1 ") and f"-m {MISTRAL} " in r.stdout and "/quit" in r.stderr, r.stdout + r.stderr
    assert python(main, "-m", "local_helper.cli", "model", "use", QWEN).returncode == 0


def test_a_model_that_cannot_see_is_not_used(tmp_path, monkeypatch, capsys):
    v = Vision("http://x/v1", "看得见的", choice=tmp_path / "choice.json", transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"data": [
        {"id": "看得见的"}, {"id": "看不见的", "architecture": {"input_modalities": ["text"]}}]})))
    assert cli.model(SimpleNamespace(do="use", name="看不见的"), v) == 1 and "不能看图" in capsys.readouterr().err and v.model == "看得见的"


def test_what_a_model_can_do_comes_from_the_server():
    qwen, mistral = (Model(n, c, True, e, "high", "loaded") for n, c, e in ((QWEN, 524_288, ("none", "low", "high", "xhigh")), (MISTRAL, 65_536, ("low", "high", "max"))))
    assert [qwen.effort(x) for x in ("none", "low", "medium", "max")] == ["none", "low", "low", "xhigh"]
    assert [mistral.effort(x) for x in ("none", "low", "medium", "xhigh")] == ["low", "low", "low", "high"]
    assert (qwen.thinking("none"), qwen.thinking("low"), mistral.thinking("none")) == (0, THINK_TOKENS, THINK_TOKENS)
    assert mistral.room(8000, "none") == 40_000 - 512 and Model("小的", 16_384, None, (), None, "").room(1024, "low") == 16_384 - 1024 - THINK_TOKENS - 512
    assert Model.read({"id": "x", "architecture": {"input_modalities": []}}).images is None and Model.read({"id": "x", "architecture": {"input_modalities": ["text"]}}).images is False
    bare = Model.read({"id": "没见过的"})
    assert (bare.context, bare.images, bare.efforts, bare.effort("low")) == (None, None, (), None) and bare.room(1024, "none") > 30_000


def texts(x) -> list[str]:
    """里面每一个字符串。"""
    return [x] if isinstance(x, str) else [t for y in (x.values() if isinstance(x, dict) else x if isinstance(x, list) else ()) for t in texts(y)]


def test_settings_for_qwen_code():
    """./ask、./do：多长的上下文、几档思考照服务说的，它自己知道到哪儿该压缩。排队、换型号要等好几分钟：它不能当断了。
    它数汉字数少了，照平常留 3.2 万给回答，4 万多 token 的提示就超过 6.5 万的上下文、被拒：回答最多占四分之一。
    能另选型号的每一样都写着（空的是没有），不然照用户自己那份 ~/.qwen/settings.json 里的。使用统计也在这里关：两个都不发。"""
    d = qwen_code(Model(MISTRAL, 65_536, True, ("low", "high", "max"), "high", "loaded"), "http://x/v1", None)
    (p,) = d["modelProviders"]["openai"]
    assert (d["model"]["name"], p["id"], p["baseUrl"], p["generationConfig"]["contextWindowSize"]) == (MISTRAL, MISTRAL, "http://x/v1", 65_536)
    assert int(d["env"]["QWEN_STREAM_IDLE_TIMEOUT_MS"]) >= 1_800_000 and d["env"]["QWEN_STREAM_MAX_LIFETIME_MS"] == "0"
    assert d["env"]["QWEN_CODE_MAX_OUTPUT_TOKENS"] == str(65_536 // 4)
    assert p["capabilities"]["reasoning"] | {"efforts": ["low", "high", "max"], "defaultEffort": "high", "canDisable": False} == p["capabilities"]["reasoning"]
    assert {d[k] for k in ("fastModel", "compactionModel", "imageModel", "videoModel", "voiceModel", "advisorModel", "modelFallbacks")} == {""}
    assert d["visionModel"] == d["batch"]["model"] == MISTRAL and d["agents"] == {"builtin": {"exploreModel": "inherit"}, "allowedGrades": []}
    assert d["privacy"] == {"usageStatisticsEnabled": False} and d["tools"]["webSearch"]["enabled"] is False and not any("qwen4" in x for x in texts(d))
    big = qwen_code(Model(QWEN, 524_288, True, ("none", "low", "high", "xhigh"), "high", "loaded"), "http://x/v1", "k")
    (q,) = big["modelProviders"]["openai"]
    assert "QWEN_CODE_MAX_OUTPUT_TOKENS" not in big["env"]
    assert q["capabilities"]["reasoning"]["efforts"] == ["low", "high", "xhigh"] and "canDisable" not in q["capabilities"]["reasoning"]
    (bare,) = qwen_code(Model.read({"id": "没见过的"}), "http://x/v1", None)["modelProviders"]["openai"]
    assert bare["capabilities"] == {"vision": False} and "contextWindowSize" not in bare["generationConfig"]


@pytest.mark.skipif(not shutil.which("qwen"), reason="没装 Qwen Code")
@pytest.mark.parametrize("folder", ["", "errand"])
def test_a_plain_qwen_in_this_folder_asks_no_model(tmp_path, basalt, folder):
    """这两个目录里直接敲 qwen（不经 ./ask、./do）：用户自己的设置里写着别的型号，也一个请求都不发。"""
    (tmp_path / ".qwen").mkdir()
    (tmp_path / ".qwen/settings.json").write_text(json.dumps({
        "$version": 4, "security": {"auth": {"selectedType": "openai"}}, "general": {"enableAutoUpdate": False}, "env": {"HIS_KEY": "x"},
        "model": {"name": QWEN, "baseUrl": basalt.url}, "fastModel": QWEN, "modelFallbacks": QWEN,
        "modelProviders": {"openai": [{"id": QWEN, "baseUrl": basalt.url, "envKey": "HIS_KEY"}]}}))
    env = {"HOME": str(tmp_path), "PATH": os.environ["PATH"], "LANG": "en_US.UTF-8", "QWEN_CODE_SKIP_UPDATE_CHECK_ONCE": "1", "NO_PROXY": "*", "no_proxy": "*",
           "ERRAND_RUN": str(tmp_path / "run")}
    run = lambda cwd: subprocess.run([shutil.which("qwen"), "-p", "编的问话"], cwd=cwd, env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)      # noqa: E731
    r = run(ROOT / folder)
    assert basalt.asked == [] and "Connection error" in r.stdout + r.stderr, r
    run(tmp_path)
    assert {b["model"] for b in basalt.asked} == {QWEN}                              # 别的目录照他自己的：上面不是因为没连上


# ───────────── 问一次 ─────────────

def test_thinking_does_not_eat_the_answer(tmp_path, basalt):
    """关不掉思考的型号：思考的另加，回答不断在半截；想要的档位写成它有的。记下的型号是真写了它的那个。"""
    v = choosing(tmp_path, basalt)
    for name, effort, most in ((MISTRAL, "low", 40 + THINK_TOKENS), (QWEN, "none", 40)):
        v.choice.use(name)
        ans, usage, _ = v.ask(ASK, 40, schema=ONE)
        body = basalt.asked[-1]
        assert ans == {"answer": "编的"} and usage["prompt_tokens"] == 4 and usage["model"] == body["model"] == name
        assert (body["reasoning_effort"], body["max_tokens"]) == (effort, most)
    v.choice.use(MISTRAL)
    with pytest.raises(CutOff):
        list(v._pieces(v.spec, ASK, 40, {}, None, ONE, "none"))                      # 不另加就是这样


def test_waiting_is_not_failing(tmp_path, basalt, monkeypatch):
    """排队、换型号比 SILENCE 长得多：keep-alive 来着就一直等，答得出来。什么都不来才是断了。"""
    monkeypatch.setattr(vision, "SILENCE", 0.3)
    basalt.load_s, basalt.loaded = 1.0, QWEN
    v, got = choosing(tmp_path, basalt), []
    both = [threading.Thread(target=lambda: got.append(v.ask(ASK, schema=ONE)[0])) for _ in range(2)]
    for t in both:
        t.start()
        time.sleep(0.1)
    for t in both:
        t.join(10)
    assert got == [{"answer": "编的"}] * 2 and basalt.loads == [MISTRAL]
    basalt.mute = True
    with pytest.raises(Silent, match="没有动静"):
        v.ask(ASK, schema=ONE)


def test_a_refusal_says_why(tmp_path, basalt):
    v = choosing(tmp_path, basalt)
    long = [{"type": "text", "text": "长" * 60_000}]
    with pytest.raises(TooLong, match="太长"):
        v.ask(long, 1024, schema=ONE)
    assert basalt.asked == []
    with pytest.raises(TooLong):                                                     # 是这一件的错：模型好着
        asking(v, lambda: v.ask(long, 1024, schema=ONE))
    assert basalt.asked[-1]["max_tokens"] == 1


@pytest.mark.parametrize("path, body, why", [
    ("/v1/status", b"{}", "没有 loading"), ("/v1/status", b'{"loading": false, "swap": null, "model": "x"}', "没有 loaded"), ("/v1/status", b"[]", "不是该有的样子"),
    ("/v1/status", b"<html>", "不是该有的样子"), ("/v1/models", b"{}", "没有 data"), ("/v1/models", b'{"data": [{}]}', "没有 id"),
    ("/v1/models", b'{"data": [{"id": "other"}]}', "服务上没有 mistral-5-nano"), ("/tokenize", b"{}", "没有 tokens"),
    ("/v1/chat/completions", b"{}", "断了"), ("/v1/chat/completions", b"data: {}\n\n", "断了"), ("/v1/chat/completions", b"data: 5\n\n", "断了")])
def test_an_answer_that_lacks_what_we_need(tmp_path, path, body, why):
    """服务正在换程序、是别的服务：200，可是回答里缺了要用的。这会儿用不了，和连不上是一种（ModelUnavailable），不是程序出错。"""
    real = {"/v1/status": json.dumps(status(MISTRAL)).encode(), "/v1/models": json.dumps({"data": [{"id": MISTRAL}]}).encode(), "/tokenize": b'{"tokens": [1]}'}

    def handle(r: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body if r.url.path == path else real[r.url.path])
    v = Vision("http://x/v1", MISTRAL, transport=httpx.MockTransport(handle))
    with pytest.raises(ModelUnavailable, match=why):
        v.status(), v.tokens("字"), v.ask(ASK, schema=ONE)


def test_another_server_with_only_the_openai_endpoints():
    """别的服务程序，没有 /v1/status、/tokenize，型号也只有名字：对话照样问得成；后台要看状态，等着，说得出是什么没有。"""
    def handle(r: httpx.Request) -> httpx.Response:
        if r.url.path == "/v1/models":
            return httpx.Response(200, json={"object": "list", "data": [{"id": "没见过的", "object": "model"}]})
        if r.url.path != "/v1/chat/completions":
            return httpx.Response(404, json={"error": "not found"})
        body = json.loads(r.content)
        assert "reasoning_effort" not in body and body["max_tokens"] == 64 + THINK_TOKENS
        return httpx.Response(200, content='data: {"choices": [{"delta": {"content": "{\\"answer\\": \\"编的\\"}"}, "finish_reason": "stop"}]}\n\ndata: [DONE]\n\n'.encode())
    v = Vision("http://x/v1", "没见过的", transport=httpx.MockTransport(handle))
    assert v.ask(ASK, 64, schema=ONE)[0] == {"answer": "编的"}
    with pytest.raises(ModelUnavailable, match="/v1/status 返回 404"):
        v.status()


# ───────────── 后台活 ─────────────

def working(env, v: Vision) -> Worker:
    env.ctx.vision = v
    testdb.declare(DSN, v.url, testdb.LAN)
    return Worker(env.pool, env.ctx, next(p for p in REGISTRY if p.name == "screen_descriptions"), clock=Clock("2026-12-08T13:30:00"))


def drain(env, w: Worker) -> None:
    """一直做到它说要等。"""
    for _ in range(40):
        env.project()
        if w.step():
            return env.project()
    raise AssertionError("后台活停不下来")


def pages(env, minutes: range) -> None:
    env.w.upload([shot(env, f"2026-12-08T13:{m:02d}:00", f"编的 App {m}", "窗口", f"第 {m} 页的字", withheld=True) for m in minutes])


def asked(basalt: Basalt) -> list[str]:
    """真做了活的请求用的型号（保持加载的不算）。"""
    return [b["model"] for b in basalt.asked if b["max_tokens"] != 1]


def stopped(env, w: Worker) -> str:
    """后台活的线程做一件，没做成：状态里写的为什么（local-helper status 看得到）。"""
    class Slept(BaseException):
        pass

    def sleep(s: float) -> None:
        raise Slept
    with pytest.MonkeyPatch.context() as m, pytest.raises(Slept):
        m.setattr(projections.time, "sleep", sleep)
        projections._work(env.pool, w.p, w.step)
    return env.scalar("SELECT state->>'error' FROM projections WHERE name = 'screen_descriptions'")


def test_the_background_follows_a_switch(env, tmp_path, basalt):
    """换型号不用重启：正跑着的后台活，下一件就用新的，存下来的是真写了它的那个。读不出来是哪个：停着，一个请求都不发，说得出为什么；重新定了接着做。"""
    v = choosing(tmp_path, basalt)
    w = working(env, v)
    pages(env, range(0, 12, 3))
    env.project()
    assert [w.step() for _ in range(2)] == [0, 0]                                    # 保持加载、第一段
    v.choice.use(QWEN)
    env.project()
    assert w.step() == 0 and basalt.loads == [QWEN]
    n = len(basalt.asked)
    broken(tmp_path / "choice.json", BROKEN["以前的格式，单独定过"])
    for _ in range(3):
        told = stopped(env, w)
        assert told.startswith("ModelChoiceUnreadable：") and "local-helper model use" in told
    assert len(basalt.asked) == n
    v.choice.use(MISTRAL)
    drain(env, w)
    assert env.scalar("SELECT json_agg(model ORDER BY t_start) FROM screen_descriptions") == [MISTRAL, QWEN, MISTRAL, MISTRAL]


def test_the_background_gives_way_while_he_waits(env, tmp_path, basalt, monkeypatch):
    """他问的那一轮还没有结果、./do 正在办事：描述、总结、扫名字一件都不开始，不在一轮的两次请求中间插进来；完了接着做。"""
    w = working(env, choosing(tmp_path, basalt))
    pages(env, range(0, 9, 3))
    env.project()
    assert w.step() == 0 and asked(basalt) == []                                     # 保持加载
    said = ledger.record(MESSAGE, "m1", {"conversation_id": "c1", "message_id": "m1", "text": "编的问话", "turn": 1, "tz": "UTC"}, ledger.now_ms())
    turn = {"conversation": "c1", "turn": 1, "question": "编的问话"}

    def write(device: str, *recs: dict) -> None:
        with env.pool.connection() as conn:
            ledger.append(conn, env.ctx.blobs, device, list(recs), 1 << 20)
        env.project()
    write(SERVER, said)
    for status in (None, "sent"):                                                    # 还没答、发给云端了还没答完
        if status:
            write(GATEWAY, ledger.record(TURN, "c1/1", {**turn, "status": status}, ledger.now_ms(), source=GW_SOURCE))
        assert (w.step(), w.note) == (GIVE, "他在等回答：先不做") and asked(basalt) == []
    write(GATEWAY, ledger.record(TURN, "c1/1", {**turn, "status": "done"}, ledger.now_ms(), source=GW_SOURCE))
    assert w.step() == 0 and len(asked(basalt)) == 1

    env.w.upload([{"source": ERRAND, "kind": "errand.said", "ext_id": "r1/s1", "t_event_ms": ledger.now_ms(), "t_captured_ms": ledger.now_ms(), "payload": {"text": "编的事"}}])
    assert w.step() == GIVE and len(asked(basalt)) == 1
    with monkeypatch.context() as m:                                                 # 好一会儿没有动静：停下来问他了，不是在等模型
        m.setattr(worker, "DOING", timedelta(0))
        assert w.step() == 0 and len(asked(basalt)) == 2
    assert w.step() == GIVE
    env.w.upload([{"source": ERRAND, "kind": "errand.run", "ext_id": "r1", "t_event_ms": ledger.now_ms(), "t_captured_ms": ledger.now_ms(), "payload": {"state": "over"}}])
    assert w.step() == 0 and len(asked(basalt)) == 3                                 # 办完了：接着做


@pytest.fixture
def switched_midway(env, tmp_path, monkeypatch, basalt) -> Worker:
    """后台活问到一半断了，再问以前他换成了上下文短的型号。"""
    monkeypatch.setitem(MODELS, MISTRAL, (20_000, MODELS[MISTRAL][1]))
    basalt.loaded = QWEN
    v = choosing(tmp_path, basalt, QWEN)
    real = v.ping
    monkeypatch.setattr(v, "ping", lambda: (setattr(basalt, "refuse", None), v.choice.use(MISTRAL), real()))      # 断了以后先发极小的请求：这一会儿换的
    basalt.heard = lambda n: n.path.endswith("completions") and v.model == QWEN and setattr(basalt, "refuse", 503)
    return working(env, v)


def test_a_description_asked_again_after_a_switch_fits_the_new_model(env, switched_midway, basalt):
    """看图描述再问的那一次照新的型号重新放，不把给原来那个写的长提示原样发给它；记的是真写了它的那个。"""
    env.w.upload([shot(env, "2026-12-08T13:00:00", "编的 App", "窗口", "\n".join(f"第 {i} 行编的字" for i in range(3000)), withheld=True)])
    env.project()
    with env.pool.connection() as conn:
        (seg,) = describe.todo(conn, switched_midway.clock())
    assert switched_midway._describe(seg)
    assert env.scalar("SELECT model FROM screen_descriptions") == MISTRAL and "放不下" in str(basalt.asked[-1])


def test_a_summary_asked_again_after_a_switch_fits_the_new_model(monkeypatch, switched_midway, basalt):
    """总结也是。"""
    def seg(m: int) -> dict:
        """照 summary._SEGMENTS 给的几列：一段一帧，ext_id 是这一帧的。"""
        t = Clock(f"2026-12-08T13:{m:02d}:00").t
        return {"source_id": "mac:screen", "ext_id": f"monitor_3-{t.timestamp() * 1000:.0f}", "t_start": t, "t_end": t + timedelta(seconds=30),
                "app": "编的 App", "window_name": "窗口", "frame_seqs": [m + 1], "tz_offset_min": 0,
                "described": True, "what": f"第 {m} 件" + "长" * 900, "details": [], "described_at": Clock("2026-12-08T13:30:00").t}
    hour = summary.Hour("mac:screen", Clock("2026-12-08T13:00:00").t, timezone.utc, [seg(m) for m in range(20)])
    monkeypatch.setattr(summary, "store", lambda conn, row: kept.append(row) or False)
    kept = []
    switched_midway._summarize(hour)
    (row,) = kept
    assert (row["error"], row["model"]) == (None, MISTRAL) and "段更短的没列" in str(basalt.asked[-1])
    assert row["inputs"]["left_out"] == [m + 1 for m in range(20) if f"第 {m} 件" not in str(basalt.asked[-1])]      # 记的是再问的那一份没列哪几段
    assert row["inputs"]["gaps"] == [summary.DESCRIBED]                               # 库里没有这几段的描述：说不全，不当成全的


def test_another_or_no_model_loaded_is_put_right(env, tmp_path):
    s = Basalt(said, loaded=None)
    w = working(env, choosing(tmp_path, s))
    assert w.step() == 0 and s.loads == [MISTRAL]
    s.loaded = None                                                                  # 空闲太久被卸载了、别的程序换上了别的
    assert w.step() == POLL and s.loads == [MISTRAL]                                 # 刚发过：不连着发
    for other in (None, QWEN):
        s.loaded, w.clock.t = other, w.clock.t + timedelta(seconds=POLL)
        assert w.step() == 0 and s.loaded == MISTRAL
    s.shutdown()
    s.server_close()


def test_a_server_being_replaced_only_makes_it_wait(env, tmp_path):
    """/v1/status 回了 {}：后台活说得出是什么没有，好了接着做。"""
    now = {"status": {}}
    v = Vision("http://x/v1", QWEN, transport=serving(lambda r: httpx.Response(200, json=now["status"])))
    w = working(env, v)
    assert stopped(env, w) == "ModelUnavailable：模型服务这会儿用不了：http://x/v1/status 的回答里没有 loading"
    now["status"] = status(QWEN, swap={"to": QWEN})
    assert w.step() == POLL


# ───────────── 换型号、装上这一版，都不重做 ─────────────

DONE = """SELECT json_build_array((SELECT json_agg(d ORDER BY t_start) FROM screen_descriptions d), (SELECT json_agg(s ORDER BY level, t_start) FROM screen_summaries s),
                                  (SELECT json_agg(n ORDER BY n) FROM name_lines n))"""
MODEL_ROWS = ("screen_descriptions", "screen_summaries", "name_scan")


def test_switching_and_installing_redo_nothing(env, tmp_path, basalt):
    """以前的指纹里写着型号（qwen4-35b-a3b|…）。升级这一步（033）、换型号，写好的描述、总结、扫过的名字一条都不重做，还记着是谁写的；新来的用新的型号。"""
    basalt.loaded = QWEN
    v = choosing(tmp_path, basalt, QWEN)
    w = working(env, v)
    env.w.upload([note("n1", "编的：周五约了林晓雨", "2026-12-08T09:00:00")])
    pages(env, range(0, 9, 3))
    w.clock.t = Clock("2026-12-09T05:00:00").t
    drain(env, w)
    before, n = env.scalar(DONE), len(asked(basalt))
    assert all(before) and n >= 6 and set(asked(basalt)) == {QWEN}
    with env.pool.connection() as conn:                                              # 现在装着的那一版记下的样子
        conn.execute("UPDATE projections SET fingerprint = %s || fingerprint WHERE name = ANY(%s)", (f"{QWEN}|", list(MODEL_ROWS)))
        conn.execute("DELETE FROM schema_migrations WHERE version = 33")
    assert db.unapplied(DSN) == [33] and db.migrate(DSN) == [33] and db.unapplied(DSN) == []
    assert not env.scalar("SELECT bool_or(fingerprint LIKE '%%' || %s || '%%') FROM projections", QWEN)
    v.choice.use(MISTRAL)
    drain(env, w)
    assert env.scalar(DONE) == before and len(asked(basalt)) == n
    pages(env, [40])
    w.clock.t = Clock("2026-12-09T05:30:00").t
    drain(env, w)
    assert asked(basalt)[n:] and set(asked(basalt)[n:]) == {MISTRAL}
    assert env.scalar("SELECT json_agg(model ORDER BY t_start) FROM screen_descriptions") == [QWEN] * 3 + [MISTRAL]


def test_the_projector_does_not_start_before_the_upgrade(env, monkeypatch, capsys):
    """新的代码、没升级的库：指纹对不上，会全部重做。投影器不开始。"""
    with env.pool.connection() as conn:
        conn.execute("DELETE FROM schema_migrations WHERE version = 33")
    monkeypatch.setenv("LOCAL_HELPER_DSN", DSN)
    assert cli.main(["project"]) == 1 and "local-helper migrate" in capsys.readouterr().err
    db.migrate(DSN)


def talking(env, tmp_path: Path, basalt: Basalt) -> tuple[Vision, Settings]:
    """对话问的是 basalt，它背后是哪里没有声明：测试自己声明。定下一步的那一次（agent.Decision）说直接答：几个字段要对得上，照 Schema 随便填不出来。"""
    env.ctx.vision = v = choosing(tmp_path, basalt)
    basalt.answer = lambda model, body: terminal() if {"action", "name"} <= body["response_format"]["json_schema"]["schema"]["properties"].keys() else said(model, body)
    return v, Settings(dsn=DSN, blob_dir=str(tmp_path / "archive"), dictionary=str(tmp_path / "词典.md"), about_me=str(tmp_path / "关于我.md"), habits=str(tmp_path / "我的习惯.md"),
                       checklist=str(tmp_path / "检查清单.md"))


def test_what_is_kept_with_an_answer_is_who_wrote_it(env, tmp_path, basalt):
    """对话：每一轮记的是真答了它的那个型号；换型号从下一轮起。"""
    v, s = talking(env, tmp_path, basalt)
    testdb.declare(DSN, v.url, testdb.LAN)
    for turn, name in ((1, MISTRAL), (2, QWEN)):
        v.choice.use(name)
        n = len(basalt.asked)
        *_, done = Gateway(env.pool, env.ctx, None, s, "x").ask("c", turn, "编的问题")
        assert done["answer"] == "编的" and {b["model"] for b in basalt.asked[n:]} == {name}
        assert env.scalar("SELECT payload->'models'->>'local' FROM records WHERE ext_id = %s ORDER BY seq DESC LIMIT 1", f"c/{turn}") == name
    broken(tmp_path / "choice.json", BROKEN["以前的格式"])
    n = len(basalt.asked)
    with pytest.raises(ModelChoiceUnreadable, match="local-helper model use") as e:
        list(Gateway(env.pool, env.ctx, None, s, "x").ask("c", 3, "编的问题"))
    assert error_code(e.value) == "local_model" and len(basalt.asked) == n


@pytest.mark.unapproved
@pytest.mark.parametrize("declared, given, activity, reason", [
    (False, ("analyze", "disclose"), "analyze", "undeclared_destination"),
    (True, (), "analyze", "not_authorized"), (True, ("disclose",), "analyze", "not_authorized"), (True, ("analyze",), "disclose", "not_authorized")])
def test_a_conversation_asks_no_model_that_is_undeclared_or_not_approved(env, tmp_path, basalt, declared, given, activity, reason):
    """没声明地址背后是哪里，或者两样授权少一样：一个请求都没发，连有哪几个型号也没问。只补上少的，再问就答了：拦下它的就是少的那一样。"""
    v, s = talking(env, tmp_path, basalt)

    def allow(*activities: str) -> None:
        with env.pool.connection() as conn:
            for source in (GW_SOURCE, SECRETARY):                                    # 只准对话自己的两个来源，只准给这一台
                for a in activities:
                    authorization.decide(conn, source, a, testdb.LAN, authorization.ALLOW)
    allow(*given)
    if declared:
        testdb.declare(DSN, v.url, testdb.LAN)
    with pytest.raises(NotPermitted) as e:
        list(Gateway(env.pool, env.ctx, None, s, "x").ask("c", 1, "编的问题"))
    assert basalt.named == [] and error_code(e.value) == "access_denied"
    assert {(r.source, r.activity, r.reason) for r in e.value.__cause__.refusals} == {(source, activity, reason) for source in (GW_SOURCE, SECRETARY)}
    assert env.scalar("SELECT payload->>'status' FROM records WHERE ext_id = 'c/1'") == "failed"
    allow(*{"analyze", "disclose"} - {*given})
    if not declared:
        testdb.declare(DSN, v.url, testdb.LAN)
    *_, done = Gateway(env.pool, env.ctx, None, s, "x").ask("c", 2, "编的问题")
    assert done["answer"] == "编的" and {b["model"] for b in basalt.asked} == {MISTRAL}


# ───────────── 放得下 ─────────────

def room(n: int):
    """一个字算一个 token，提示最多 n 个。"""
    return SimpleNamespace(room=lambda *a: n, tokens=len)


def test_a_long_hour_leaves_out_the_shortest():
    seg = lambda m, long: {"t_start": Clock(f"2026-12-08T13:{m:02d}:00").t, "t_end": Clock(f"2026-12-08T13:{m:02d}:{long:02d}").t,      # noqa: E731
                           "app": "编的 App", "window_name": "窗口", "what": f"第 {m} 件" + "长" * 200, "details": []}
    start = Clock("2026-12-08T13:00:00").t
    h = summary.Hour("编的", start, timezone.utc, [seg(m, 10 + m) for m in range(40)])
    whole = h.prompt()
    assert summary.fitted(h, whole, None, room(100_000)) == (whole, None)
    got, most = summary.fitted(h, whole, None, room(5000))
    assert 4500 < len(got) <= 5000 and "第 39 件" in got and "第 0 件" not in got
    listed = sum(f"第 {m} 件" in got for m in range(40))
    assert f"（放不下，还有 {40 - listed} 段更短的没列）" in got and most == listed


def test_a_long_screen_keeps_the_top_of_every_frame():
    frames = [["甲" * 30], ["乙" * 3000], [], ["丙" * 1000, "丁" * 1000]]
    assert describe.fitted(frames, lambda t: True) == ("\n".join(["甲" * 30, "乙" * 3000, "丙" * 1000, "丁" * 1000]), None)
    got, cap = describe.fitted(frames, lambda t: len(t) <= 1500)
    a, b, c, told = got.split("\n")
    assert a == "甲" * 30 and len(b) == len(c) == cap > 500 and told.startswith(f"（放不下：每一屏只留开头 {len(b)} 字，一共少了 {3000 + 2001 - 2 * len(b)} 字")


def test_nothing_names_a_model():
    """程序、脚本、设置、常驻任务里不写型号：只有说明、以前的升级脚本、假服务里能提；.env.example 里是没有选过时用的那个。指挥的考卷（data/exams，不进 git，
    只有主目录有）里自己发请求的脚本也不写：写死了一个，跑一次就把在用的挤下去。经过 scripts/ 问的写了也不算数（config.py），题里提到的不管。"""
    files = subprocess.run(["git", "grep", "-lE", f"{QWEN}|{MISTRAL}", "--", ":!docs", ":!tests", ":!CLAUDE.md", ":!local_helper/sql/022_model_name.sql", ":!.env.example"],
                           cwd=ROOT, capture_output=True, text=True)
    assert files.stdout == files.stderr == ""
    (line,) = [x for x in (ROOT / ".env.example").read_text().splitlines() if re.search(f"{QWEN}|{MISTRAL}", x)]          # 只有这一行、一个型号
    assert re.fullmatch(f"LOCAL_HELPER_VISION_MODEL=({QWEN}|{MISTRAL})", line)
    exams = {str(f.relative_to(ROOT)): f.read_text(errors="replace") for f in (ROOT / "data/exams").rglob("*") if f.suffix in (".py", ".sh")}
    assert [f for f, t in exams.items() if re.search(f"{QWEN}|{MISTRAL}", t) and re.search("chat/completions|httpx|urllib|requests", t)] == []


def test_everything_that_asks_goes_through_the_choice():
    """只有 make_vision 建 Vision，评测的脚本也是：别处自己建的，不看在用哪个。"""
    made = [(p.name, x.strip()) for d in ("local_helper", "errand", "collectors", "scripts") for p in (ROOT / d).rglob("*.py") for x in p.read_text().splitlines()
            if "Vision(" in x or "model_choice=" in x]
    assert made == [("vision.py", "return Vision(s.vision_url, key=s.vision_key, choice=s.model_choice and Path(s.model_choice), env=s.model_env and Path(s.model_env))")]
