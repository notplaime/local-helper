"""同一份总账，边收边投影和从空的重放，每张派生的表都一样。随机的一串记录：换值、丢字段、换形状、删了又恢复、乱序、重传、
投不了的；投影随时插进来，一次投几条也随机。后台活（描述、转写、总结）写的也比：模型是假的，资料一样答的就一样。"""

from __future__ import annotations

import hashlib
import json
import random

import pytest
from conftest import frame, make_eml, ms
from test_screen_descriptions import QWEN, Clock, FakeModel, worker
from test_voice import FakeAsr
from test_voice import worker as voice_worker

from local_helper import ingest, query, transcribe
from local_helper.embedder import EmbedderError, FakeEmbedder
from local_helper.projections import describe, request_replay, run_all
from local_helper.projections.registry import REGISTRY
from local_helper.secretary import GATEWAY, SERVER
from local_helper.vision import Vision

DAY = ms("2026-12-01T08:00:00")
# 不比的列：自增的编号、写的时间、随机的向量、扫名字的先后（只定先扫哪行）、写那一次给了模型什么（inputs：带着写的时间，照那时候到了的帧；own_inputs 另外看）
SKIP = {"id", "chunk_id", "event_id", "at", "embedding", "first_seq", "pos", "created_at", "described_at", "transcribed_at", "summarized_at",
        "scanned_at", "took_ms", "inputs"}


class Picky(FakeEmbedder):
    """有几句话算不出向量。"""

    def _raw_embed(self, texts):
        for word, error in (("咖啡", {"per_input": True}), ("聊天", {"unsure": True}), ("再填", {"unsure": True}), ("周六", {"per_input": True})):
            if any(word in t for t in texts):
                raise EmbedderError(f"算不了（{word}）", **error)
        return super()._raw_embed(texts)


def tables(env) -> dict[str, list[str]]:
    names = sorted({t for p in REGISTRY for t in p.tables} | {"events", "projection_errors"})
    with env.pool.connection() as conn:
        return {t: sorted(json.dumps({k: v for k, v in r["j"].items() if k not in SKIP}, sort_keys=True, ensure_ascii=False)
                          for r in conn.execute(f"SELECT to_jsonb(_row) AS j FROM {t} _row")) for t in names}


def replayed(env) -> dict[str, list[str]]:
    with env.pool.connection() as conn:
        for p in REGISTRY:
            request_replay(conn, p.name)
    env.project()
    return tables(env)


def same(env) -> None:
    env.project()
    now = tables(env)
    again = replayed(env)
    for t in now:
        assert now[t] == again[t], t


def put(env, recs: list[dict], device: str | None = None) -> None:
    """device：照这台设备直接写（入口、网关，或者混进来的采集端）。"""
    if device is None:
        env.w.upload(recs)
        return
    raw = b"".join(json.dumps(r, ensure_ascii=False).encode() + b"\n" for r in recs)
    with env.pool.connection() as conn:
        ingest.append_batch(conn, env.ctx.blobs, device, ingest.sha256_hex(raw + str(random.random()).encode()), raw, 1 << 20, local=True)


# ───────────── 一样一样的 ─────────────

def health(payload: dict, t: int, **extra) -> dict:
    return {"source": "iphone:health", "kind": "health.sample", "ext_id": "H-1", "t_event_ms": DAY, "t_captured_ms": DAY + t, "payload": payload, **extra}


@pytest.mark.parametrize("after", [{"note": "数值没了"}, {}, {"value": None}, {"value": "62"}, {"samples": []}, {"samples": [], "value": 5}])
def test_a_new_version_without_numbers_clears_the_old_points(env, after):
    """新的一版没有数值了：以前的点清掉（审查 B08）。"""
    env.w.upload([health({"type": "heart_rate", "value": 62}, 1)])
    env.project()
    assert env.scalar("SELECT count(*) FROM ts_points") == 1
    env.w.upload([health(after, 2)])
    env.project()
    assert env.scalar("SELECT count(*) FROM ts_points") == 0
    env.w.upload([health({"type": "heart_rate", "value": 63}, 3)])
    same(env)
    assert env.scalar("SELECT value FROM ts_points") == 63


def test_a_restored_event_comes_back(env):
    """删了又恢复的日程：时间线、检索、事件里都回来（审查 B07）。"""
    e = {"source": "iphone:calendar", "kind": "calendar.event", "ext_id": "E-1", "t_event_ms": DAY, "payload": {"title": "牙医复查"}}
    for t, more in enumerate([{}, {"gone": True, "payload": {}}, {}]):
        env.w.upload([{**e, "t_captured_ms": DAY + t, **more}])
        env.project()
        n = 0 if more else 1
        assert (env.scalar("SELECT count(*) FROM events"), len(env.r.get("/v1/search", q="牙医", mode="keyword")["results"]),
                len(env.r.get("/v1/records", kind="calendar.event")["records"])) == (n, n, n)
    same(env)


def message(ext_id: str, body: str | None, t: int = 0, **extra) -> dict:
    return {"source": "mac:screen", "kind": "screen.message", "ext_id": ext_id, "t_event_ms": DAY, "t_captured_ms": DAY + t,
            "payload": {"app": "微信", "app_id": "wx", "conversation": "群", "actor": "甲", "body": body}, **extra}


def test_the_same_sentence_seen_again_takes_over(env):
    """同一句话只进检索一次：留着的那条改了、删了，换成还在说这句的那条里编号最小的。"""
    env.w.upload([message("1", "周五聚餐"), message("2", "周五聚餐"), message("3", "周五聚餐"), message("4", "别的")])
    env.project()
    env.w.upload([message("1", "周六聚餐", 1), message("2", None, 1, gone=True)])
    env.project()
    for t in ("search_docs", "chunks"):
        assert env.scalar(f"SELECT array_agg(DISTINCT record_seq ORDER BY record_seq) FROM {t}") == [3, 4, 5]
    same(env)
    env.w.upload([message("4", "周五聚餐", 2)])           # 改成一样的：还是编号小的那条
    env.project()
    assert env.scalar("SELECT array_agg(DISTINCT record_seq ORDER BY record_seq) FROM chunks") == [3, 5]
    same(env)


def video(env, ext_id: str, frames: list[str], t: int = 0, **extra) -> dict:
    sha = env.w.put_blob(f"编的 MP4 {ext_id}".encode())
    return {"source": "mac:screen", "kind": "screen.video", "ext_id": ext_id, "t_event_ms": DAY, "t_captured_ms": DAY + t,
            "payload": {"frames": [{"ext_id": f, "offset_index": i} for i, f in enumerate(frames)]}, "blobs": [{"sha256": sha}]} | extra


def test_a_frame_in_two_videos(env):
    """重新压过一次，同一帧在两段里：认后收到的那段；那段没了，退回原来的。"""
    def where() -> str:
        with env.pool.connection() as conn:
            got = {f: query.frame_video(conn, "mac:screen", f) for f in ("f1", "f2", "f3")}
        return ",".join(f + v["ext_id"] for f, v in got.items() if v)
    env.w.upload([video(env, "A", ["f1", "f2"])])
    env.w.upload([video(env, "B", ["f2", "f3", "f3"])])
    env.project()
    assert where() == "f1A,f2B,f3B" and env.scalar("SELECT count(*) FROM projection_errors") == 0
    env.w.upload([video(env, "B", [], 1, gone=True, blobs=[])])
    env.project()
    assert where() == "f1A,f2A"
    same(env)


def test_a_frame_that_moves_to_another_ten_minutes(env):
    """一帧的时间改到别的 10 分钟：新的 10 分钟先被别的帧碰到时也算得出来，错不记在不相干的帧上。"""
    f = lambda x, minute, t: {"source": "mac:screen", "kind": "screen.frame", "ext_id": x, "t_event_ms": DAY + minute * 60_000, "t_captured_ms": DAY + t,      # noqa: E731
                              "payload": {"app": "Safari", "window": x, "text": f"字{x}", "display": "1"}}
    env.w.upload([f("a", 1, 1), f("b", 21, 1)])
    env.project()
    env.w.upload([f("c", 2, 1), f("b", 3, 2)])
    run_all(env.pool, env.ctx, limit=1)
    assert env.scalar("SELECT count(*) FROM projection_errors") == 0
    assert env.scalar("SELECT string_agg(ext_id, '' ORDER BY t_start) FROM screen_segments") == "acb"
    same(env)


def test_a_broken_frame_does_not_take_its_neighbours_along(env):
    """同一个 10 分钟里有一帧的字不是字：别的帧照样进检索。"""
    f = lambda x, **p: {"source": "mac:screen", "kind": "screen.frame", "ext_id": x, "t_event_ms": DAY, "payload": {"app": "Safari", "window": x, "text": f"会议纪要{x}", **p}}      # noqa: E731
    env.w.upload([f("a"), f("b", text=5, window={"x": 1}), f("c")])
    env.project()
    assert len(env.r.get("/v1/search", q="会议纪要", mode="keyword")["results"]) == 2
    same(env)


def test_a_message_written_again_keeps_the_state_of_its_turn(env):
    """一轮答完以后，那条消息又写了一版（擦掉一处时会）：这一轮的状态还在。"""
    m = {"source": "secretary", "kind": "chat.message", "ext_id": "m1", "t_event_ms": DAY, "payload": {"conversation_id": "c1", "turn": 1, "text": "问"}}
    put(env, [m], SERVER)
    put(env, [{"source": "mac:gateway", "kind": "gateway.turn", "ext_id": "c1/1", "t_event_ms": DAY,
               "payload": {"conversation": "c1", "turn": 1, "status": "done", "question": "问", "answer": "答", "codes": []}}], GATEWAY)
    env.project()
    put(env, [{**m, "payload": {**m["payload"], "text": "改过"}}], SERVER)
    env.project()
    assert env.scalar("SELECT status FROM chat_turns") == "done"
    same(env)


def test_codes_of_a_turn_when_another_device_writes_it(env):
    """别的设备写的一版不清掉网关记的代号。"""
    turn = {"source": "mac:gateway", "kind": "gateway.turn", "ext_id": "c1/1", "t_event_ms": DAY, "payload": {
        "conversation": "c1", "turn": 1, "status": "done", "question": "问", "answer": "答", "codes": [{"code": "<人物1>", "category": "人物", "value": "甲乙丙", "turn": 1}]}}
    put(env, [turn], GATEWAY)
    env.project()
    put(env, [{**turn, "payload": {**turn["payload"], "codes": []}}], env.scalar("SELECT device_id FROM devices WHERE name = '测试设备'"))
    env.project()
    assert env.scalar("SELECT value FROM gateway_codes") == "甲乙丙"
    same(env)


def test_an_errand_record_that_is_gone(env):
    """办的事里有一条来源说删了：那一篇照剩下的写，不出错。"""
    r = lambda x, t, **e: {"source": "mac:errand", "kind": "errand.said", "ext_id": f"run/{x}", "t_event_ms": DAY, "t_captured_ms": DAY + t, "payload": {"said": f"帮我填{x}"}, **e}      # noqa: E731
    env.w.upload([r("表一", 1), r("表二", 1)])
    env.project()
    env.w.upload([r("表二", 2, gone=True, payload={})])
    env.project()
    assert env.scalar("SELECT count(*) FROM projection_errors") == 0
    assert [("表一" in b, "表二" in b) for b in [env.scalar("SELECT body FROM search_docs WHERE kind = 'errand.doc'")]] == [(True, False)]
    same(env)


def test_a_broken_record_in_an_errand_costs_only_itself(env):
    """办的一件事里有一条写不出来：这一篇照别的写，后来的也进得去；错只记在它自己上，改好了就没了。哪一步都和从头重放一样。"""
    step = {"do": "fill", "state": "done", "cell": "c1", "on": "职业", "value": "工程师", "basis": "guess", "source": "没说", "why": None, "site": "example.com", "title": "签证表"}
    r = lambda x, t, kind="errand.said", **p: {"source": "mac:errand", "kind": kind, "ext_id": f"run/{x}", "t_event_ms": DAY + t, "t_captured_ms": DAY + t, "payload": p}      # noqa: E731
    env.ctx.vision = Vision("http://127.0.0.1:1/v1", QWEN)         # 只为让扫名字的投影器跑起来，不发请求
    body = lambda: env.scalar("SELECT string_agg(body, '') FROM search_docs WHERE kind = 'errand.doc'")      # noqa: E731
    errors = lambda: env.scalar("SELECT coalesce(json_agg(json_build_array(name, record_seq, error) ORDER BY name, record_seq), '[]') FROM projection_errors")      # noqa: E731
    env.w.upload([r("a", 1, said="帮我填表")])
    env.project()
    env.w.upload([r("b", 2, oops=1), r("s1", 3, "errand.step", **{**step, "on": None, "group": {"x": 1}, "value": {"y": 2}})])
    env.w.upload([r("s2", 4, "errand.step", **step), r("c", 5, said="填快一点")])
    env.project()
    assert "帮我填表" in body() and "工程师" in body() and "填快一点" in body()
    assert {(n, s) for n, s, _ in errors()} == {(n, s) for n in ("name_scan", "search", "vectors") for s in (2, 3)}
    assert errors()[0][2] == "KeyError: 'said'"
    assert "填快一点" in env.r.get("/v1/records/5")["errand"]["text"]
    same(env)
    env.w.upload([r("b", 2, said="改好了") | {"t_captured_ms": DAY + 9}])
    env.project()
    assert "改好了" in body() and {s for _, s, _ in errors()} == {3}
    same(env)


POISON = {"samples": [{"t_ms": 1e300, "value": 1}]}       # 收得下、投不了


def test_a_version_that_cannot_be_projected(env):
    """新的一版投不出来：旧的那版的点不留着冒充现在的；错记在现在这版上；再来一版好的，错也清掉。"""
    env.w.upload([health({"value": 62}, 1)])
    env.project()
    env.w.upload([health(POISON, 2)])
    env.project()
    assert env.scalar("SELECT count(*) FROM ts_points") == 0
    assert env.scalar("SELECT array_agg(record_seq) FROM projection_errors WHERE name = 'timeseries'") == [2]
    same(env)
    env.w.upload([health({"value": 64}, 3)])
    env.project()
    assert env.scalar("SELECT value FROM ts_points") == 64 and env.scalar("SELECT count(*) FROM projection_errors") == 0
    same(env)


# ───────────── 随机 ─────────────

def pool(env, rng: random.Random) -> list[tuple[str, list[dict]]]:
    """每条记录：（谁写，它能说的几种样子）。"""
    audio = [env.w.put_blob(f"编的录音 {i}".encode()) for i in range(2)]
    jpeg = env.w.put_blob("编的截图".encode())
    ld = '<script type="application/ld+json">{"@type": "Order", "orderNumber": "%s", "seller": "书店"}</script>'
    mails = [env.w.put_blob(make_eml(s, "正文", html=f"<p>x</p>{ld % s}" if s != "没有订单" else None, message_id=f"<{i}@example.com>"))
             for i, s in enumerate(("订单甲", "订单乙", "没有订单"))]
    out = []
    add = lambda who, base, ways: out.append((who, [{**base, "t_event_ms": DAY, **w} for w in ways]))      # noqa: E731
    gone = {"payload": {}, "gone": True}
    for i in range(3):
        add(None, {"source": "iphone:notes", "kind": "note", "ext_id": f"n{i}"},
            [{"payload": {"text": x}} for x in ("买牛奶", "买咖啡")] + [{"payload": {}}, {"payload": {"lat": 51.5, "lon": -0.1}}, gone])
        add(None, {"source": "iphone:health", "kind": "health.sample", "ext_id": f"h{i}"},
            [{"payload": p} for p in ({"value": 1}, {"value": 2, "type": "x"}, {"samples": [{"t_ms": DAY, "value": 3}, {"t_ms": DAY + 5, "value": 4}]},
                                      {"metrics": {"a": 1, "b": 2}}, {"note": "没有数"}, POISON)] + [gone])
        add(None, {"source": "iphone:calendar", "kind": "calendar.event", "ext_id": f"e{i}"},
            [{"payload": {"title": "牙医"}}, {"payload": {"title": "牙医"}, "tz_offset_min": 60}, {"payload": {"title": "体检"}, "t_event_ms": DAY + 86_400_000}, gone])
        add(None, {"source": "mac:screen", "kind": "screen.frame", "ext_id": f"f{i}"},
            [{"payload": {"app": a, "window": "w", "text": x, "display": "1"}, "t_event_ms": DAY + t, **b} for a, x, t, b in (
                ("Safari", "第一行\n第二行", i * 1000, {}), ("Safari", "第一行\n第二行", i * 1000, {"blobs": [{"sha256": jpeg}]}), ("微信", "聊天", i * 1000, {}),
                ("Safari", "挪走了", 900_000 + i * 1000, {}))] + [gone])
        add(None, {"source": "mac:screen", "kind": "screen.message", "ext_id": f"m{i}"},
            [{"payload": message("", b)["payload"]} for b in ("周五聚餐", "周六聚餐", None)] + [gone])
        add(None, {"source": "mac:screen", "kind": "screen.video", "ext_id": f"v{i}"},
            [{k: video(env, f"v{i}", fs)[k] for k in ("payload", "blobs")} for fs in (["f0", "f1"], ["f1", "f2"], ["f2"])] + [gone])
        add(None, {"source": "imap:x", "kind": "email", "ext_id": f"mail{i}"}, [{"payload": {}, "blobs": [{"sha256": s}]} for s in mails] + [{"payload": {}}, gone])
        add(None, {"source": "iphone:voice", "kind": "voice.memo", "ext_id": f"vm{i}"},
            [{"payload": {"duration_s": 3}, "blobs": [{"sha256": s}]} for s in audio] + [{"payload": {"duration_s": 3}}, gone])
        add(None, {"source": "mac:errand", "kind": "errand.said", "ext_id": f"run{i % 2}/{i}"}, [{"payload": {"said": x}} for x in ("填表", "再填一张")] + [{"payload": {"oops": i}}, gone])
        turn = lambda s, v: {"conversation": "c", "turn": i + 1, "status": s, "question": "问", "answer": "答", "codes": [  # noqa: E731,B023
            {"code": f"<人物{i}>", "category": "人物", "value": v, "turn": i + 1}]}  # noqa: B023
        add(GATEWAY, {"source": "mac:gateway", "kind": "gateway.turn", "ext_id": f"c/{i + 1}"}, [{"payload": turn(s, v)} for s, v in (("sent", "甲"), ("done", "甲"), ("failed", "乙"))])
        add(SERVER, {"source": "secretary", "kind": "chat.message", "ext_id": f"msg{i}"},
            [{"payload": {"conversation_id": "c", "turn": i + 1, "text": x}} for x in ("问一", "问二")])
        add(SERVER, {"source": "secretary", "kind": "chat.reminder", "ext_id": f"rem{i}"},
            [{"payload": {"conversation_id": "c", "text": "交房租", "due_ms": DAY, "tz": "Europe/London", "status": s, "fired_ms": None, "origin": "asked"}}
             for s in ("active", "done", "cancelled")])
    add(SERVER, {"source": "secretary", "kind": "chat.conversation", "ext_id": "c"}, [{"payload": {"conversation_id": "c", "title": x}} for x in ("一", "二")])
    rng.shuffle(out)
    return out


@pytest.mark.parametrize("seed", range(6))
def test_random_ledger(env, seed):
    rng = random.Random(seed)
    stranger = env.scalar("SELECT device_id FROM devices WHERE name = '测试设备'")
    env.ctx.embedder = Picky()
    things = pool(env, rng)
    sent: list[dict] = []
    for _ in range(60):
        part: dict[str | None, list[dict]] = {}
        for who, ways in rng.choices(things, k=rng.randrange(1, 6)):
            if who and rng.random() < 0.15:
                who = stranger                      # 别的设备写的一版：入口、网关的表不认
            part.setdefault(who, []).append({**rng.choice(ways), "t_captured_ms": DAY + rng.randrange(40) * 1000})
        if sent and rng.random() < 0.4:
            part.setdefault(None, []).extend(rng.sample(sent, min(3, len(sent))))        # 重传
        sent += part.get(None, [])
        for who, recs in part.items():
            put(env, recs, who)
        if rng.random() < 0.6:
            run_all(env.pool, env.ctx, rng.sample(REGISTRY, rng.randrange(1, len(REGISTRY))), limit=rng.choice([1, 2, 7, 500]))
    env.w.upload([{"source": "iphone:notes", "kind": "note", "ext_id": "最后", "t_event_ms": DAY, "payload": {"text": "买咖啡"}}])
    assert env.scalar("SELECT count(*) FROM records") > 120
    same(env)
    full = [t for t in ("ts_points", "events", "search_docs", "chunks", "screen_segments", "screen_frame_video", "voice_transcripts", "gateway_codes",
                        "chat_turns", "name_texts") if env.scalar(f"SELECT count(*) FROM {t}")]
    assert len(full) >= 8           # 不是拿空表对空表
    assert env.scalar("SELECT count(*) FROM chunks WHERE refused IS NOT NULL")


class Same(dict):
    """总结照喂的资料答：资料一样，答的就一样。"""

    def get(self, key, default):
        if "summary" not in default:
            return default                       # 看图描述照 App 答（FakeModel）：它不跟着前面的段重做，喂的资料可以不一样
        return lambda text: {**default, "summary": hashlib.sha256(text.encode()).hexdigest()}


def idle(env, *workers) -> None:
    """投影器、后台活轮着做，做到都没有要做的。"""
    for _ in range(300):
        env.project()
        if all([w.step() > 0 for w in workers]):
            env.project()
            if all([w.step() > 0 for w in workers]):
                return
    raise AssertionError("后台活停不下来")


def own_inputs(env) -> None:
    """inputs 两回可以不一样，但每一行的都是写这一行时记的，这一行自己的帧都在里面，没有说不全的。"""
    with env.pool.connection() as conn:
        for q in ("SELECT inputs, described_at AS written, frame_seqs AS own FROM screen_descriptions",
                  "SELECT inputs, summarized_at AS written, CASE level WHEN 'hour' THEN ARRAY[seq] ELSE '{}' END AS own FROM screen_summaries"):
            for r in conn.execute(q).fetchall():
                assert describe.recorded(r["inputs"], r["written"]) and set(r["own"]) <= set(r["inputs"]["seqs"]) and r["inputs"]["gaps"] == []


def checked_tables(env, delivered):
    """Compare durable results across replays and meter each description against its own HTTP request.

    A late frame in the preceding hour can remove repeated text from a rebuilt
    prompt. Same deliberately makes the description independent of that history.
    """
    own_inputs(env)
    rows = tables(env)
    descriptions = []
    for encoded in rows["screen_descriptions"]:
        row = json.loads(encoded)
        body = delivered[row["source_id"], row["ext_id"], tuple(row["frame_seqs"])]
        prompt = body["messages"][-1]["content"][-1]["text"]
        schema = json.dumps(body["response_format"]["json_schema"]["schema"], ensure_ascii=False, separators=(",", ":"))
        budget = row["usage"]["budget"]
        assert budget["meter"] == "utf8_estimate" and not budget["system_chars"]
        assert budget["schema_chars"] == len(schema) and budget["reserve"] == body["max_tokens"]
        assert budget.pop("size") == len(prompt) <= budget["limit"]
        tokens = len(prompt.encode()) + len(schema.encode()) + 32
        assert budget.pop("input_tokens") == tokens <= budget["token_limit"] - budget["reserve"]
        descriptions.append(json.dumps(row, sort_keys=True, ensure_ascii=False))
    rows["screen_descriptions"] = sorted(descriptions)
    return rows


@pytest.mark.parametrize("seed", range(8))
def test_random_summaries(env, seed, monkeypatch):
    """小时、天的总结：帧、备忘晚到、换时间、换时区（差半小时、45 分的也有）、删了、换录音，后台活随时插进来。
    最后表里、日记里的样子只看总账里有什么。"""
    rng = random.Random(seed)
    clock = Clock("2026-12-05T00:00:00")
    model, asr = FakeModel(clock, loaded=QWEN), FakeAsr()
    model.answers = Same()
    delivered, store = {}, describe.store

    def capture(conn, row):
        saved = store(conn, row)
        if saved:
            delivered[row["source_id"], row["ext_id"], tuple(row["frame_seqs"])] = model.requests[-1]
        return saved

    monkeypatch.setattr(describe, "store", capture)
    audio = [env.w.put_blob(f"编的录音 {i}".encode()) for i in range(4)]
    asr.said = dict(zip(audio, (["记得买牛奶"], ["取快递", "交房租"], [], transcribe.Failed("录音坏了"))))
    workers = worker(env, model, clock), voice_worker(env, asr)
    when = lambda: ms("2026-12-01T22:00:00") + rng.randrange(10) * 1_200_000 + rng.randrange(2) * 86_400_000       # noqa: E731
    zones = rng.choice([(0, 330), (0, 480, -480), (330, 345, 0), (None, 0, 330, 480), (330, 345)])

    def one() -> dict:
        t, zone = when(), rng.choice(zones)
        extra = {"t_event_ms": t, "t_captured_ms": DAY + rng.randrange(40) * 1000, **({} if zone is None else {"tz_offset_min": zone})}
        if rng.random() < 0.15:
            extra |= {"gone": True, "payload": {}}
        if rng.random() < 0.6:
            return {**frame("2026-12-01T22:00:00", rng.choice(["Safari", "微信"]), "窗口", rng.choice(["第一行", "第二行"])), "ext_id": f"f{rng.randrange(6)}", **extra}
        blobs = {} if extra.get("gone") else {"blobs": [{"sha256": rng.choice(audio)}]}
        return {"source": "iphone:voice", "kind": "voice.memo", "ext_id": f"v{rng.randrange(5)}", "payload": {"duration_s": 3}, **extra, **blobs}

    for _ in range(25):
        env.w.upload([one() for _ in range(rng.randrange(1, 4))])
        for _ in range(rng.randrange(4)):
            run_all(env.pool, env.ctx, rng.sample(REGISTRY, rng.randrange(1, len(REGISTRY))), limit=rng.choice([1, 2, 500]))
            rng.choice(workers).step()
    diaries = lambda: {p.name: p.read_text() for p in env.ctx.diary.glob("*.md")}       # noqa: E731
    idle(env, *workers)
    now, written = checked_tables(env, delivered), diaries()
    assert len(now["screen_summaries"]) >= 4 and written
    delivered.clear()
    replayed(env)
    idle(env, *workers)
    again = checked_tables(env, delivered)
    for t in now:
        assert now[t] == again[t], t
    assert written == diaries()
