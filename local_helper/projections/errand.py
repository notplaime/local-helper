"""办事（./do，errand/gate.py 记的，docs/protocol.md「办事」）：一件事在检索里是一篇。

标题是哪个网站、那张表叫什么；正文是他说的话（回它停下来问的，带上它问的；它干活时插进来的一句标明没当依据）、办完了没有（最后一次判的结论和逐条的判定，errand/check.py）、
它没停下来问就做了的（交、发、删、同意、传、登录、跑命令……，alone）、每一格填了什么和依据（填过几次的写最后一次，带上以前填的）、停下来问他的和他的回答、
难题问 Gemini 的问话和回答（真名的；换了代号的那两份不放）、它每一轮末尾说的话（没找到依据的几句标出来；退回去重说的那一版不放）。
存下来的网页（errand.page）、命令的输出不进这一篇：输出写着在哪条记录里。
这一篇会给秘书看：里面的字出自哪里、发不发得了云端，看 consent.py 的 _quoted。
种类写 errand.doc，ext_id 是这件事的编号，seq 是它最后一条记录（get_record 按它取回整篇）。全文、向量、扫名字三个投影器碰到它的
任何一条记录就把这一篇重做一遍。
有一条记录写不出来（缺一样、类型不对）：这一篇里没有它，别的照写；错记在它自己上（indexed）。
"""

from __future__ import annotations

import re
from collections import Counter
from datetime import datetime, timedelta, timezone

from psycopg import Connection, Cursor

from . import note_error

SOURCE, SAID, STEP, RUN, DOC = "mac:errand", "errand.said", "errand.step", "errand.run", "errand.doc"
PAGE, NEEDS, VERDICT, CONSULT, REPLY = "errand.page", "errand.needs", "errand.verdict", "errand.ask", "errand.reply"
PARTS = (SAID, STEP, RUN, VERDICT, CONSULT, REPLY)      # 写进一篇（DOC）的几种
# 做的这一下是哪一类（kind，关卡认的）。改不回的在前。只用来告诉他，看不出的是 null
KINDS = {"pay": "付钱", "submit": "提交", "send": "发送", "delete": "删除", "agree": "同意条款", "sign": "签名", "register": "注册", "upload": "上传", "login": "登录", "command": "跑命令"}
FINAL = ("pay", "submit", "send", "delete", "agree", "sign", "register")      # 做了就改不回的
USUAL = {"upload": "upload", "password": "login", "answer": None, "run": "command"}      # 这几种动作一定告诉他，平常是哪一类
FROM = {"chrome": "用的是 Chrome 存着的", "typed": "用的是你在对话里打的", "keychain": "用的是钥匙串里存着的", "asked": "你当场输的", "new": "新生成的，存进了钥匙串"}
FOUND = {"run": "命令的输出里", "read_file": "文件里", "grep_search": "文件里"}      # 查到的原文在哪（cites 的 found：工具名）；别的几样查的都是总账
STATUS = {"satisfied": "办到了", "unmet": "没办到", "unknown": "看不出"}
Quote = tuple[str, str, list | None, int | None]           # 引着记住的一句（_quote）
LISTED = ("about_me", "habit")      # 照记住的事填的：source 是编号的单子，关卡照单子一条引一处（errand/gate.py 的 numbered）
PASTE = re.compile(r"\[Pasted Content \d+ chars\](?: #\d+)?")      # 他贴进来的一大段，在 typed 里只剩这个占位


def id_of(ext_id: str) -> str:
    """一条记录属于哪件事。"""
    return ext_id.split("/", 1)[0]


def name(p: dict) -> str:
    """一格的名字：「行程 / 职业」。"""
    return f"{p['group']} / {p['on']}" if p.get("group") else p["on"] or "（没写字的按钮）"


def half(p: dict) -> str:
    """做了，可是不能当成办成了的，补一句。"""
    if p.get("running"):
        return "（到最后看的时候还在跑）"
    return ("（做成没有不知道）" if p.get("late") else "（网页看着没变）" if p.get("changed") is False else "（网页上没看到它的名字）" if not p.get("shown", True)
            else "（没拿到退出码）" if p.get("exit", 0) is None else "") + "（填完网页自己走了）" * bool(p.get("left"))


def button(p: dict) -> str:
    """按的那一个，和按了以后怎样。"""
    return (p["on"] or "没写字的按钮") + half(p)


def got(p: dict) -> str:
    """按了以后下载下来的文件。"""
    return f"，下载了 {p['download']['path']}（{p['download']['bytes']} 字节）" if p.get("download") else ""


def did(p: dict) -> str:
    """做的这一下，一句。"""
    match p["do"]:
        case "open":
            return f"打开 {p['url']}{half(p)}"
        case "click":
            return (f"按「{p['on']}」" if p["on"] else "按那个没写字的按钮") + half(p) + got(p)
        case "upload":
            return f"把 {p['path']} 传到「{name(p)}」" + (f"（{p['bytes']} 字节）" if "bytes" in p else "") + half(p)
        case "password":
            return f"在「{name(p)}」填密码（" + "，".join(x for x in (p.get("account") and f"账号 {p['account']}", FROM.get(p.get("from"))) if x) + "）" + half(p)
        case "answer":
            return f"网页弹出「{p['message']}」，点{'确定' if p['ok'] else '取消'}{half(p)}"
        case "run":
            return f"跑命令 {p['command']}" + (f"（退出码 {p['exit']}）" if p.get("exit") is not None else "") + half(p)
    return {"勾上": f"勾上「{name(p)}」", "不勾": f"不勾「{name(p)}」"}.get(p["value"], f"「{name(p)}」填「{p['value']}」") + half(p)


def alone(p: dict) -> bool:
    """没停下来问就做了、要告诉他的：认得出是哪一类的，传文件、填密码、点网页弹的框、跑命令，拦过一次它坚持要点、要打开的。
    secretary/errands.py 的 WAITING 里用 SQL 写了同样的一句。"""
    return p["state"] == "done" and not p["why"] and bool(p.get("kind") or p["do"] in USUAL or p["do"] != "fill" and p.get("insisted"))


def sort(p: dict) -> str | None:
    """做的这一下算哪一类。网页弹的框点了取消的，什么都没做成，哪一类都不算。"""
    return None if p.get("ok") is False else p.get("kind") or USUAL.get(p["do"])


def what(p: dict) -> str:
    """它自己做的一下，带上是哪一类（看动作就知道的不写）。"""
    kind = sort(p)
    return did(p) + (f"（{KINDS[kind]}）" if kind and kind != USUAL.get(p["do"]) else "")


def marks(p: dict) -> str:
    """关卡放行时看出来的、拦过一次它坚持的、在他没提过的网站上填的，接在依据后面。"""
    return (f"；{p['note']}" if p.get("note") else "") + (f"；先拦过一次（{p['insisted'].removeprefix('没做：')}），它坚持" if p.get("insisted") else "") + "；这个网站你没提过" * bool(p.get("stranger"))


def reason(p: dict, offset_min: int) -> str:
    """它自己做的一下，凭什么：命令写为什么跑，填的一格写取自哪里。"""
    why = f"；为什么跑：{p['for']}" if p.get("for") else "" if p["do"] != "fill" else f"；它的理由：{p['source']}" if p["basis"] == "guess" else f"；填的取自{basis(p, offset_min)}"
    return "它自己做的，没停下来问你" + why + marks(p)


def place(kind: str, p: dict) -> str:
    """一条记录是这件事的哪一处，给人看的（不写填的是什么）。"""
    if kind == STEP:
        p = {"do": None, "on": None, "url": None, "value": None, **p}
        return {"fill": f"填「{name(p)}」", "upload": f"传到「{name(p)}」的文件", "password": f"「{name(p)}」填的密码", "answer": "网页弹的一个框",
                "run": "跑的一条命令"}.get(p["do"]) or did({**p, "download": None})
    return {SAID: "你说的话", PAGE: "存下的网页", NEEDS: "从你的话里拆出的要求", VERDICT: "办完了没有的判定", CONSULT: "问 Gemini 的难题", REPLY: "它说的话"}.get(kind, kind)


def basis(p: dict, offset_min: int) -> str:
    """这一格的值取自哪里，说的是别人的写上是谁，推的写上怎么推的，网页改过的写上填的是什么。offset_min：这条记录的 tz_offset_min，“几点”照它写。"""
    cut = f"；填的是「{p['typed']}」，网页改成了这样" if p.get("typed") else ""
    if p["basis"] == "guess":
        return ("照 Gemini 的说法：" if p.get("gemini") else "没找到依据，我猜的：") + p["source"] + cut
    how = f"；推出来的：{p['how']}" if p.get("how") else "" if p["exact"] or cut else "；那里没有一模一样的字，是推出来的"
    return ("、".join(dict.fromkeys(cited(c, offset_min) for c in p["cites"])) or f"它说的出处「{p['source']}」") + (f"；说的是{p['whose']}" if p.get("whose") else "") + how + cut


def cited(c: dict, offset_min: int) -> str:
    """关卡找到的一处原文。"""
    if "found" in c:
        return f"{FOUND.get(c['found'], '你的记录里')}查到的「{c['line']}」" + (f"（{c['of']}）" if c.get("of") else "") + (f"（记录 {c['seq']}）" if c.get("seq") else "")
    if "id" in c:
        return ("“关于我”里的 " if c["id"].startswith("f") else "你的习惯 ") + f"{c['id']}「{c['line']}」"
    if "t_ms" in c:
        return f"你 {datetime.fromtimestamp(c['t_ms'] / 1000, timezone(timedelta(minutes=offset_min))):%H:%M} {'贴进来的' if c['pasted'] else '说的'}「{c['line']}」" + (f"，答的是「{c['asked']}」" if c.get("asked") else "")
    return f"网页上写的「{c['line']}」"


def loose(p: dict) -> bool:
    """没问就按了、关卡没认出是哪一类的一下（下一步、展开，也可能是交）。没有 kind 这一项的是以前的：那时认不出的都停下来问过。"""
    return p["do"] == "click" and p["state"] == "done" and not p["why"] and "kind" in p and not alone(p)


def others(ps: list[dict]) -> str:
    """认不出是哪一类的几下（loose），一句。"""
    return "还按过，没认出是交、发、删这几类的：" + "、".join(x + f" {n} 次" * (n > 1) for x, n in Counter(f"「{button(p)}」{got(p)}" for p in ps).items())


def hanging(p: dict) -> bool:
    """放行了、问了他，还没有下文的一下：正在做，或者做到一半断了（断电、程序没了），下次起 ./do 关卡才补记。以前的（没有 kind）不说。"""
    return "kind" in p and p["state"] in ("doing", "asking") and p["do"] != "open"


def halfway(ps: list[dict]) -> str:
    """还没有下文的几下（hanging），一句。"""
    return "做到一半、还没有下文的：" + "、".join(place(STEP, p) + "（停下来问过你）" * (p["state"] == "asking") for p in ps)


def answered(p: dict) -> str:
    """停下来问他的，他怎么答的。"""
    if p["state"] == "refused":
        return "你没点头" + (f"，说「{p['answer']}」" if p.get("answer") else "")
    if p.get("dispatched") is False:
        return f"未核验到派发，无法确认你的决定。工具报错：{p['error']}"
    return "你点了头" + (f"，没做成：{p['error']}" if p["state"] == "failed" else "")


def consulted(p: dict) -> str:
    """难题问 Gemini 的一次（errand.ask），后来怎样了，一句。"""
    return {"done": "答了", "refused": "要发以前停下来问你，你没点头" + (f"，说「{p['answered']}」" if p.get("answered") else "") + "，没有发",
            "denied": f"没有发：{p.get('why')}", "failed": ("发出去了，没等到回答：" if p.get("sent") else "没有发：") + str(p.get("error"))}.get(p["state"], "还没有回答")


def verdict(p: dict) -> dict:
    """办完了没有（errand.verdict 的一版）给人看的那几样。"""
    return {"verdict": p["verdict"], "missing": p["missing"], "why": p["why"],
            "requirements": [{k: r[k] for k in ("id", "text", "status", "reason")} for r in p["requirements"]]}


def gist(v: dict) -> str:
    """结论一句：办完了；没办完，差：…；填好了，等你说交；要你看：…。"""
    return {"办完了": "办完了", "没办完": "没办完，差：" + "；".join(v["missing"]), "等你说交": "填好了，等你说交（" + "；".join(v["why"]) + "）"}.get(v["verdict"], "要你看：" + "；".join(v["missing"] + v["why"]))


def _version(k: object) -> bool:
    """是不是写全了记住的事的一版：[编号, 建的时刻, 改的时刻]。"""
    return isinstance(k, list) and [type(x) for x in k] == [str, int, int]


def _quote(c: dict, n: int) -> Quote | None:
    """cites 里引着记住的一句：（编号，那一句，它自己写着的是哪一版，它在总账里的编号）。两个时刻都没有的说不出哪一版，是 None；没写总账编号的也是。
    关卡把两个时刻一起记（errand/gate.py 的 numbered），只有一个、不是整数的是写坏了，总账编号不可能的（_before）也是：这一处整个读不出来，不照字去猜。"""
    version = [c.get("id"), c.get("created_ms"), c.get("changed_ms")] if "created_ms" in c or "changed_ms" in c else None
    seq = _before(c, n) if _numbered(c) else None
    whole = isinstance(c.get("id"), str) and isinstance(c.get("line"), str) and (version is None or _version(version)) and (seq is not None or not _numbered(c))
    return (c["id"], c["line"], version, seq) if whole else None


def _numbered(c: dict) -> bool:
    """这一处是不是照总账里的编号引的。"""
    return "found" in c or "seq" in c


def _before(c: dict, n: int) -> int | None:
    """cites 里引着总账里的一版：它的编号。引它的这一条（n）写下时已经有的才算：是这一条自己、比它晚、不是编号的，都不可能查到过，说不出引的是哪一版。"""
    seq = c.get("seq")
    return seq if type(seq) is int and 0 < seq < n else None


def _borne_out(p: dict, cites: list[dict], quotes: list[Quote], seqs: list[int]) -> bool:
    """依据（basis）说这一格是照总账里的几条填的：cites 里是不是每一处都写明了是哪一条；照记住的事填的，是不是正好就是 source 单子上的那几条。
    少一条、多一条、丢了编号、source 不是单子、单子是空的（关卡不收），都是写坏了：少的是哪一版说不出，不照 source 的字去找。别的依据（网页、他说的、猜的）不用引总账。"""
    if p.get("basis") not in (*LISTED, "found"):
        return True
    ids = p["source"].replace("、", " ").replace(",", " ").split() if isinstance(p.get("source"), str) else []
    return 0 < len(cites) == len(quotes) + len(seqs) and (p["basis"] == "found" or bool(ids) and sorted(q[0] for q in quotes) == sorted(set(ids)))


def recalled(r: dict) -> tuple[list[list], list[Quote], set[int], bool]:
    """这一条是照记住的哪几条写的，只看它自己记着的（lineage.py）：
      · 宿主给写它的模型看过哪几版（memory_reads：[编号, 建的时刻, 改的时刻]）
      · 它引着哪几句（cites 里有编号 id 的，_quote）。同一处又写着 seq 的，两样说的是同一版
      · 它只照编号引着总账里的哪几版（cites 里没有 id、有 seq 的，_before）
      · 说全了没有。没记 memory_reads 的、有一项不是这个样子的、引的和依据对不上的（_borne_out）、模型那时用得了不限范围的命令和读文件的（回话，带 kind 的一步，
        它停下来问的），都不全。没有 cites 这一项的是没引（打开、点、拦下的），有这一项、不是一个列表的是写坏了。
    说不说得全，和 consent.py 的 _quoted 是同一条规则，两处一起改（tests/test_lineage.py 比着）。只差三样，那边都不看：cites 里的两个时刻（字一样的几版都算上）、
    cites 里的 seq（引编号的都是记 memory_reads 以前的，那边已经算说不清）、引的和依据对不对得上。"""
    kind, p = r["kind"], r["payload"]
    reads, cites = p.get("memory_reads") if kind in (STEP, CONSULT, VERDICT) else [], p.get("cites", [])
    whole = isinstance(reads, list) and isinstance(cites, list) and not (kind == REPLY or kind == STEP and "kind" in p or kind == SAID and "asked" in p)
    reads, cites = (x if isinstance(x, list) else [] for x in (reads, cites))
    versions = [k for k in reads if _version(k)]
    quotes = [_quote(c, r["seq"]) for c in cites if isinstance(c, dict) and "id" in c]
    seqs = [_before(c, r["seq"]) for c in cites if isinstance(c, dict) and "id" not in c and _numbered(c)]
    named = None not in quotes and None not in seqs and all(isinstance(c, dict) for c in cites) and _borne_out(p, cites, quotes, seqs)
    return versions, [q for q in quotes if q], {n for n in seqs if n}, whole and named and len(versions) == len(reads)


def docs(cur: Cursor | Connection, ids: list[str]) -> list[tuple[dict, str, str]]:
    """这几件事各写成一篇：（像一条记录的头，标题，正文）。记录全删了的没有；来源说删了的（gone）、写不出来的不写进去。"""
    return _docs(cur, ids)[0]


def indexed(cur: Cursor, projector: str, ids: list[str]) -> list[tuple[dict, str, str]]:
    """给投影器用的 docs：写不出来的那几条，错记在它们自己上。"""
    out, bad = _docs(cur, ids)
    for seq, why in bad:
        note_error(cur, projector, seq, why)
    return out


def _docs(cur: Cursor | Connection, ids: list[str]) -> tuple[list[tuple[dict, str, str]], list[tuple[int, str]]]:
    """（各篇，写不出来的记录：（编号，原因））。一条写不写得出来，单拿它写一篇试。"""
    by: dict[str, list[dict]] = {}
    bad: list[tuple[int, str]] = []
    for r in cur.execute(
            "SELECT * FROM (SELECT DISTINCT ON (kind, ext_id) seq, kind, ext_id, t_event, tz_offset_min, gone, payload FROM records WHERE source_id = %s"
            " AND kind = ANY(%s) AND split_part(ext_id, '/', 1) = ANY(%s) AND erased_by IS NULL ORDER BY kind, ext_id, t_captured DESC, seq DESC) r"
            " WHERE NOT gone ORDER BY t_event, seq", (SOURCE, list(PARTS), sorted(ids))):
        try:
            _write([r])
        except Exception as e:  # noqa: BLE001 —— 只算字，不碰别的：出什么错都是这条的内容不对
            bad.append((r["seq"], f"{type(e).__name__}: {e}"))
        else:
            by.setdefault(id_of(r["ext_id"]), []).append(r)
    return [({"source_id": SOURCE, "kind": DOC, "ext_id": i, "seq": max(r["seq"] for r in rs), "t_event": rs[0]["t_event"],
              "records": rs}, *_write(rs))      # records：写进这一篇的每一条（lineage.py）
            for i, rs in sorted(by.items())], bad


def _write(rs: list[dict]) -> tuple[str, str]:
    steps = [r["payload"] for r in rs if r["kind"] == STEP]
    uniq = lambda key: "、".join(dict.fromkeys(p[key] for p in steps if p.get(key) and p["state"] == "done"))      # noqa: E731
    cells: dict[str, list[dict]] = {}
    for r in rs:
        if r["kind"] == STEP and r["payload"]["do"] == "fill" and r["payload"]["state"] == "done":
            cells.setdefault(r["payload"]["cell"], []).append(r)
    filled = [did(p) + f"（{basis(p, c[-1]['tz_offset_min'])}{marks(p)}" + "".join(f"；先填过「{r['payload']['value']}」" for r in c[:-1] if r["payload"]["value"] != p["value"]) + "）"
              for c in cells.values() for p in [c[-1]["payload"]] if not alone(p)]
    said = [(f"（它问：{p['asked']}）" if p.get("asked") else "") + p["said"] + "（它干活时插进来的，没当依据）" * bool(p.get("loose")) for r in rs if r["kind"] == SAID for p in [r["payload"]]]
    asked = [f"{did(p)}：{answered(p)}" for p in steps if p["why"] and p["state"] in ("done", "refused", "failed")]
    own = [f"{what(p)}：{reason(p, r['tz_offset_min'])}" + f"；输出在记录 {r['seq']}" * bool(p.get("output")) for r in rs if r["kind"] == STEP for p in [r["payload"]]
           if alone(p) and (p["do"] != "fill" or r is cells[p["cell"]][-1])]
    own += [f(rest) for f, which in ((others, loose), (halfway, hanging)) if (rest := [p for p in steps if which(p)])]
    replied = [p["reply"] + "".join(f"\n（没找到依据：「{x['claim']}」，{x['why']}）" for x in p["unfounded"]) for r in rs if r["kind"] == REPLY for p in [r["payload"]]]
    gemini = [f"问：{p['question']}\n" + (f"答：{p['answer']}" if p["state"] == "done" else consulted(p)) for r in rs if r["kind"] == CONSULT for p in [r["payload"]]]
    last = next((r["payload"] for r in rs if r["kind"] == VERDICT), None)
    judged = [f"{gist(verdict(last))}（做了 {last['upto']['steps']} 步以后判的）",
              *(f"{x['id']} {x['text']}：{STATUS[x['status']]}，{x['reason']}" for x in last["requirements"])] if last else []
    out = [(head, lines) for head, lines in (("你说的：", said), ("办完了没有：", judged), ("它自己做的：", own), ("填的：", filled),
                                            ("停下来问过你的：", asked), ("难题问过 Gemini 的：", gemini), ("它说的：", replied)) if lines]
    return " ".join(x for x in ("办事", uniq("site"), uniq("title")) if x), "\n".join("\n".join([head, *lines]) for head, lines in out)


class Touched:
    """这一批里碰到了哪几件事。"""

    def __init__(self) -> None:
        self.ids: set[str] = set()

    def add(self, rec: dict) -> bool:
        """是办事的记录就记下，回 True。"""
        if rec["source_id"] == SOURCE:
            self.ids.add(id_of(rec["ext_id"]))
        return rec["source_id"] == SOURCE

    def take(self) -> list[str]:
        out, self.ids = sorted(self.ids), set()
        return out
