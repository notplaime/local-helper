"""Process locally transcribed segments. Claim steps and write effects in one transaction.
The planner chooses the source segment, schedule and origin. Only reminders
and follow-ups are available on this channel. Deletion invalidates claims.
"""

from __future__ import annotations

import hashlib
import logging
import time
import uuid
from datetime import datetime, timedelta
from typing import Callable
from zoneinfo import ZoneInfo

from .. import authorization, erase, sensitive
from ..contracts import Conflict, Memo, Result
from ..gateway import Erased, afresh
from ..inference import ModelUnavailable
from ..projections import voice
from . import AUDIT_MEMO, INBOX, PROACTIVE, REMINDER, authority, consent, decisions, ledger, steps, when
from . import kernel, tools
from .when import day_time
from .followups import dependencies, plan_background, propose, skip_changed

log = logging.getLogger("local_helper.secretary")

CHUNK_CHARS = 1500           # 一块最多这么多字（约 4 分钟的话）
EXCERPT_S = 120              # 到点的跟进给本地模型看的原话：从说那件事起这么多秒


def zone_of(offset_min: int | None, t: datetime) -> str:
    """备忘只带时差（tz_offset_min）：和这台 Mac 的时区在那一刻的时差一样就用它，整点的用 Etc/GMT±N，别的用这台 Mac 的。"""
    local = when.local_zone()
    if offset_min is None or t.astimezone(ZoneInfo(local)).utcoffset() == timedelta(minutes=offset_min) or offset_min % 60:
        return local
    return f"Etc/GMT{-offset_min // 60:+d}"          # Etc/GMT-8 是东八区


def chunks(segments: list[dict]) -> list[list[dict]]:
    """转写的各段 → 一块一块（按段拼，每块最多 CHUNK_CHARS 字；一段本身就更长的自成一块）。"""
    out: list[list[dict]] = []
    size = 0
    for s in segments:
        if not s["text"].strip():
            continue
        if out and size + len(s["text"]) <= CHUNK_CHARS:
            out[-1].append(s)
            size += len(s["text"]) + 1
        else:
            out.append([s])
            size = len(s["text"])
    return out


# A projection can lag behind an incoming edit or deletion. Check the authoritative head even before dequeue.
_READY = (
    "SELECT r.seq AS record_seq, r.source_id, r.ext_id, r.device_id, r.t_event, r.tz_offset_min,"
    f" v.audio_sha256, v.segments, v.names FROM voice_transcripts v JOIN records r ON r.seq=v.record_seq AND {voice.MATCH}"
    " WHERE r.erased_by IS NULL AND NOT r.gone"
    " AND v.transcribed_at IS NOT NULL AND v.error IS NULL AND v.text <> ''"
    " AND EXISTS (SELECT 1 FROM record_blobs b WHERE b.record_seq=r.seq AND b.role='original' AND b.sha256=v.audio_sha256)"
    " AND NOT EXISTS (SELECT 1 FROM records n WHERE n.source_id=r.source_id AND n.kind=r.kind AND n.ext_id=r.ext_id"
    " AND n.erased_by IS NULL AND (n.t_captured,n.seq) > (r.t_captured,r.seq))"
    " AND NOT EXISTS (SELECT 1 FROM job_steps j WHERE j.record_seq=r.seq AND j.step='revoked')"
    " AND NOT EXISTS (SELECT 1 FROM memo_screens s WHERE s.source_id=r.source_id AND s.ext_id=r.ext_id"
    " AND s.audio_sha256=v.audio_sha256)")
WAITING = (_READY + f" AND NOT EXISTS ({steps.RESTING.format(seq='v.record_seq')})"
           " ORDER BY v.transcribed_at, v.record_seq LIMIT 1")


def next_waiting(app) -> dict | None:
    """下一条要筛的。有一步刚试过没做成的，过几分钟才轮到它。来源没获准给本地模型的先等着，不挡别的来源的。"""
    with app.pool.connection() as conn:
        authorization.as_model(conn, app.assistant.url)
        return conn.execute(WAITING, (steps.AGAIN,)).fetchone()


def link(job: dict) -> dict:
    """记在筛出来的提醒、消息、留底里的出处：哪条备忘的哪一版、开始录的时刻。"""
    return {"source_id": job["source_id"], "ext_id": job["ext_id"], "seq": job["record_seq"],
            "t_ms": ledger.ms(job["t_event"])}


def _memo(job: dict) -> consent.Memo:
    """同一条备忘，写进出处（consent.py）的样子。"""
    return consent.Memo(job["source_id"], job["ext_id"])


def source(conn, job: dict) -> None:
    """Recheck the exact ledger version, audio, transcript and collecting device before every derived write."""
    current = conn.execute(_READY + " AND r.seq=%s FOR SHARE OF v", (job["record_seq"],)).fetchone()
    if not current:
        raise Erased("memo superseded, deleted or already processed")
    if current != job:
        raise Erased("memo input changed")
    authority.collector(conn, current["device_id"])


def claim(conn, job: dict, step: tuple[str, dict] | None, records: list[dict]) -> None:
    """The receipt and its effects must be bound to the same authorized source."""
    source(conn, job)
    ref = link(job)
    finished = False
    for row in records:
        kind, payload = row["kind"], row["payload"]
        if kind not in (REMINDER, AUDIT_MEMO, PROACTIVE):
            continue
        memo = payload.get("memo") or {}
        if any(memo.get(k) != v for k, v in ref.items()):
            raise Conflict("unauthorized", retryable=False)
        if kind == REMINDER:
            stage = "inferred" if payload["origin"] == "inferred" else "asked"
            if not step or not any(step[0] == step_name(job, part, stage) and
                                   any(s["start"] == memo.get("at_s") for s in part) for part in chunks(job["segments"])):
                raise Conflict("unauthorized", retryable=False)
        if kind == AUDIT_MEMO:
            if step or payload.get("audio") != job["audio_sha256"]:
                raise Conflict("unauthorized", retryable=False)
            finished = True
    if step:
        if progress(conn, job).get(step[0], {}).get("done"):
            raise Erased("memo step already completed")
        steps.did(conn, job["record_seq"], *step)
        return
    if not finished:  # A privacy-pause notice is not a completed screening.
        return
    conn.execute("INSERT INTO memo_screens (record_seq, source_id, ext_id, audio_sha256) VALUES (%s, %s, %s, %s)",
                 (job["record_seq"], job["source_id"], job["ext_id"], job["audio_sha256"]))
    conn.execute("DELETE FROM job_steps WHERE step LIKE %s AND record_seq IN (SELECT seq FROM records WHERE source_id = %s"
                 " AND kind = 'voice.memo' AND ext_id = %s)", (job["audio_sha256"] + "/%", job["source_id"], job["ext_id"]))


def progress(conn, job: dict) -> dict[str, dict]:
    """这份录音的各步做到哪了：步子的名字 → 那一行。手机补送过一版（录音没变），前一版做过的也算。"""
    return {r["step"]: r for r in conn.execute(
        "SELECT j.step, j.done, j.tries, j.result FROM job_steps j JOIN records r ON r.seq = j.record_seq WHERE j.step LIKE %s"
        " AND r.source_id = %s AND r.kind = 'voice.memo' AND r.ext_id = %s ORDER BY j.done, j.tries",
        (job["audio_sha256"] + "/%", job["source_id"], job["ext_id"]))}


def step_name(job: dict, part: list[dict], what: str) -> str:
    """一步的名字：哪份录音、哪一块（起始秒、文字的指纹：重转过、分块变了，就是另一步）、摘提醒还是找跟进。"""
    text = hashlib.sha256("\n".join(s["text"] for s in part).encode()).hexdigest()[:12]
    return f"{job['audio_sha256']}/{part[0]['start']:g}/{text}/{what}"


def screen(app, job: dict) -> None:
    try:
        _screen(app, job)
    except Conflict as e:
        if e.result.code != "revoked":
            raise
        steps.revoked(app, job["record_seq"])
        log.info("口述备忘记录 %d 的来源已撤权，停止未提交步骤", job["record_seq"])


def _screen(app, job: dict) -> None:
    """筛一条备忘：先认他说没说别往外说（一步）；再每一块两步，先摘提醒，再找跟进（要看刚摘的，摘完或试满了才找）。每一步做成就写进总账，一步出错不连累别的，
    下一趟只补没做成的（steps.py）。每一步都做成了、试满了：收尾（_finish）。
    本地模型连不上：抛 ModelUnavailable。这一版、别的记录这时彻底删了：抛 gateway.Erased（Stale），正在做的这一步什么都不写；
    它还在的话循环会再来（server.screen_memos），从没做成的那一步接着做。"""
    start = job["t_event"].astimezone(when.zone(zone_of(job["tz_offset_min"], job["t_event"])))
    segs = job["segments"]
    parts, judged = chunks(segs), step_name(job, segs, "stay")
    with app.pool.connection() as conn:
        since = erase.ledger_top(conn)
        source(conn, job)
        done = progress(conn, job)
    if judged not in done:
        # 一段一段看，连着它前面那一段（一句话可能断在两段里），算这一段说完的时刻说的：那以后他又亲手打开的不停。没认完就断了的再来一趟，停过的不变
        said = [("\n".join(filter(None, (a, s["text"]))), ledger.ms(job["t_event"]) + round(s["end"] * 1000)) for a, s in zip(["", *(s["text"] for s in segs)], segs)]
        stay = consent.heard(app, said, {"by": "memo", "ext_id": job["ext_id"]},
                             lambda stopped: afresh(lambda: _paused(app, job, start, stopped)), verify=lambda conn: source(conn, job),
                             sources=(job["source_id"],))
        done[judged] = {"done": True, "tries": 0, "result": {"stay": stay}}
        app.write([], since=None, memo=job, step=(judged, done[judged]["result"]))           # 只出自这条备忘自己：它删了 claim 会拦
    names = [(part, step_name(job, part, "asked"), step_name(job, part, "inferred")) for part in parts]
    for part, asked, inferred in names:
        for name, run, ready in ((asked, _asked, lambda: True), (inferred, _inferred, lambda: steps.over(done.get(asked)))):
            if steps.over(done.get(name)) or not ready():
                continue
            t0 = time.monotonic()
            try:
                build, out, read = app.asking(lambda: run(app, job, part, start))
                with app.reminder_lock:          # 与对话操作串行，claim 和写入在同一事务
                    recs = build()
                    out["took_ms"] = round((time.monotonic() - t0) * 1000)
                    try:
                        app.write(recs, since=read, memo=job, step=(name, out))
                    except Conflict as exc:
                        skip_changed(out, exc)
                        app.write([], since=read, memo=job, step=(name, out))
                done[name] = {"done": True, "tries": 0, "result": out}
            except (Erased, ModelUnavailable):
                raise
            except Exception as e:  # noqa: BLE001 —— 这一步没做成：记一次，别的照做；试满了收尾时告诉他
                if isinstance(e, Conflict) and e.result.code == "revoked":
                    raise
                done[name] = app.step_failed("口述备忘", job["record_seq"], name, e)
    if all(steps.over(done.get(n)) for _, *two in names for n in two):
        _finish(app, job, start, names, done, done[judged]["result"]["stay"], since)


def _finish(app, job: dict, start: datetime, names: list[tuple], done: dict[str, dict], stay: bool, since: int) -> None:
    """各步都有了结果：留底一条；筛出了什么、有哪一段没筛成，在“秘书”对话里说一句，记成筛过了（同一个事务）。
    since：读各步的结果以前总账的最大编号。"""
    got = [done[n]["result"] for _, *two in names for n in two if done[n]["done"]]
    rec = {"memo": link(job), "audio": job["audio_sha256"], "stay": stay, "chunks": len(names),
           **{k: [x for r in got for x in r.get(k, [])] for k in ("observed", "found", "inferred", "made", "asked_again", "unclear", "dependencies")},
           "known": sum(r.get("known", 0) for r in got), "model": "、".join(dict.fromkeys(r["model"] for r in got)),
           "prompts": list(dict.fromkeys(r["prompt"] for r in got)), "usage": [r["usage"] for r in got],
           "took_ms": sum(r["took_ms"] for r in got), "error": None}
    if same := [r["same"] for r in got if r.get("same")]:
        rec["same"] = same
    lines = [line for r in got for line in r["lines"]]
    lost = []
    for part, asked, inferred in names:
        at = "" if len(names) == 1 else f"第 {int(part[0]['start'] // 60) + 1} 分钟起的那一段"
        for name, label, ask in ((asked, "里要提醒的没筛成", "，请在对话里再跟我说一遍"), (inferred, "里以后要跟进的事没找成", "")):
            if not done[name]["done"]:
                why = done[name]["result"]
                lost.append(f"- {at or '这条备忘'}{label}（{why['why']}，试了 {steps.TRIES} 次）{ask}。")
                rec["error"] = why["error"]
    audit = ledger.record(AUDIT_MEMO, f"{job['source_id']}|{job['ext_id']}|{job['record_seq']}", rec, ledger.now_ms())
    if lines or lost:
        n = len(rec["made"])
        app.say(INBOX, "memo", f"从你 {day_time(start, app.now())} 录的口述备忘里" + ("记下了：\n" if n else "听到这些：\n" if lines else "没筛完：\n")
                + "\n".join([*lines, *lost]),
                (f"从口述备忘里记下了 {n} 件事" if n else "口述备忘里有事没建提醒，要问你" if rec["unclear"] else
                 "口述备忘里说的已经记着了" if lines else "有一条口述备忘没筛成")
                + ("，有一段没筛成" if lines and lost else ""),
                since=since, seen={_memo(job)}.union(*(consent.unpack(r.get(k)) for r in got for k in ("seen", "noted"))),
                extra={"memo": link(job), "displayed": list(dict.fromkeys(m["reminder_id"] for m in [*rec["made"], *rec["asked_again"]]))},          # 这几行里说到的是哪几条：在这儿接着说「那条」，指的就是它们（correct.near）
                also=[audit], memo=job)
    else:
        app.write([audit], since=since, memo=job)
    log.info("口述备忘 %s：%d 块，建了 %d 条，没说清 %d 件，没筛成 %d 步，%.1f 秒", job["ext_id"], len(names), len(rec["made"]),
             len(rec["unclear"]), len(lost), rec["took_ms"] / 1000)


def _paused(app, job: dict, start: datetime, stopped: list[str]) -> None:
    """这条备忘停了哪几类授权，说一句。它这时彻底删了：抛 Erased，不说。"""
    with app.pool.connection() as conn:
        since = erase.ledger_top(conn)
    app.say(INBOX, "memo", f"你 {day_time(start, app.now())} 录的口述备忘里说到发不发云端：{sensitive.paused(stopped)}。",
            f"{sensitive.names(stopped)}先不发给云端了", since=since, seen={_memo(job)}, extra={"memo": link(job)}, memo=job)


def _asked(app, job: dict, part: list[dict], start: datetime):
    with app.pool.connection() as conn:
        since = erase.ledger_top(conn)
    assistant = app.using(job["source_id"])
    segments = [{"id": i, "at": (start + timedelta(seconds=s["start"])).isoformat(), "text": s["text"]}
                for i, s in enumerate(part)]
    context = dict(segments=segments, zone=start.tzinfo.key, names=job["names"])
    trace, ready, observed, now = [], [], [], app.now()

    def validate(plan: Memo, forbidden, _offered):
        batch, requested = [], set()
        if plan.reminders and "remind" in forbidden:
            raise Conflict("forbidden", policy=forbidden["remind"], retryable=False)
        for item in plan.reminders:
            if not 0 <= item.segment < len(part):
                raise Conflict("invalid_segment", segment=item.segment, count=len(part))
            tools.line(item.text)
            w = tools.schedule(item.schedule, now) if item.schedule else None
            if w:
                action = (item.segment, item.text, ledger.ms(w.due), item.schedule.zone, item.schedule.repeat, item.schedule.until)
                if action in requested:
                    raise Conflict("duplicate_action", segment=item.segment)
                requested.add(action)
            batch.append((item, w))
        ready.extend(batch)
        return Result("validated", {"count": len(batch)})

    sources = plan_background(app, assistant, context, since, trace, observed,
                              source_check=lambda conn: source(conn, job), validate=validate)
    out = dict(found=trace, observed=observed, made=[], asked_again=[], unclear=[], lines=[], model=assistant.name,
               prompt=f"memo-{assistant.policy.version}", usage=trace[-1]["usage"],
               seen=consent.pack({_memo(job)} | sources), noted=consent.pack(set()))

    def build():
        recs = []
        for item, timing in ready:
            at = part[item.segment]["start"]
            if timing is None:
                out["unclear"].append({"what": item.text, "at_s": at})
                out["lines"].append(f"- 「{item.text}」没建提醒，时间还不清楚。")
                continue
            _reminder(app, job, item.text, timing, item.origin, item.schedule.at, out["prompt"], at,
                      item.schedule.zone, now, recs, out)
        return recs
    return build, out, since


def _inferred(app, job: dict, part: list[dict], start: datetime) -> tuple[Callable[[], list[dict]], dict, int]:
    with app.pool.connection() as conn:
        since = erase.ledger_top(conn)
    assistant = app.using(job["source_id"])
    trace, observed = [], []
    segments = [{"id": i, "at": (start + timedelta(seconds=s["start"])).isoformat(), "text": s["text"]}
                for i, s in enumerate(part)]
    ready, sources = propose(app, assistant, segments, start.tzinfo, [], since, trace, observed, names=job["names"],
                             source_check=lambda conn: source(conn, job))
    out = dict(inferred=trace, observed=observed, dependencies=dependencies(ready), made=[], lines=[],
               model=assistant.name, prompt=f"infer-{assistant.policy.version}",
               usage=trace[-1]["usage"], seen=consent.pack(sources | {_memo(job)}), noted=consent.pack(set()))

    def build():
        recs = []
        for item, w, habit in ready:
            _reminder(app, job, item.what, w, "inferred", item.when, out["prompt"], part[item.segment]["start"],
                      start.tzinfo.key, app.now(), recs, out, habit)
        return recs
    return build, out, since


def _reminder(app, job, what: str, w: when.When, origin: str, said: str | None, prompt: str, at_s: float, tz: str, real_now: datetime,
              recs: list[dict], out: dict, habit=None) -> None:
    """A step is claimed once per audio, segment and operation, independent of wording."""
    zone, first = when.zone(tz), datetime.fromisoformat(w.how["first"]) if "first" in w.how else w.due
    due, due_ms, repeat, late = w.due, ledger.ms(w.due), w.repeat, first <= real_now
    rid, t = str(uuid.uuid4()), ledger.now_ms()
    p = {"reminder_id": rid, "conversation_id": INBOX, "text": what, "due_ms": due_ms, "tz": tz, "status": "active",
         "fired_ms": None, "turn": None, "created_ms": t, "origin": origin, "when": said, "how": w.how,
         "repeat": repeat, "model": out["model"], "prompt": prompt, "memo": {**link(job), "at_s": at_s}, "seen": out["seen"]}
    recs += [ledger.record(REMINDER, rid, p, t), *decisions.of_reminder(p, habit=habit)]
    if late:
        recs.append(decisions.late(p, first, real_now))
    out["made"].append({"reminder_id": rid, "what": what, "origin": origin, "due": due.isoformat(), "late": late,
                        "repeat": repeat and repeat["text"], "at_s": at_s})
    shown = day_time(due.astimezone(zone), real_now)
    if origin == "inferred":
        out["lines"].append(f"- {shown} 来问你：{what}")
    else:
        heard = "（从口述安排中提取）" if origin == "heard" else ""
        timing = f"{repeat['text']}，下一次 {shown}" if repeat else shown
        out["lines"].append(f"- {timing} 提醒你：{what}{heard}。")


def excerpt(conn, memo: dict) -> tuple[str | None, datetime | None]:
    """到点的跟进要看的原话：这条备忘（当前转好的那一版）从说那件事起 EXCERPT_S 秒里的几段，和说的那一刻。
    备忘删了、转写表正在重转：（None，说的那一刻）。"""
    said = datetime.fromtimestamp(memo["t_ms"] / 1000 + memo["at_s"]).astimezone()
    row = conn.execute("SELECT v.segments FROM voice_transcripts v JOIN records r ON r.seq = v.record_seq"
                       " WHERE v.source_id = %s AND v.ext_id = %s AND v.text IS NOT NULL AND r.erased_by IS NULL"
                       " AND NOT r.gone ORDER BY v.record_seq DESC LIMIT 1", (memo["source_id"], memo["ext_id"])).fetchone()
    if row is None:
        return None, said
    segs = [s["text"] for s in row["segments"] if memo["at_s"] <= s["start"] < memo["at_s"] + EXCERPT_S]
    return "\n".join(segs) or None, said


# ───────────── 给手机：自己传的备忘转出的文字（docs/秘书接口.md 第 3.8 节）─────────────

MAX_IDS = 100


def transcripts(conn, device_id: str, ext_ids: list[str]) -> list[dict]:
    """这台设备传的这些备忘：转写的状态、全文、各段。不是这台设备传的、没收到的：unknown；彻底删了：erased（什么都不给）；
    手机上删了：gone；等着转（包括投影器还没跟上）：waiting；没转成：failed；转好了：done，带 text、segments、transcribed_ms。"""
    rows = conn.execute(
        "SELECT r.ext_id, r.seq, r.erased_by, r.gone, v.text, v.segments, v.error, v.transcribed_at"
        " FROM records r LEFT JOIN voice_transcripts v ON v.record_seq = r.seq"
        " WHERE r.kind = 'voice.memo' AND r.device_id = %s AND r.ext_id = ANY(%s)"
        " ORDER BY r.ext_id, r.t_captured DESC, r.seq DESC", (device_id, ext_ids)).fetchall()
    by: dict[str, list[dict]] = {}
    for r in rows:
        by.setdefault(r["ext_id"], []).append(r)
    out = []
    for x in ext_ids:
        versions = by.get(x, [])
        head = next((v for v in versions if v["erased_by"] is None), None)
        if not versions:
            out.append({"ext_id": x, "status": "unknown"})
        elif head is None:
            out.append({"ext_id": x, "status": "erased"})
        elif head["gone"]:
            out.append({"ext_id": x, "status": "gone"})
        elif head["transcribed_at"] is None:
            out.append({"ext_id": x, "status": "waiting"})
        elif head["error"] is not None:
            out.append({"ext_id": x, "status": "failed"})
        else:
            out.append({"ext_id": x, "status": "done", "text": head["text"], "segments": head["segments"],
                        "transcribed_ms": ledger.ms(head["transcribed_at"])})
    return out
