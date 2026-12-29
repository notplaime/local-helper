"""口述备忘的文字：每条带录音的 voice.memo 在这台 Mac 上转一次（transcribe.py：Qwen3-ASR + Silero VAD），docs/语音转文字.md。

两部分，照看图描述（describe.py、worker.py）的做法：
  · 投影器（跟着总账走，很快）：按记录的种类认（voice.memo，不看来源）。当前版本带录音的，在 voice_transcripts 里建一行等着转；
    换了版本、手机上删了（gone）、彻底删除（erase.py）：以前的行删掉，再按现在的当前版本建。换模型、改切段的做法，
    指纹就变，清空重转。
  · 后台活（VoiceWorker，常驻时单开一个线程，和看图描述、总结的线程互不等）：挑一条等着的（新录的先转），起子进程转写，
    转完写进这一行。一段长录音在转的时候，别的投影器、别的后台活照常走。
    写的时候确认这一行还在（投影器没删）、那条记录没删：转写的时候被删了的，结果不写，什么都不留。
    写好一条，让全文、向量、总结把它所在的 10 分钟重算一遍（projection_touches），文字另成一条进检索（kind 是 voice.transcript，
    seq 是那条备忘）。日志里不写转出的字。

录音坏了（transcribe.Failed）：记进这一行的 error 和 projection_errors，往下走；`local-helper retry voice_transcripts` 重转一遍。
没转完、不怪录音（transcribe.Stopped：子进程没起好、被杀掉、过了时限），模型没装：后台活报错（state.error），这条照样等着，
先转别的，别的都转过了再转它（later）：不知道是这台 Mac 的毛病，还是这一条总是这样，两样都不挡着别的。

词典里的名字（homophones.py）：转完时和文字一起算出“听着像词典里名字的地方”（names），记下词典的指纹（names_dict）。
后台活每一步先读词典：词典改了，指纹对不上的行只重算名字（不重转、不重筛），名字变了就让全文、总结把那 10 分钟重算
（检索里那条的标题是这些名字；那一小时总结的资料里有它们）。
词典没有、有认不出的行：照常转（入口照常筛），只是不带名字（names、names_dict 留空）；读不了的原因写进
state.dictionary_error（local-helper status 里看得到，带第几行）。改好以后，空着的行和别的行一样由重算补上名字。
"""

from __future__ import annotations

import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Callable

from psycopg import Connection, Cursor
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from .. import authorization, homophones
from ..pseudonym import DictionaryError
from ..blobstore import blob_key
from ..ingest import LEDGER_LOCK
from . import Ctx, Projector, RetryLater, load_state, save_state, screen, touch

log = logging.getLogger("local_helper.voice")

MEMO = "voice.memo"
TRANSCRIPT = "voice.transcript"       # 检索、向量里的种类
INDEXERS = ("search", "vectors", "screen_summaries", "name_scan")   # 写好一条以后，要重算这 10 分钟的投影器（总结：summary.py；扫名字：name_scan.py）
POLL = 30.0                           # 没活可干时，隔多久再看一次
RENAME = 100                          # 词典改了以后，一步最多重算几条的名字
RENAMED = ("search", "screen_summaries")   # 一条的名字变了：重算这 10 分钟的投影器（检索的标题、那一小时总结的资料）

# 当前版本、没删的记录（彻底删除过的版本、来源声明删了的都不算）
_CURRENT = ("r.erased_by IS NULL AND NOT r.gone AND NOT EXISTS (SELECT 1 FROM records n WHERE n.source_id = r.source_id"
            " AND n.kind = r.kind AND n.ext_id = r.ext_id AND n.erased_by IS NULL AND (n.t_captured, n.seq) > (r.t_captured, r.seq))")
# 一行转写（v）和它写着的那条记录（r，编号是 record_seq）说的是不是同一条备忘。拿它的字去写别的（summary.py、secretary/memos.py）都照这一条：对不上的，说不出字是哪一条的
MATCH = f"r.kind = '{MEMO}' AND r.source_id = v.source_id AND r.ext_id = v.ext_id AND r.t_event = v.t_event"
_JOB = ("SELECT v.record_seq, v.source_id, v.ext_id, v.t_event, v.audio_sha256, r.payload->>'duration_s' AS duration_s"
        " FROM voice_transcripts v JOIN records r ON r.seq = v.record_seq")
_WAITING = _JOB + (" WHERE v.transcribed_at IS NULL AND r.erased_by IS NULL AND NOT v.record_seq = ANY(%s) AND v.source_id = ANY(%s)"
                   " ORDER BY v.t_event DESC, v.record_seq DESC LIMIT 1")

_STORE = (
    "UPDATE voice_transcripts v SET segments = %(segments)s, text = %(text)s, error = %(error)s, model = %(model)s,"
    " audio_s = %(audio_s)s, took_ms = %(took_ms)s, names = %(names)s, names_dict = %(names_dict)s, transcribed_at = now()"
    " WHERE v.record_seq = %(record_seq)s AND v.audio_sha256 = %(audio_sha256)s"
    # 转的时候这条被删了（erase.py）：不写。投影器跟上以后这一行也删掉
    " AND EXISTS (SELECT 1 FROM records r WHERE r.seq = v.record_seq AND r.erased_by IS NULL AND NOT r.gone)")

# 没转成的：projection_errors 里这个投影器的一行，那一行还在、还是没转成、记录没删
_FAILED = _JOB + (" JOIN projection_errors e ON e.record_seq = v.record_seq AND e.name = %s"
                  " WHERE v.error IS NOT NULL AND r.erased_by IS NULL ORDER BY v.t_event DESC, v.record_seq DESC")
_STALE = ("DELETE FROM projection_errors e WHERE e.name = %s AND NOT EXISTS (SELECT 1 FROM voice_transcripts v"
          " WHERE v.record_seq = e.record_seq AND v.error IS NOT NULL)")


def audio(head: dict) -> str | None:
    """这一版带的录音（role 是 original 的文件）的指纹。"""
    return next((b["sha256"] for b in head.get("blobs", []) if b["role"] == "original"), None)


def docs(cur: Cursor, source_id: str, start: datetime, names: bool = False) -> list[tuple[dict, str, str]]:
    """这个来源从 start 起 10 分钟里开始录的、转好了的备忘（当前版本、没删的），给全文和向量用：（像一条记录的头，标题，正文）。
    names：标题写听着像的那几个名字（词典里的写法，别名连着真名），按词典的写法也搜得到（全文用；向量不用）。"""
    return [({"source_id": source_id, "kind": TRANSCRIPT, "ext_id": r["ext_id"], "seq": r["record_seq"],
              "t_event": r["t_event"]},
             "、".join(dict.fromkeys(x for p in r["names"] or [] for x in (p["name"], p.get("real")) if x)) if names else "",
             r["text"]) for r in cur.execute(
        "SELECT v.record_seq, v.ext_id, v.t_event, v.text, v.names FROM voice_transcripts v JOIN records r ON r.seq = v.record_seq"
        f" WHERE v.source_id = %s AND v.t_event >= %s AND v.t_event < %s AND v.text <> '' AND {_CURRENT}"
        " ORDER BY v.t_event, v.record_seq", (source_id, start, start + screen.BUCKET))]


def transcript(conn: Connection, seq: int) -> dict | None:
    """一条备忘（这一版）转出的文字，取记录时带上。没有这一行（不是带录音的当前版本、删了）：None。
    transcribed_at 为空是还在等；error 有值是没转成。那条记录彻底删了、手机上删了（gone）：不带，不等投影器来清这一行。
    names：听着像词典里名字的地方 [{heard, name, real（name 是别名时）}]，原文不改。"""
    return conn.execute("SELECT v.text, v.segments, v.names, v.error, v.model, v.audio_s, v.took_ms, v.transcribed_at"
                        " FROM voice_transcripts v JOIN records r ON r.seq = v.record_seq"
                        " WHERE v.record_seq = %s AND r.erased_by IS NULL AND NOT r.gone", (seq,)).fetchone()


class VoiceTranscriptsProjector(Projector):
    name = "voice_transcripts"
    version = 1
    tables = ("voice_transcripts",)

    def fingerprint(self, ctx: Ctx) -> str:
        from .. import transcribe
        return transcribe.VERSION

    def wants(self, rec: dict) -> bool:
        return rec["kind"] == MEMO

    def reset(self, cur: Cursor, ctx: Ctx) -> None:
        cur.execute("TRUNCATE voice_transcripts")
        cur.execute("DELETE FROM search_docs WHERE kind = %s", (TRANSCRIPT,))
        cur.execute("DELETE FROM chunks WHERE kind = %s", (TRANSCRIPT,))

    def clear(self, cur: Cursor, rec: dict, seqs: list[int]) -> None:
        cur.execute("DELETE FROM voice_transcripts WHERE record_seq = ANY(%s)", (seqs,))

    def project(self, ctx: Ctx, cur: Cursor, head: dict) -> None:
        sha = audio(head)
        if sha:
            cur.execute("INSERT INTO voice_transcripts (record_seq, source_id, ext_id, t_event, audio_sha256)"
                        " VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                        (head["seq"], head["source_id"], head["ext_id"], head["t_event"], sha))

    def worker(self, pool: ConnectionPool, ctx: Ctx) -> Callable[[], float]:
        return VoiceWorker(pool, ctx, self).step

    def progress(self, conn: Connection) -> dict:
        return conn.execute(
            "SELECT count(*) AS memos, count(v.text) AS transcribed, count(v.error) AS failed,"
            " count(*) FILTER (WHERE v.transcribed_at IS NULL) AS waiting,"
            " round(coalesce(sum((r.payload->>'duration_s')::numeric) FILTER (WHERE v.transcribed_at IS NULL), 0) / 60,"
            " 1)::float8 AS waiting_minutes FROM voice_transcripts v JOIN records r ON r.seq = v.record_seq").fetchone()


class VoiceWorker:
    """后台活。run：转一个文件（默认起子进程，transcribe.run），测试换成假的。
    状态（存在 projections.state，/v1/status 里能看到）：note 现在在干什么，note_at 什么时候写的。"""

    def __init__(self, pool: ConnectionPool, ctx: Ctx, projector: Projector,
                 run: Callable[[Path], dict] | None = None):
        from .. import transcribe
        from .registry import REGISTRY

        self.pool, self.ctx, self.p = pool, ctx, projector
        self.run = run or (lambda path: transcribe.run(ctx.models, path))
        enabled = {p.name for p in REGISTRY if p.enabled(ctx)}
        self.after = [n for n in INDEXERS if n in enabled]
        self.note: str | None = None
        self.dictionary_error: str | None | bool = False     # False：还没写过 state
        self.later: set[int] = set()                         # 没转完、不怪录音的那几条（record_seq）：先转别的，都轮过一遍再从头来

    def _note(self, note: str) -> None:
        if note != self.note:
            self.note = note
            with self.pool.connection() as conn:
                save_state(conn, self.p, {**load_state(conn, self.p.name), "note": note,
                                          "note_at": datetime.now().astimezone().isoformat()})

    def _names(self) -> homophones.Names | None:
        """读词典。读不了（没有这个文件、有认不出的行）：None，照常转、不带名字；原因写进 state.dictionary_error，
        日志里一行（原因里只有文件和第几行，没有词典的内容）。读得了：state.dictionary_error 清掉。"""
        try:
            with self.pool.connection() as conn:
                names, error = homophones.load(conn, self.ctx.dictionary), None
        except (OSError, DictionaryError) as e:
            names, error = None, f"{type(e).__name__}: {e}"
        if error != self.dictionary_error:
            self.dictionary_error = error
            with self.pool.connection() as conn:
                save_state(conn, self.p, {**load_state(conn, self.p.name), "dictionary_error": error})
            if error:
                log.warning("词典读不了，转写照常、不带名字：%s", error)
        return names

    def step(self) -> float:
        names = self._names()
        if names and self._rename(names):
            return 0
        with self.pool.connection() as conn:
            may = authorization.analyzable(conn, None)           # 在这台 Mac 上转，也要获准分析
            job = conn.execute(_WAITING, (list(self.later), may)).fetchone()
            if job is None and self.later:
                self.later.clear()
                job = conn.execute(_WAITING, ([], may)).fetchone()
        if job is None:
            self._note("没有要转的")
            return POLL
        self._note(f"转写 {job['ext_id']}（{job['t_event'].astimezone():%Y-%m-%d %H:%M} 录的，{job['duration_s']} 秒）")
        self.later.add(job["record_seq"])
        self._transcribe(job, names)
        self.later.discard(job["record_seq"])
        return 0

    def _rename(self, names: homophones.Names) -> int:
        """词典改了：名字是按别的词典算的那些行，只重算名字（每步最多 RENAME 条）。名字变了，全文、总结重算那 10 分钟
        （总结的资料变了就删掉重写，日记跟着改；向量不收名字，不动）。
        这一行这时被删了、重转了（文字变了）：不写。返回看了几条。"""
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT record_seq, source_id, t_event, text, names FROM voice_transcripts"
                                " WHERE text IS NOT NULL AND names_dict IS DISTINCT FROM %s LIMIT %s",
                                (names.fingerprint, RENAME)).fetchall()
        if rows:
            self._note(f"词典改了：重算 {len(rows)} 条备忘里的名字")
        for r in rows:
            new = names.pairs(r["text"])
            with self.pool.connection() as conn, conn.transaction():
                if conn.execute("UPDATE voice_transcripts SET names = %s, names_dict = %s WHERE record_seq = %s"
                                " AND text = %s", (Jsonb(new), names.fingerprint, r["record_seq"], r["text"])).rowcount \
                        and new != r["names"]:
                    touch(conn, [n for n in RENAMED if n in self.after], r["source_id"], screen.bucket_of(r["t_event"]))
                    conn.execute("NOTIFY local_helper_records")
        return len(rows)

    def _transcribe(self, job: dict, names: homophones.Names | None) -> bool:
        """转一条，存下来（没转成也存，带着原因），转成了连同听着像词典里名字的地方（词典读不了：不带，留给 _rename 补）。
        返回转成了没有。模型没装、没转完又不怪录音的：直接报错，什么都不存，这一条照样等着。"""
        from .. import transcribe
        with self.pool.connection() as conn:
            if job["source_id"] not in authorization.analyzable(conn, None):
                log.info("转写 %s：不再获准分析，不转", job["ext_id"])
                return False
        row = {"record_seq": job["record_seq"], "audio_sha256": job["audio_sha256"], "model": transcribe.VERSION,
               "segments": None, "text": None, "error": None, "audio_s": None, "names": None, "names_dict": None}
        t0 = time.monotonic()
        try:
            out = self.run(self.ctx.blobs.root / blob_key(job["audio_sha256"]))
        except transcribe.Failed as e:   # 原因在 voice_transcripts.error 里；日志里只写是哪一条
            log.warning("转写 %s 失败", job["ext_id"])
            row["error"] = str(e)[:2000]
        except transcribe.Stopped as e:
            raise RetryLater(str(e)) from e
        else:
            row.update(segments=Jsonb(out["segments"]), text=out["text"], audio_s=out["audio_s"])
            if names:
                row.update(names=Jsonb(names.pairs(out["text"])), names_dict=names.fingerprint)
        row["took_ms"] = round((time.monotonic() - t0) * 1000)
        if not self._store(job, row):
            log.info("转写 %s 时这条换了版本、删了，或者不再获准分析：不存", job["ext_id"])
            return False
        if row["error"] is None:
            log.info("转写 %s：%.0f 秒的录音，%d 段，%.1f 秒", job["ext_id"], out["audio_s"], len(out["segments"]),
                     row["took_ms"] / 1000)
        return row["error"] is None

    def _store(self, job: dict, row: dict) -> bool:
        """一个事务里写进那一行（这一行还在、记录没删、来源还获准分析才写），记下或清掉出错，让全文、向量重算这 10 分钟。返回写了没有。
        先拿收件的锁再看：看完、写以前不会有删除、改授权夹进来（erase.py、authorization.py）。"""
        with self.pool.connection() as conn, conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (LEDGER_LOCK,))
            if job["source_id"] not in authorization.analyzable(conn, None) or conn.execute(_STORE, row).rowcount == 0:
                return False
            if row["error"]:
                conn.execute("INSERT INTO projection_errors (name, record_seq, error) VALUES (%s, %s, %s)"
                             " ON CONFLICT (name, record_seq) DO UPDATE SET error = EXCLUDED.error, at = now()",
                             (self.p.name, job["record_seq"], row["error"]))
            else:
                conn.execute("DELETE FROM projection_errors WHERE name = %s AND record_seq = %s",
                             (self.p.name, job["record_seq"]))
            touch(conn, self.after, job["source_id"], screen.bucket_of(job["t_event"]))
            conn.execute("NOTIFY local_helper_records")
        return True

    def retry(self) -> dict:
        """local-helper retry voice_transcripts：没转成的重转一遍。projection_errors 里别的行（那一行已经删了、转成了）删掉。
        返回 {重转几条 retried、转成几条 done、还是不行几条 failed、删掉几行过时的错 stale、没获准分析所以没转的几条 refused}。"""
        names = self._names()
        with self.pool.connection() as conn:
            with conn.transaction():
                stale = conn.execute(_STALE, (self.p.name,)).rowcount
            failed = conn.execute(_FAILED, (self.p.name,)).fetchall()
            may = authorization.analyzable(conn, None)
        jobs = [j for j in failed if j["source_id"] in may]
        done = sum(self._transcribe(j, names) for j in jobs)
        return {"retried": len(jobs), "done": done, "failed": len(jobs) - done, "stale": stale,
                **({"refused": len(failed) - len(jobs)} if len(failed) > len(jobs) else {})}
