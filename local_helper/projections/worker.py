"""后台活：写看图描述、每小时总结、每天总结，扫名字；让在用的型号一直加载着。
常驻时单开一个线程（projections.watch），不挡别的投影器；挂在投影器 screen_descriptions 上。
只在配了 LOCAL_HELPER_VISION_URL 时才有这个线程。换了型号（models.Choice），下一个请求就用新的。

每次 step() 最多做一件事（一个请求），返回过几秒再来：
  0. 先看 /v1/status。正在加载、换型号：等下一轮再看。
  1. 在用的型号一直加载着（_keep）：一开始和以后每隔 50 分钟发一个极小的请求（ping），它就不会因为空闲被卸载：秘书要随时能答（冷加载约 112 秒）。
     没加载、别的程序换成了别的型号：发一个，服务就换上它；发过了还说不是它，隔 30 秒再发，中间照样做活。
  2. 他在等回答（waited）：对话里有一轮还没有结果、./do 正在办事。一件都不开始，一轮的两次请求中间也不插进去，GIVE 秒后再看。
     只认总账里看得到的这两样：在终端里问的看不到（`./ask` 不记总账，`local-helper ask` 在本机答的，答完才记），后台活照做，它们排在正在做的那一件后面。
  3. 挑活：能描述的段先做（describe.todo）；都做完了，做到期的小时总结，再做到期的天总结（summary.due）；再没有，扫名字
     （name_scan.todo，一次一段；没有东西会发出这台 Mac 时不扫，Ctx.sends_out）。没活：30 秒后再看（MP4 到了、整点过了，活就来了）。
  4. 发请求，后台别的请求在跑也照发：一次只跑一个，排队、加载都归服务管，一直等到答完。
     扫名字例外：/v1/status 说有请求在跑、在排队就不发，5 秒后再看，不挤掉问答和判断名字。
  一件没问成（vision.asking），错只算在这一件上，记下错、往下走，别的接着做：
     · 回答不能用（断在半截）：当场再问，一共最多问 3 次；3 次都不行才记。
     · 模型不收这一个请求（太长、格式不对，vision.Rejected）、连不上、服务报错（5xx）：先发那个极小的请求（ping）。
       它也不成，是模型断了，或者换了参数什么都不收：不算在哪一件上，照框架的做法，记进 state.error，隔 5 秒、10 秒……最多 5 分钟再试。
       它成了，模型好着：不收这一个请求的，再问也一样，马上记；别的算这一件没问成一次，当场再问，一共 3 次。
     · 再问以前换了型号：照新的那个的上下文重新放，不把给原来那个写的发给它。
     · 截图坏了（video.Unreadable：单独解一遍，说文件不对；或者里面没有这一帧；或者文件库里就少这一个文件）：再取也一样，马上记。
  只做获准给这个模型的来源（authorization.py，看模型真正在哪台机器上）：挑活的时候看，每个请求以前（连数 token 的也是）、存以前各再看一遍。
  一小时、一天的总结要它用到的每一个来源都获准；名字扫的一行，在一个获准的来源里见过就行。不获准的不发、不存，不算出错。
  准备材料时出的别的错（没有 ffmpeg、它被杀掉、出了错而文件是好的、过了时限、文件读不到、数据库断了）不算在这一段上，照框架的做法往上抛；这一段照样等着，
  先做别的，别的都做完了再做它（later）：不知道是这台 Mac 的毛病，还是这一段总是这样，两样都不挡着别的。
  记下错的，`local-helper retry 名字` 重做一遍（retry）。
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Callable

from psycopg import Connection
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from .. import authorization, runtime, video
from ..models import Status
from ..inference import BadAnswer, ContextLimit, Profile, asking
from ..ingest import LEDGER_LOCK
from . import Ctx, Projector, describe, errand, error_text, load_state, save_state, name_scan, screen, summary, touch

log = logging.getLogger("local_helper.worker")

POLL = 30.0   # 没活可干时，隔多久再看一次；在用的型号没加载着，隔多久再发一个极小的请求
GIVE = 2.0    # 他在等回答：隔多久再看
WAITING = timedelta(minutes=10)      # 一轮这么久还没有结果：不再让着它
DOING = timedelta(minutes=2)         # ./do 这么久没往总账里记一步：多半停下来问他了，不再让着它
BUSY = 5.0    # 只剩扫名字、模型正忙着：隔多久再看
KEEP_ALIVE = timedelta(minutes=50)   # 隔多久发一个保持加载的极小请求（Basalt 空闲多久卸载还不知道）
TRIES = 3     # 一件没问成，一共最多问几次


def _local(t: datetime) -> datetime:
    return t.astimezone()


class Worker:
    """状态（存在 projections.state，/v1/status 里能看到）：note 现在在干什么、等什么，note_at 什么时候写的。"""

    def __init__(self, pool: ConnectionPool, ctx: Ctx, projector: Projector,
                 clock: Callable[[], datetime] | None = None, *, assistant: runtime.Assistant | None = None):
        from .registry import REGISTRY

        assert ctx.vision is not None
        self.pool, self.ctx, self.p, self.vision = pool, ctx, projector, ctx.vision
        self._assistant = assistant
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        enabled = {p.name for p in REGISTRY if p.enabled(ctx)}
        self.after_describe = [n for n in describe.INDEXERS if n in enabled]
        self.after_summary = [n for n in summary.INDEXERS if n in enabled]
        self.scan = name_scan.NameScanProjector.name in enabled and ctx.sends_out
        self.note: str | None = None
        self.pinged: datetime | None = None   # 上一次发保持加载的请求
        self.later: set[tuple[str, str]] = set()   # 准备材料时出了错、不怪它的那几段（来源，ext_id）：先做别的

    @property
    def assistant(self) -> runtime.Assistant:
        # 默认实现每次按宿主当前模型取配置，切换模型无需重启后台。
        return self._assistant or runtime.local(self.vision)

    @staticmethod
    def _read(assistant, task, context, schema):
        started = time.monotonic()
        answer, usage = assistant.read(task, context, schema)
        if answer.keys() != schema["properties"].keys():
            raise BadAnswer("invalid_output_fields")
        return answer, usage, time.monotonic() - started

    def _require(self, sources: list[str]) -> None:
        """这几个来源此刻都获准给这个模型；不是：抛 NotAuthorized。"""
        with self.pool.connection() as conn:
            authorization.require(conn, sources, self.vision.url)

    def _storing(self, conn: Connection, sources: list[str]) -> bool:
        """在存的那个事务里：拿着收件的锁再看一遍（改授权也拿它），等回答的时候不再获准的不存。"""
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LEDGER_LOCK,))
        return set(sources) <= set(authorization.analyzable(conn, self.vision.url))

    def _note(self, note: str) -> None:
        if note != self.note:
            self.note = note
            with self.pool.connection() as conn:
                save_state(conn, self.p, {**load_state(conn, self.p.name), "note": note,
                                          "note_at": self.clock().isoformat()})

    def _keep(self, st: Status, now: datetime) -> bool:
        """在用的型号一直加载着：到时候发一个极小的请求。返回发了没有。"""
        due = self.pinged is None or now - self.pinged >= (KEEP_ALIVE if self.vision.ready(st) else timedelta(seconds=POLL))
        if due:
            self._note("保持加载：发一个极小的请求")
            t0 = time.monotonic()
            self.vision.ping()
            log.info("保持加载 %s：极小的请求用了 %.1f 秒", self.vision.model, time.monotonic() - t0)
            self.pinged = now
        return due

    @staticmethod
    def waited(conn: Connection) -> bool:
        """他正在等：对话里有一轮还没有结果，或者 ./do 正在办事（一步一步都先记总账，最后一条不是办完）。照数据库的钟。"""
        return bool(conn.execute(
            "SELECT 1 FROM chat_turns t JOIN records r ON r.seq = t.record_seq WHERE (t.status IS NULL OR t.status = 'sent') AND r.t_received > now() - %s"
            " UNION ALL SELECT 1 FROM (SELECT kind, t_received FROM records WHERE source_id = %s AND t_event > now() - interval '1 day'"
            " ORDER BY t_received DESC, seq DESC LIMIT 1) e WHERE e.kind <> %s AND e.t_received > now() - %s LIMIT 1",
            (WAITING, errand.SOURCE, errand.RUN, DOING)).fetchone())

    def step(self) -> float:
        with self.pool.connection() as conn:
            rules = authorization.load(conn)
        if not rules.used(rules.destination(self.vision.url)):
            self._note("没有一个来源获准给这个模型：不联系它")
            return POLL
        now, st = self.clock(), self.vision.status()
        if st.moving:
            self._note("等模型：正在加载")
            return POLL
        if self._keep(st, now):
            return 0
        with self.pool.connection() as conn:
            waited = self.waited(conn)
        if waited:
            self._note("他在等回答：先不做")
            return GIVE
        try:
            return self._next(now, st)
        except authorization.NotAuthorized as e:          # 做到一半不再获准：没发的不发，也没存；下一轮照新的挑
            log.info("后台活停下一件：%s", e)
            return 0

    def _next(self, now: datetime, st: Status) -> float:
        with self.pool.connection() as conn:
            may = authorization.analyzable(conn, self.vision.url)
            ready = describe.todo(conn, now)
            waiting = [s for s in ready if s["source_id"] in may]
            segs = [s for s in waiting if (s["source_id"], s["ext_id"]) not in self.later]
            periods = [] if segs or not may else [p for due in summary.due(conn, now)
                                                  if (p := next((x for x in due if set(summary.sources(conn, x)) <= set(may)), None))]
            lines = name_scan.todo(conn, may) if self.scan and not (segs or periods) else []
        if waiting and not (segs or periods or lines):
            self.later.clear()
            segs = waiting
        if segs:
            self._note(f"描述 {_local(segs[0]['t_start']):%H:%M:%S} {segs[0]['app']}")
            self._describe(segs[0])
        elif periods:
            self._note(f"总结 {periods[0].label}")
            self._summarize(periods[0])
        elif not lines:
            held = sorted({s["source_id"] for s in ready} - set(may))
            self._note(f"没有要做的；没获准给这个模型的来源不做：{'、'.join(held)}" if held else "没有要做的")
            return POLL
        elif st.busy:                       # 扫名字只在模型空着时做：别人的请求（问答、判断名字）先跑
            self._note("扫名字：等模型空下来")
            return BUSY
        else:
            self._note(f"扫名字：{len(lines)} 行")
            self._scan(lines)
        return 0

    # ───────────── 描述一段 ─────────────

    def _describe(self, seg: dict) -> bool:
        """描述一段，存下来（没做成也存，带着原因）。返回做成了没有。"""
        row = {**seg, "model": self.vision.model, "prompt": describe.PROMPT_VERSION, "width": describe.WIDTH,
               "image_seqs": [], "what": None, "details": None, "entities": None, "category": None, "error": None,
               "usage": None, "took_ms": 0, "inputs": None}
        key = (seg["source_id"], seg["ext_id"])

        def prepare():
            self._require([seg["source_id"]])             # 量长短也要把字送给它
            assistant = self.assistant
            budget = assistant.policy.budget("describe", describe.SCHEMA) if isinstance(assistant.policy, Profile) else None
            with self.pool.connection() as conn:
                return assistant, describe.build(conn, self.ctx, seg, budget)

        self.later.add(key)
        try:
            assistant, job = prepare()
        except video.Unreadable as e:     # 截图坏了：记下来跳过。别的错（没有 ffmpeg、数据库断了）不怪这一段，往上抛
            log.warning("描述 %s：截图坏了", seg["ext_id"])
            self.later.discard(key)
            self._store_description(seg, {**row, "error": error_text(f"取不出图：{e}")})
            return False
        except authorization.NotAuthorized:
            self.later.discard(key)
            raise
        self.later.discard(key)
        row.update(image_seqs=job.image_seqs, inputs=Jsonb(job.inputs))

        def once() -> tuple[dict, dict, float]:
            nonlocal assistant, job
            if (now := self.vision.model) != row["model"]:               # 断了再问的时候换了型号：照它的上下文重新放
                assistant, job = prepare()
                row.update(model=now, image_seqs=job.image_seqs, inputs=Jsonb(job.inputs))
            self._require([seg["source_id"]])
            return self._read(assistant, "describe", {"text": job.content[-1]["text"], "media": tuple(job.content[:-1])}, describe.SCHEMA)

        try:
            ans, usage, took = asking(self.vision, once, TRIES)
        except (BadAnswer, ContextLimit) as e:     # 原因在 screen_descriptions.error 里，不带模型答的字（vision.ModelError）
            log.warning("描述 %s 失败：%s", seg["ext_id"], type(e).__name__)
            row["error"] = error_text(str(e))
        else:
            row.update(ans, model=usage.get("model") or row["model"], usage=Jsonb(usage), took_ms=round(took * 1000))
            log.info("描述 %s %s–%s（%d 帧，%d 张图，%d 字）：%.1f 秒", seg["ext_id"],
                     f"{_local(seg['t_start']):%H:%M:%S}", f"{_local(seg['t_end']):%H:%M:%S}",
                     len(seg["frame_seqs"]), len(job.image_seqs), job.text_chars, took)
        return self._store_description(seg, row) and row["error"] is None

    def _store_description(self, seg: dict, row: dict) -> bool:
        """存下来，返回存了没有（这段在描述的时候变了、不再获准了：不存）。"""
        with self.pool.connection() as conn, conn.transaction():
            if not self._storing(conn, [seg["source_id"]]) or not describe.store(conn, row):
                return False
            touch(conn, self.after_describe, seg["source_id"], screen.bucket_of(seg["t_start"]))
            conn.execute("NOTIFY local_helper_records")
        return True

    # ───────────── 总结一小时、一天 ─────────────

    def _summarize(self, period: summary.Hour | summary.Day) -> bool:
        """总结一小时或一天，存下来（没做成也存，带着原因），日记跟着重写。返回做成了没有。"""
        with self.pool.connection() as conn:
            sources = summary.sources(conn, period)
            text, row = summary.request(conn, period, self.vision.model)
        schema = summary.SCHEMA[period.level]

        def prepare():
            self._require(sources)
            assistant = self.assistant
            budget = assistant.policy.budget("summarize", schema) if isinstance(assistant.policy, Profile) else None
            return assistant, summary.fitted(period, text, row["apps"], self.vision, budget)

        assistant, (prompt, most) = prepare()

        def once() -> tuple[dict, dict, float]:
            nonlocal assistant, prompt, most
            if (now := self.vision.model) != row["model"]:               # 断了再问的时候换了型号：照它的上下文重新放
                row["model"] = now
                assistant, (prompt, most) = prepare()
            self._require(sources)
            return self._read(assistant, "summarize", {"text": prompt}, schema)

        try:
            ans, usage, took = asking(self.vision, once, TRIES)
        except (BadAnswer, ContextLimit) as e:
            log.warning("总结 %s 失败：%s", period.label, type(e).__name__)
            row["error"] = error_text(str(e))
        else:
            row.update(ans, model=usage.get("model") or row["model"], usage=usage, took_ms=round(took * 1000))
            if most is not None:
                row["inputs"]["left_out"] = period.left_out(most)
            log.info("总结 %s（提示 %s token）：%.1f 秒", period.label, usage.get("prompt_tokens"), took)
        with self.pool.connection() as conn:
            with conn.transaction():
                if not self._storing(conn, sources) or not summary.store(conn, row):
                    log.info("总结 %s 时资料或授权变了，不存，下一轮再看", period.label)
                    return False
                touch(conn, self.after_summary, row["source_id"], screen.bucket_of(row["t_start"]))
                conn.execute("NOTIFY local_helper_records")
            summary.write_diaries(conn, self.ctx.diary)
        return row["error"] is None

    # ───────────── 扫一段字里的名字 ─────────────

    def _scan(self, lines: list[dict]) -> None:
        """一次请求：这几行里的名字（name_scan.py），记下来；没问成（vision.asking），记下原因。日志里不写字和名字。"""
        from ..gateway import SCAN_SCHEMA

        def once() -> tuple[list[list[dict]], dict, float]:
            with self.pool.connection() as conn:
                name_scan.require(conn, lines, self.vision.url)
            ans, usage, took = self._read(self.assistant, "scan_names", name_scan.context(lines), SCAN_SCHEMA)
            return name_scan.found(lines, ans), usage, took

        try:
            names, usage, took = asking(self.vision, once, TRIES)
        except (BadAnswer, ContextLimit) as e:     # 只记类型：原话里有这一批每一行的字，记在哪一行上，别的行删了都还留着
            log.warning("扫名字 %d 行失败：%s", len(lines), type(e).__name__)
            with self.pool.connection() as conn:
                name_scan.store(conn, lines, None, self.vision.model, type(e).__name__)
            return
        with self.pool.connection() as conn:
            name_scan.store(conn, lines, names, usage.get("model") or self.vision.model)
        log.info("扫名字 %d 行（%d 字，提示 %s token）：%.1f 秒", len(lines), sum(len(x["line"]) for x in lines),
                 usage.get("prompt_tokens"), took)

    # ───────────── 重做记下错的（local-helper retry） ─────────────

    def retry(self, name: str) -> dict:
        """把没做成的重做一遍，每条照样最多问 3 次。返回 {重做几条、做成几条、还是不行几条、没获准给模型所以没做的几条}，看图描述另有删掉几行过时的错。
          · screen_descriptions：projection_errors 里它的每一行（见 describe.to_retry）。做成了删掉这行错，没成留着。
          · screen_summaries：表里没写成的总结（error 列），先小时、后天。
        做成以后的事和平时一样：检索、向量把那 10 分钟重算；一段的描述做成了，投影器 screen_summaries 发现那一小时、
        那一天的资料变了，删掉这两条总结，后台活重做（一小时的总结重做成了，那一天的也一样）。"""
        out, refused = {"retried": 0, "done": 0}, 0
        if name == self.p.name:
            with self.pool.connection() as conn:
                segs, out["stale"] = describe.to_retry(conn, name)
                may = authorization.analyzable(conn, self.vision.url)
            segs, all_ = [s for s in segs if s["source_id"] in may], len(segs)
            refused = all_ - len(segs)
            out["retried"] = len(segs)
            out["done"] = sum(self._describe(s) for s in segs)
        else:
            for level in ("hour", "day"):    # 天的资料里有小时的总结：小时重做完再取要重做的天
                with self.pool.connection() as conn:
                    failed = summary.to_retry(conn, level)
                    may = set(authorization.analyzable(conn, self.vision.url))
                    periods = [p for p in failed if set(summary.sources(conn, p)) <= may]
                refused += len(failed) - len(periods)
                out["retried"] += len(periods)
                out["done"] += sum(self._summarize(period) for period in periods)
        return {**out, "failed": out["retried"] - out["done"], **({"refused": refused} if refused else {})}
