"""浏览记录采集器：把指定的一份 Chromium History 库里的每一次访问原样送进 local-helper。

  python -m collectors.browser_history      搬一遍就结束；搬不动的返回 1，下一次从原来的书签再来

环境变量（前三样没有默认值，不找、不猜，照写的用。文件名前后的空白也是名字；来源、库的名字前后有空白的，不读就结束）：
  BROWSER_SOURCE       来源编号，例如 mac:chrome:default，定下来就不改。一份配置一个
  BROWSER_HISTORY      那一份配置的 History 文件本身，不是它的链接。文件夹可以是链接
  BROWSER_GENERATION   这是哪一个库，自己起的名字，例如 1。库重建过、编号从头数了才换一个（docs/browser-history.md）
  LOCAL_HELPER_URL、LOCAL_HELPER_TOKEN   服务器地址和一个有 write 权限的令牌

声明（docs/collector-contract.md 第 2 节）
  读什么   这一个文件的 visits、urls、visit_source 三张表。不读 Preferences、Local State、Cookies、密码，也不看别的配置
  权限     读这个文件，和它旁边的 -wal、-journal
  补多早   库里还有的都收。第一次以前就清掉的够不着，不算丢
  身份     visits.id，前面带着库和流（streams.py）。库的名字是本人写的：核对过的表结构里没有建库时间、UUID。
           编号还是不是原来那几行，看书签里最后几行的时间；对不上、看不出就停住
  改动     不跟。收下以后才写进去的停留时长、来源看不到；urls.title 是这个网址现在的标题，不是那一次的
  删除     浏览器清掉、本人在浏览器里删掉的，都不送 gone。空着的编号按个数记进 lost，也记进 unproven：证明不了丢过，有的可能从没用过
  时间     visit_time：1601 年起的微秒，UTC，原样留着。那时的时区不知道，不填
  代价     每次抄一份库（sqlite_snapshot.py），按编号读书签以后的
  同时跑   抄的时候别的一轮动过这条流的书签：抄到的可能比书签旧，什么都不送、不记，下一轮重新抄。别的流动了不要紧
  上游     Chromium 的 History，按 #38、#39 的合成样本核对过（docs/browser-fidelity.md），没有读过真的

书签里 visits 这一项：streams.py 的几个键，加上 id（读到第几个）、rows（到 id 为止收下了的最后几行，{编号: 时间}）、stuck、down、lost。
lost 里有 unknown: true 的，n 不是确数，以后再丢几个也不是。unproven 是 n 里有几个证明不了丢过；没写的是以前没说，不是 0。
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import sqlite3
import sys
from datetime import date
from pathlib import Path

from collectors.delivery import lose
from collectors.drain import Mark, NotNow, drain, said
from collectors.sqlite_snapshot import snapshot
from collectors.streams import Found, Pending, Stream, before_reading, open_stream
from local_helper.client import Client, storable

log = logging.getLogger("collectors.browser_history")
KIND, STREAM = "browser.visit", "visits"
PAGE = 100                          # 一批最多几次访问：每条 payload 最多 512 KB，一批最多 64 MB
ROWS = 100                          # 书签里留收下了的最后几行的时间。本人删掉其中几行，剩下的还认得出是同一个库
ROUGH = "总数不是确数"              # status 只显示 lost 的 why，不显示 unknown（#30），所以在 why 里也说
EPOCH_MS = 11_644_473_600_000       # 1601 年到 1970 年
ORIGINS = {0: "synced", 1: "local", 2: "extension", 3: "imported", 4: "imported", 5: "imported", 6: "imported"}
NEEDED = {"visits": ("id", "url", "visit_time", "from_visit", "transition"), "urls": ("id", "url", "title")}
TYPES = {"url_id": int, "visit_time": int, "transition": int, "from_visit": int | None, "opener_visit": int | None,
         "visit_duration": int | None, "visit_source": int | None, "url": str | None, "title": str | None}


class Drift(NotNow):
    """这个库不是核对过的样子：缺这里要读的表或者列，或者编号没法用。"""


class Library:
    """抄出来的这一份库。gaps：核对过的表结构里有、这个库没有的，读出来都是空的，不当成 0 或者本机。"""

    def __init__(self, db: sqlite3.Connection):
        self.db = db
        have = {t: self._columns(t) for t in (*NEEDED, "visit_source")}
        if missing := [f"{t}.{c}" for t, columns in NEEDED.items() for c in columns if c not in have[t]]:
            raise Drift(f"库里没有 {'、'.join(missing)}（id 只认单独的 INTEGER PRIMARY KEY）")
        if db.execute("SELECT 1 FROM visits WHERE id < 1").fetchone():      # 位置从 0 数起，读不到它们
            raise Drift("visits 里有小于 1 的编号")
        origin = {"id", "source"} <= have["visit_source"]
        self.gaps = [c for c in ("opener_visit", "visit_duration") if c not in have["visits"]] + ([] if origin else ["visit_source"])
        optional = [f"NULL AS {c}" if c in self.gaps else f"v.{c}" for c in ("opener_visit", "visit_duration")]
        self._select = (
            f"SELECT v.id, v.url AS url_id, u.id AS url_row, u.url, u.title, v.visit_time, v.from_visit, v.transition, {', '.join(optional)},"
            f" {'s.id AS origin_id, s.source AS visit_source' if origin else 'NULL AS origin_id, NULL AS visit_source'}"
            f" FROM visits v LEFT JOIN urls u ON u.id = v.url {'LEFT JOIN visit_source s ON s.id = v.id' if origin else ''}")

    def _columns(self, table: str) -> set[str]:
        """id 只认单独的 INTEGER PRIMARY KEY，也就是 rowid：那样才一定是整数、不空、不重复，一次访问只对得上一行。
        别的主键（几列合成的、DESC、WITHOUT ROWID、别的类型）保证不了，SQLite 都另建一份 pk 索引，看它就认得出。"""
        other = any(i["origin"] == "pk" for i in self.db.execute(f"PRAGMA index_list({table})"))
        return {c["name"] for c in self.db.execute(f"PRAGMA table_info({table})") if c["name"] != "id" or (c["pk"] and not other)}

    def visits(self, where: str, *values: int) -> dict[int, dict]:
        return {r["id"]: dict(r) for r in self.db.execute(f"{self._select} WHERE {where} ORDER BY v.id LIMIT {PAGE}", values)}

    def ids(self, after: int) -> set[int]:
        return {r["id"] for r in self.db.execute("SELECT id FROM visits WHERE id > ?", (after,))}

    def proof(self, mark: Mark) -> dict[str, int | None]:
        """下一次拿来认库的 {编号: 时间}：到 ahead 为止收下了的最后几行。没收下的，时间以后还会改好，什么都证明不了：夹在中间的写 None，只说那时有这一行。"""
        taken = dict(self.db.execute("SELECT id, visit_time FROM visits WHERE id <= ? AND id NOT IN (SELECT value FROM json_each(?)) ORDER BY id DESC LIMIT ?",
                                     (mark.ahead, json.dumps([*mark.stuck]), ROWS)))
        return {str(i): taken.get(i) for i in sorted({*taken, *(i for i in mark.stuck if i > min(taken, default=0))})}

    def ids_hold(self, position: dict) -> bool | None:
        """收下的那几行里有一行时间变了，或者中间多出一行没见过的：编号重新用过。收下的还剩一行对得上：它以前的编号没变，它以后的也没有没读过的。
        收下的一行都不剩：看不出来，不猜。"""
        if "id" not in position:
            return True
        was = position["rows"]
        now = {str(i): t for i, t in self.db.execute("SELECT id, visit_time FROM visits WHERE id BETWEEN ? AND ?",
                                                     (min(map(int, was), default=position["id"] + 1), position["id"]))}
        if any(i not in was or was[i] not in (None, t) for i, t in now.items()):
            return False
        return any(was[i] is not None for i in now) or None


def record(row: dict, gaps: list[str], *, source: str, ext_id: str, profile: str, generation: str) -> dict:
    """库里的一行 → 一条记录。类型不对的不替它转，总账原样存不下的文字不替它清理：抛 NotNow，只说是哪几样，不抄内容。空的文字是正常内容。
    访问和访问的关系只照抄 from_visit、opener_visit、transition：这里不推是谁、为什么打开的。"""
    if bad := [k for k, t in TYPES.items() if not isinstance(row[k], t)]:
        raise NotNow(f"{'、'.join(bad)} 的类型不对")
    if bad := [k for k in ("url", "title") if storable(row[k]) != row[k]]:
        raise NotNow(f"{'、'.join(bad)} 里有总账原样存不下的文字（NUL，或者不是 UTF-8）")
    if row["url"] is None and row["url_row"] is not None:
        raise NotNow("urls 里有这一行，url 却是空的")
    at = row["visit_time"]
    if at <= 0:
        raise NotNow("visit_time 没有写时间")
    if "visit_source" in gaps:
        origin = "unknown"
    else:                           # 本机打开的，Chromium 不在 visit_source 里写一行
        origin = "local" if row["origin_id"] is None else ORIGINS.get(row["visit_source"], "unknown")
    ms = at // 1000 - EPOCH_MS
    return {"source": source, "kind": KIND, "ext_id": ext_id, "t_event_ms": ms, "t_captured_ms": ms, "payload": {
        "profile_id": profile, "db_generation": generation, "visit_id": row["id"], "url_id": row["url_id"],
        "url": row["url"], "title": row["title"], "title_scope": "url_current_mutable",
        "visit_time_chrome_us": at, "sub_ms_us": at % 1000, "visit_duration_us": row["visit_duration"],
        "from_visit": row["from_visit"], "opener_visit": row["opener_visit"], "transition": row["transition"],
        "visit_source": row["visit_source"], "visit_source_label": origin, "device": None, "account": None, "schema_gaps": gaps}}


def sync(client: Client, path: str | Path, *, source: str, generation: str) -> int:
    """搬一遍，返回新增几条。搬不动的抛 NotNow（认不准的是 Pending）：没有着落的，书签不越过去。"""
    before = before_reading(client, source, STREAM)             # 本人不让收、不让存的（403），接不下去的，在这里抛：本机的文件还一个都没碰
    path = Path(path)
    path = path.parent.resolve() / path.name                    # 文件名照写的交出去：哪种文件能读，由 sqlite_snapshot.py 一处说了算
    profile, today = path.parent.name, str(date.today())        # 配置的文件夹名：改了显示的名字也不变
    try:
        with snapshot(path) as db:
            library = Library(db)
            stream = open_stream(client, source, STREAM, Found(profile, generation, library.ids_hold), today, before=before)
            earlier = (json.loads(before).get(STREAM) or {}).get("lost", {"unproven": 0})      # 书签里原来的：换了库，stream.state 里的不带 unproven、unknown
            return _move(client, library, stream, profile, generation, today, earlier)
    except (OSError, sqlite3.Error, Drift) as e:
        # 读不了不是空的，也不算换了库：BROWSER_GENERATION 只是本人写的，读成了一批才算。由它在原来那一项里记下停住了，别的不动。
        # 不是自己的、还没有的、抄的时候变过的，不记
        with contextlib.suppress(Pending):
            open_stream(client, source, STREAM, Found(profile, generation, lambda _: None), today, before=before,
                        unreadable=f"读不了 History（{type(e).__name__}），具体原因在这一次的日志里")
        raise NotNow(f"读不了 History，没读到的都没送，书签没有越过它们：{said(e)}") from e


def _move(client: Client, library: Library, stream: Stream, profile: str, generation: str, today: str, earlier: dict) -> int:
    state, saved, broken = stream.state, False, None
    start, was = state.get("id"), state.get("lost", {})
    doubt = {k: earlier[k] for k in ("unproven", "unknown") if k in earlier}      # 以前没说几个证明不了的，不替它写 0
    if was and start is None:                                   # 有 lost、没有位置：刚换了库（streams.py），旧库里上次以后才有的数不出来
        doubt["unknown"] = True
    mark = Mark.load(start or 0, state, was)
    # 这个库里走到过的最远：书签，和以前离开它的地方。到这里为止每一个都有过着落，后来空了的不是丢了。都没有：第一次
    settled = max((p["id"] for p in (state, *stream.unreached) if "id" in p), default=None)
    # 那以后有行的编号。上一轮试过、没搬成的也算：它们没有了由 drain 记，不数两遍
    known = library.ids(settled or 0) | set(mark.down.get("ids", ()))

    def lost(mark: Mark) -> dict:
        """drain 记下的，加上书签走过去的空编号，第一次就没有的不算。空编号证明不了丢过：记进 unproven，总数也就一直不是确数。
        drain 再记的时候不带 unproven、unknown，在这里补上。每次都从这一轮开始的地方数起，送几次都是同一个数。"""
        counted = {"lost": {**mark.lost, **doubt}} if mark.lost else {}
        empty = 0 if settled is None else max(0, mark.ahead - settled - sum(settled < i <= mark.ahead for i in known))
        if empty:
            counted = lose(counted, empty, next(i for i in range(mark.ahead, settled, -1) if i not in known),
                           "编号空着：没读到就删了，或者从没用过，按编号数是上限", today, unproven=empty)
        now = counted.get("lost", {})
        if not (empty or doubt.get("unknown")):
            return now
        return {**now, "unknown": True, "why": now["why"] if ROUGH in now["why"] else f"{now['why']}；{ROUGH}"}

    def upload(records: list[dict], _: dict, mark: Mark) -> int:
        nonlocal saved
        to = {"id": mark.ahead, "rows": library.proof(mark)} if mark.ahead else {}
        to |= {k: v for k, v in {**mark.more(), "lost": lost(mark)}.items() if v and k != "ahead"}
        new = stream.save(records, to)["new"]
        saved = True
        return new

    def after(n: int) -> dict[int, dict]:
        """空的只有一个意思：后面没有了。读不了的抛出去，不是空的。
        库换回来、从头再收的：一页正好停在以前离开的地方（streams.py 的 unreached）。先读后面还有的，再截：离开时的那一行删掉了就越过去，
        那个位置 streams.py 留着，以后每次照旧核对。"""
        nonlocal broken
        try:
            rows = library.visits("v.id > ?", n)
        except sqlite3.Error as e:
            broken = e
            raise
        end = min((p["id"] for p in stream.unreached if rows and p["id"] >= min(rows)), default=math.inf)
        return {i: row for i, row in rows.items() if i <= end}

    def take(rows: dict[int, dict]) -> dict:
        out: dict = {}
        for i, row in rows.items():
            try:
                out[i] = [record(row, library.gaps, source=stream.source, ext_id=stream.ext_id(i), profile=profile, generation=generation)], {}
            except NotNow as e:
                out[i] = e
        return out

    def ledger() -> None:
        client.exchange([stream.source])

    def alive() -> None:
        """库是抄出来的，不会断。可是新的库（回来的也是）一批都没存就有一页读不了，它还不算数（docs/collector-contract.md 第 3 节）：
        存下“停住了”就把原来的库换掉了，所以抛给 sync，记在原来那一项里。存过一批的，由 drain 记停在哪儿。"""
        if broken and start is None and not saved:
            raise broken
        ledger()

    new = drain(mark, what=STREAM, after=after, again=lambda i: library.visits("v.id = ?", i), take=take, upload=upload, alive=alive, ledger=ledger)
    if not saved:                               # 看过了、没有新的，也说一声：不说就和没在跑一样
        upload([], {}, mark)
    return new


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    names = ("BROWSER_SOURCE", "BROWSER_HISTORY", "BROWSER_GENERATION")
    source, path, generation = (os.environ.get(n, "") for n in names)
    if not path.strip() or any(not x or x != x.strip() for x in (source, generation)):      # 不替它去掉：去掉了就是另一个文件、另一个库
        raise SystemExit(f"{'、'.join(names)} 三样都要写明，来源和库的名字前后不能有空白。什么都没读（python -m collectors.browser_history 的说明在文件开头）")
    client = Client(os.environ["LOCAL_HELPER_URL"], os.environ["LOCAL_HELPER_TOKEN"])
    try:
        log.info("新增 %d 次访问", sync(client, path, source=source, generation=generation))
    except NotNow as e:
        log.error("这一次没搬完：%s", e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
