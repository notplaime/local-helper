"""#49: collectors/browser_history.py on synthetic Chromium History files. No browser, no profile discovery, no database. All data is invented.

Real: the collector, streams.py, drain.py, the client, the batch parser and the bookmark rules (`Ledger` of tests/test_stream_identity.py).
What the file holds is read a second time by read_raw_chrome_visits of #38, which shares no code with the collector.
The last test needs the real service and a test database (`env` in conftest.py). With --noconftest it is skipped, which is not a pass.

  env -i HOME=… TMPDIR=… PATH=/usr/bin:/bin PYTHONPATH=. python -m pytest --noconftest tests/test_browser_history.py"""

from __future__ import annotations

import contextlib
import json
import shutil
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
from test_stream_identity import Ledger, clear, collect, library, sql, start

from collectors import browser_history
from collectors.browser_history import KIND, ROUGH, ROWS, STREAM, sync
from collectors.drain import NotNow, said
from collectors.streams import Pending
from evaluation.chronicle.browser_fidelity import BASE_MS, build_legacy_pre2022_fixture, build_primary_chrome_fixture
from evaluation.chronicle.harness import build_baseline_smoke_fixture, read_raw_chrome_visits, unix_ms_to_chrome_us
from local_helper import ingest, query
from local_helper.authorization import ACCESS, COLLECT, DENY, HERE, RETAIN
from local_helper.client import Client, UploadError, bookmark_version

SOURCE = "mac:chrome:default"
RAW = ("visit_id", "url_id", "url", "title", "visit_time_chrome_us", "sub_ms_us", "visit_duration_us", "from_visit", "opener_visit", "transition", "visit_source")


class Browser:
    """One synthetic profile, the ledger it is delivered to and what is in it."""

    def __init__(self, path: Path, ledger: Ledger, source: str = SOURCE) -> None:
        self.path, self.ledger, self.source, self.generation = Path(path), ledger, source, "1"
        self.client = ledger.client()

    def run(self) -> int:
        return sync(self.client, self.path, source=self.source, generation=self.generation)

    def start(self) -> int:
        """The first run asks whether this is a new source, the owner confirms, the second one delivers."""
        with pytest.raises(Pending) as e:
            self.run()
        assert e.value.ask[:3] == (self.source, STREAM, "new-source") and self.rows == {}
        self.ledger.confirm(*e.value.ask)
        return self.run()

    def waits(self, why: str, kind: type = NotNow) -> NotNow:
        """The run ends with this reason: no row of any generation is added or changed, the position with its library, `stuck` and `lost` stays,
        and the bookmark says that the stream stands still."""
        def held() -> tuple:
            return {k: v for k, v in self.mark.items() if k != "down"}, {x: [p for _, p in versions] for x, versions in self.rows.items()}
        before = json.dumps(held())
        with pytest.raises(kind, match=why) as e:
            self.run()
        assert json.dumps(held()) == before
        assert self.mark["down"]["why"] and any("停住了" in line for line in query.bookmark(self.ledger.cursors[self.source])[0])
        return e.value

    @property
    def mark(self) -> dict:
        return self.ledger.cursors[self.source][STREAM]

    @property
    def rows(self) -> dict[str, list]:
        return {x: versions for (s, k, x), versions in self.ledger.rows.items() if (s, k) == (self.source, KIND) and versions}

    @property
    def payloads(self) -> dict[int, dict]:
        """By visit id, of the current generation. Every one has exactly one version."""
        got = [v for versions in self.rows.values() for _, v in versions if v["db_generation"] == self.generation]
        assert len({v["visit_id"] for v in got}) == len(got)
        return {v["visit_id"]: v for v in got}

    def visit(self, *ids: int, minutes: int = 0) -> None:
        sql(self.path, *(f"INSERT INTO visits (id, url, visit_time, transition) VALUES ({i}, 1, {unix_ms_to_chrome_us(BASE_MS + (i + minutes) * 60_000)}, 805306368)"
                         for i in ids))

    def last_time(self, value: int = unix_ms_to_chrome_us(BASE_MS + 7_300)) -> None:
        """Row 19 is the highest of the fixture. Without a value its real time comes back."""
        sql(self.path, f"UPDATE visits SET visit_time = {value} WHERE id = 19")

    def as_in_the_file(self) -> None:
        """Every field that was delivered is what the independent reader finds in the file."""
        raw = {r["visit_id"]: r for r in read_raw_chrome_visits(self.path)}
        for i, payload in self.payloads.items():
            assert {k: payload[k] for k in RAW} == {k: raw[i][k] for k in RAW} and (payload["url"] is None) == raw[i]["url_row_missing"], i

    @contextlib.contextmanager
    def breaks_at(self, batch: int, stored: bool):
        """The connection breaks at this batch and stays broken until the run ends. stored: the ledger took the batch, only its answer is lost."""
        accept, exchange, n = self.ledger.accept, self.client.exchange, 0

        def cut(raw, device):
            nonlocal n
            n += 1
            if n < batch:
                return accept(raw, device)
            if stored:
                accept(raw, device)
            raise httpx.ConnectError("no answer")

        def ask(sources):
            if n >= batch:
                raise httpx.ConnectError("no answer")
            return exchange(sources)
        self.ledger.accept, self.client.exchange = cut, ask
        try:
            with pytest.raises(httpx.ConnectError):
                yield
        finally:
            del self.ledger.accept, self.client.exchange
        there = {r["visit_id"] for r in read_raw_chrome_visits(self.path) if r["visit_id"] <= self.mark["id"]}
        assert self.payloads.keys() == there - set(map(int, self.mark.get("stuck", {})))        # the bookmark covers exactly what arrived


@pytest.fixture()
def ledger() -> Ledger:
    return Ledger()


@pytest.fixture()
def chrome(tmp_path, ledger) -> Browser:
    return Browser(build_primary_chrome_fixture(tmp_path / "Default")["history_path"], ledger)


# ───────────── what is delivered ─────────────

def test_every_visit_arrives_once_with_every_raw_field(chrome):
    (chrome.path.parent / "Preferences").chmod(0)                       # the account in there proves nothing about a visit: not opened
    assert chrome.start() == 19
    raw = {r["visit_id"]: r for r in read_raw_chrome_visits(chrome.path)}
    assert chrome.payloads.keys() == raw.keys() and len(chrome.rows) == 19
    chrome.as_in_the_file()
    for versions in chrome.rows.values():
        (said, payload), = versions
        exact = datetime(1601, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=payload["visit_time_chrome_us"])
        assert said.t == exact.replace(microsecond=exact.microsecond // 1000 * 1000)
        assert (payload["profile_id"], payload["title_scope"], payload["schema_gaps"]) == ("Default", "url_current_mutable", [])
        assert payload["device"] is payload["account"] is None          # the file does not say, also not for a synced visit

    # the same second, the same millisecond, the same page again: all of them are visits of their own
    v = chrome.payloads
    assert v[4]["url"] == v[5]["url"] and v[4]["visit_time_chrome_us"] // 1000 == v[5]["visit_time_chrome_us"] // 1000 and v[2]["url"] == v[16]["url"]
    assert v[5]["visit_time_chrome_us"] - v[4]["visit_time_chrome_us"] == 650
    assert [v[i]["from_visit"] for i in (6, 7, 8)] == [1, 6, 7] and (v[10]["from_visit"], v[10]["opener_visit"]) == (0, 8)      # a redirect with its middle hop
    assert {i: v[i]["visit_source_label"] for i in (1, 4, 12, 18, 19)} == {1: "local", 4: "local", 12: "synced", 18: "extension", 19: "imported"}


def test_reading_again_adds_nothing(chrome):
    chrome.start()
    mark, stored = json.dumps(chrome.mark), json.dumps(chrome.payloads)
    puts = chrome.ledger.puts
    assert chrome.run() == 0 and chrome.ledger.puts == puts + 1         # an empty scan is still reported
    assert json.dumps(chrome.mark) == mark
    chrome.ledger.cursors[SOURCE] = None                                # the bookmark was reset
    with pytest.raises(Pending) as e:
        chrome.run()
    chrome.ledger.confirm(*e.value.ask)
    assert chrome.run() == 0 and json.dumps(chrome.payloads) == stored and json.dumps(chrome.mark) == mark


def test_a_visit_without_its_address_and_an_older_format(tmp_path, ledger):
    smoke = Browser(build_baseline_smoke_fixture(tmp_path / "smoke")["history_path"], ledger, "mac:chrome:smoke")
    assert smoke.start() == 8 and smoke.payloads[99]["url"] is None and smoke.payloads[99]["url_id"] == 999
    old = Browser(build_legacy_pre2022_fixture(tmp_path / "old")["history_path"], ledger, "mac:chrome:old")
    assert old.start() == 1 and old.payloads[1]["opener_visit"] is None and old.payloads[1]["schema_gaps"] == ["opener_visit"]


def again(table: str, columns: str, rows: str = "*", kind: str = "") -> tuple[str, ...]:
    """The same table with other columns, and what `rows` selects of the old one."""
    return f"ALTER TABLE {table} RENAME TO old", f"CREATE TABLE {table} ({columns}) {kind}", f"INSERT INTO {table} SELECT {rows} FROM old"


@pytest.mark.parametrize("change, raw, label, gaps", [
    (["DROP TABLE visit_source"], None, "unknown", ["visit_source"]),
    (["ALTER TABLE visit_source RENAME COLUMN source TO origin"], None, "unknown", ["visit_source"]),
    (again("visit_source", "id TEXT PRIMARY KEY, source INTEGER", "'v' || id, source"), None, "unknown", ["visit_source"]),   # no row of it can be matched
    ([*again("visit_source", "id INTEGER, part INTEGER, source INTEGER, PRIMARY KEY (id, part)", "id, 1, source"),
      "INSERT INTO visit_source VALUES (12, 2, 1)"], None, "unknown", ["visit_source"]),                                     # synced and local at once
    (["UPDATE visit_source SET source = 99 WHERE id = 12"], 99, "unknown", []),
    ([*again("visit_source", "id INTEGER PRIMARY KEY, source INTEGER"), "UPDATE visit_source SET source = NULL WHERE id = 12"], None, "unknown", []),
])
def test_an_origin_that_is_not_known_is_not_local(chrome, change, raw, label, gaps):
    sql(chrome.path, *change)
    assert chrome.start() == 19
    assert [chrome.payloads[12][k] for k in ("visit_source", "visit_source_label", "schema_gaps")] == [raw, label, gaps]
    assert chrome.payloads[1]["visit_source_label"] == ("unknown" if gaps else "local")


def test_an_empty_title_is_not_a_missing_one(chrome):
    sql(chrome.path, "UPDATE urls SET title = '' WHERE id = 1", "UPDATE urls SET title = NULL WHERE id = 2")
    assert chrome.start() == 19 and (chrome.payloads[1]["title"], chrome.payloads[2]["title"]) == ("", None)
    chrome.as_in_the_file()


@pytest.mark.parametrize("change, repair, bad", [
    ("UPDATE urls SET title = x'626164' WHERE id = 2", "UPDATE urls SET title = 'A' WHERE id = 2", {2, 16}),
    ("UPDATE urls SET title = CAST(x'636166e9' AS TEXT) WHERE id = 1", "UPDATE urls SET title = 'A' WHERE id = 1", {1}),             # not UTF-8
    ("UPDATE urls SET title = 'x' || char(0) || 'y' WHERE id = 15", "UPDATE urls SET title = 'xy' WHERE id = 15", {19}),       # cleaned it would be 'xy' for good
    ("UPDATE urls SET title = char(0) WHERE id = 1", "UPDATE urls SET title = 'A' WHERE id = 1", {1}),                               # cleaned it would be an empty title
    ("UPDATE urls SET url = 'https://example.test/' || char(0) || 'p' WHERE id = 2", "UPDATE urls SET url = 'https://example.test/p' WHERE id = 2", {2, 16}),
    ("UPDATE urls SET url = CAST(x'636166e9' AS TEXT) WHERE id = 1", "UPDATE urls SET url = 'https://example.test/cafe' WHERE id = 1", {1}),
    ("; ".join((*again("urls", "id INTEGER PRIMARY KEY, url TEXT, title TEXT", "id, url, title"), "UPDATE urls SET url = NULL WHERE id = 1")),
     "UPDATE urls SET url = 'https://example.test/home' WHERE id = 1", {1}),                                                         # not the same as no row
    ("UPDATE visits SET visit_time = 'yesterday' WHERE id = 3", f"UPDATE visits SET visit_time = {unix_ms_to_chrome_us(BASE_MS)} WHERE id = 3", {3}),
    ("UPDATE visits SET visit_time = 0 WHERE id = 3", f"UPDATE visits SET visit_time = {unix_ms_to_chrome_us(BASE_MS)} WHERE id = 3", {3}),
    ("UPDATE visit_source SET source = 'phone' WHERE id = 12", "UPDATE visit_source SET source = 0 WHERE id = 12", {12}),
    (f"UPDATE urls SET title = '{'x' * 600_000}' WHERE id = 1", "UPDATE urls SET title = 'A' WHERE id = 1", {1}),                    # refused by the ledger
])
def test_a_visit_that_cannot_be_read_waits_and_the_others_go_on(chrome, change, repair, bad):
    sql(chrome.path, *change.split("; "))
    assert chrome.start() == 19 - len(bad) and not chrome.payloads.keys() & bad
    assert chrome.mark["id"] == 19 and set(map(int, chrome.mark["stuck"])) == bad and "lost" not in chrome.mark
    assert not any(word in json.dumps(chrome.mark) for word in ("yesterday", "phone", "xxx", "caf", "xy", "example.test"))
    sql(chrome.path, repair)
    assert chrome.run() == len(bad) and chrome.payloads.keys() == set(range(1, 20)) and "stuck" not in chrome.mark
    chrome.as_in_the_file()


def test_two_addresses_that_are_not_text_do_not_become_one(chrome):
    """Cleaned, both would be the same address with the same title. Each waits on its own, and the one that is repaired arrives alone."""
    for i, last in ((1, "e8"), (15, "e9")):
        sql(chrome.path, f"UPDATE urls SET url = CAST(x'68747470733a2f2f{last}' AS TEXT), title = CAST(x'{last}' AS TEXT) WHERE id = {i}")
    assert chrome.start() == 17 and list(chrome.mark["stuck"]) == ["1", "19"]
    assert all("url、title" in why and "\ufffd" not in why for why in chrome.mark["stuck"].values())
    for i, visit in ((15, 19), (1, 1)):
        sql(chrome.path, f"UPDATE urls SET url = 'https://example.test/{i}', title = '{i}' WHERE id = {i}")
        assert chrome.run() == 1 and chrome.payloads[visit]["title"] == str(i)
    assert len(chrome.rows) == 19 and not {"stuck", "lost"} & chrome.mark.keys()
    chrome.as_in_the_file()


# ───────────── the file: locked, in WAL mode, partial, missing ─────────────

HOLD = """import sqlite3, sys
db = sqlite3.connect(sys.argv[1], isolation_level=None)
for p in ("locking_mode=EXCLUSIVE", "journal_mode=" + sys.argv[2], "wal_autocheckpoint=0", "cache_size=1"): db.execute("PRAGMA " + p)
db.execute("BEGIN EXCLUSIVE")
db.execute("INSERT INTO visits (id, url, visit_time, transition) VALUES (20, 1, 13385304000000000, 0)")
db.execute("COMMIT")
db.execute("BEGIN EXCLUSIVE")
db.execute("UPDATE visits SET transition = 7, url = 1")
db.execute("INSERT INTO visits (id, url, visit_time, transition) SELECT 100 + value, 1, 13385304000000000, 0 FROM json_each(?)", (str(list(range(30000))),))
print("ready", flush=True)
sys.stdin.read()"""


@pytest.mark.parametrize("mode", ["WAL", "DELETE"])
def test_a_browser_that_holds_the_file_is_read_from_a_copy(chrome, mode):
    """Another process has an exclusive lock, one visit that is committed, and a change to every row and thousands of rows that are not. They are
    so many that they are in the file already: only the journal says what was there before."""
    raw = {r["visit_id"]: r["transition"] for r in read_raw_chrome_visits(chrome.path)}
    with subprocess.Popen([sys.executable, "-c", HOLD, str(chrome.path), mode], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as browser:
        try:
            assert browser.stdout.readline() == "ready\n"
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                sqlite3.connect(chrome.path, timeout=0).execute("SELECT count(*) FROM visits").fetchone()
            beside = {p.name: p.read_bytes() for p in chrome.path.parent.iterdir()}
            assert ("History-wal" if mode == "WAL" else "History-journal") in beside
            assert chrome.start() == 20 and {i: p["transition"] for i, p in chrome.payloads.items()} == raw | {20: 0}
            assert {p.name: p.read_bytes() for p in chrome.path.parent.iterdir()} == beside
        finally:
            browser.stdin.close()


def test_a_link_to_the_folder_and_an_unusual_name_are_read(chrome, tmp_path):
    """The newest visit is only in the WAL beside the file, and the profile is the real folder, not the name of the link."""
    real, link = chrome.path.rename(chrome.path.with_name("History?mode=ro&x=%41#1")), tmp_path / "link"
    link.symlink_to(real.parent)
    chrome.path = link / real.name
    with contextlib.closing(sqlite3.connect(real, isolation_level=None)) as browser:
        for pragma in ("journal_mode=WAL", "wal_autocheckpoint=0"):
            browser.execute(f"PRAGMA {pragma}")
        browser.execute("INSERT INTO visits (id, url, visit_time, transition) VALUES (20, 1, 13385304000000000, 0)")
        assert chrome.start() == 20 and {p["profile_id"] for p in chrome.payloads.values()} == {"Default"}


def test_the_name_that_was_chosen_reaches_the_shared_reader(chrome, tmp_path, monkeypatch):
    """Which files are read is the rule of sqlite_snapshot.py alone, so another name of the file must reach it as that name, and only after the ledger
    allowed the source. What it refuses stands still like every file that cannot be read."""
    chrome.start()
    goes_on(chrome)
    real, link, given = chrome.path, tmp_path / "link", []
    real.with_name("alias").symlink_to(real.name)
    link.symlink_to(real.parent)

    def refuses(path: Path) -> None:
        given.append(path)
        raise OSError("not a file that is read here")
    with monkeypatch.context() as m:
        m.setattr(browser_history, "snapshot", refuses)
        chrome.path = link / "alias"
        chrome.ledger.decisions[SOURCE, COLLECT, HERE] = (DENY, None)
        with pytest.raises(UploadError):
            chrome.run()
        assert given == []
        del chrome.ledger.decisions[SOURCE, COLLECT, HERE]
        chrome.waits("读不了 History.*not a file that is read here")
        assert given == [real.parent.resolve() / "alias"]
    chrome.path = real
    chrome.visit(22)
    assert chrome.run() == 1 and list(chrome.mark["stuck"]) == ["20"] and not {"down", "lost"} & chrome.mark.keys()


def cut_short(path: Path) -> None:
    path.write_bytes(path.read_bytes()[:path.stat().st_size // 3])


@pytest.mark.parametrize("named", ["1", "2"], ids=["same generation", "next generation"])
@pytest.mark.parametrize("damage, why", [
    (Path.unlink, "FileNotFoundError"),
    (lambda p: (p.unlink(), p.mkdir()), ""),                          # in the words of the shared reader, whatever they are
    (lambda p: p.write_bytes(b""), "visits.id、.*urls.title"),
    (lambda p: p.write_bytes(b"no database" * 500), "DatabaseError"),
    (cut_short, "DatabaseError|库里没有"),
    (lambda p: sql(p, "ALTER TABLE urls RENAME COLUMN title TO caption"), "库里没有 urls.title"),
    (lambda p: sql(p, "ALTER TABLE visits RENAME TO old", "CREATE TABLE visits AS SELECT * FROM old"), "库里没有 visits.id"),     # ids nothing keeps unique
    (lambda p: sql(p, "INSERT INTO visits (id, url, visit_time) VALUES (0, 1, 1)"), "小于 1 的编号"),                         # before every position
])
def test_a_file_that_cannot_be_read_is_not_an_empty_one(chrome, tmp_path, damage, why, named):
    """Nor is it the next generation because the owner named one: the stream stands still where it was, and goes on there under the old name.
    20 waits all the time, and is not taken for lost."""
    chrome.start()
    goes_on(chrome)
    good = shutil.copy(chrome.path, tmp_path / "good")
    chrome.generation = named
    damage(chrome.path)
    for _ in range(2):
        e = chrome.waits(f"读不了 History.*({why})")
        assert str(e.__cause__) and said(e.__cause__) in str(e)         # the reason of the reader is what the owner gets to see
    if chrome.path.is_dir():
        chrome.path.rmdir()
    shutil.copy(good, chrome.path)
    sql(chrome.path, f"UPDATE visits SET visit_time = {unix_ms_to_chrome_us(BASE_MS + 20 * 60_000)} WHERE id = 20")
    chrome.visit(22)
    chrome.generation = "1"
    assert chrome.run() == 2 and chrome.payloads.keys() == set(range(1, 23)) and not {"stuck", "down", "lost"} & chrome.mark.keys()
    chrome.as_in_the_file()


@pytest.mark.parametrize("named", ["1", "2"], ids=["same generation", "next generation"])
def test_a_file_that_cannot_be_read_takes_nothing_over(chrome, tmp_path, ledger, named):
    """Not the stream of another device or another profile, and not one without a position: they are left without a word."""
    chrome.start()
    start(ledger.confirm, chrome.client, library(tmp_path / "other", "2026-01-01", "a"), "mac:chrome:other")
    before, puts = stored(chrome), ledger.puts
    damaged = copied_from(chrome, "damaged")
    for client, path, source in ((ledger.client("device-b"), damaged, SOURCE), (chrome.client, tmp_path / "Profile 1" / "History", SOURCE),
                                 (chrome.client, damaged, "mac:chrome:other")):
        with pytest.raises(NotNow, match="读不了 History"):
            sync(client, path, source=source, generation=named)
    assert stored(chrome) == before and ledger.puts == puts


COLUMNS = {"visits": ("url, visit_time, from_visit, transition", "url, visit_time + 60000000, from_visit, transition"),      # and another row of it
           "urls": ("url, title", "url || '?2', 'Another page'")}


@pytest.mark.parametrize("known", [False, True], ids=["first run", "known"])
@pytest.mark.parametrize("table", COLUMNS)
@pytest.mark.parametrize("key, kind, second", [
    ("id INTEGER, part INTEGER, {}, PRIMARY KEY (id, part)", "", "id"),     # (19, 1) and (19, 2) are two visits
    ("id INTEGER, part INTEGER, {}, PRIMARY KEY (part, id)", "", "id"),
    ("id INTEGER PRIMARY KEY DESC, part INTEGER, {}", "", "NULL"),          # one column, but no rowid: NULL is after no position, so it was never read
    ("id INTEGER PRIMARY KEY, part INTEGER, {}", "WITHOUT ROWID", "'x'"),
], ids=["id and part", "part and id", "descending", "without rowid"])
def test_ids_that_do_not_name_one_row_are_refused(chrome, tmp_path, table, key, kind, second, known):
    """Read by id, one of the two rows would be gone without a word, or a visit would get the address of another page."""
    if known:
        chrome.start()
    good, (columns, another) = shutil.copy(chrome.path, tmp_path / "good"), COLUMNS[table]
    sql(chrome.path, *again(table, key.format(columns), f"id, 1, {columns}", kind),
        f"INSERT INTO {table} SELECT {second}, 2, {another} FROM {table} WHERE id = (SELECT max(id) FROM {table})")
    if known:
        chrome.waits(f"库里没有 {table}.id（")
    else:
        with pytest.raises(NotNow, match=f"库里没有 {table}.id（"):
            chrome.run()
        assert chrome.ledger.cursors == {} and chrome.ledger.puts == 0
    shutil.copy(good, chrome.path)
    chrome.visit(20)
    assert (chrome.run() if known else chrome.start()) == (1 if known else 20) and chrome.payloads.keys() == set(range(1, 21))
    assert not {"stuck", "down", "lost"} & chrome.mark.keys()
    chrome.as_in_the_file()


def test_an_origin_that_becomes_ambiguous_does_not_stop_the_visits(chrome, tmp_path):
    chrome.start()
    before, source = json.dumps(chrome.payloads), "id INTEGER, part INTEGER, source INTEGER, PRIMARY KEY (id, part)"
    sql(chrome.path, *again("visit_source", source, "id, 1, source"), "INSERT INTO visit_source VALUES (20, 1, 0), (20, 2, 1)")
    chrome.visit(20)
    assert chrome.run() == 1 and [chrome.payloads[20][k] for k in ("visit_source", "visit_source_label", "schema_gaps")] == [None, "unknown", ["visit_source"]]
    sql(chrome.path, "DROP TABLE visit_source", "ALTER TABLE old RENAME TO visit_source", "INSERT INTO visit_source VALUES (21, 0)")
    chrome.visit(21, 22)
    assert chrome.run() == 2 and [chrome.payloads[i]["visit_source_label"] for i in (21, 22)] == ["synced", "local"]
    assert json.dumps({i: p for i, p in chrome.payloads.items() if i < 20}) == before


def test_the_same_key_written_in_another_way_is_read(chrome):
    """The control: `id` is the rowid here as well, and an index on another column says nothing about it."""
    for table, columns in {"visits": COLUMNS["visits"][0], "urls": "url UNIQUE, title", "visit_source": "source"}.items():
        sql(chrome.path, *again(table, f"id integer, {columns}, PRIMARY KEY (id)", f"id, {columns.replace(' UNIQUE', '')}"), "DROP TABLE old")
    sql(chrome.path, "CREATE INDEX visits_url_index ON visits (url)")
    assert chrome.start() == 19 and chrome.payloads[12]["visit_source_label"] == "synced"
    assert chrome.payloads[1]["schema_gaps"] == ["opener_visit", "visit_duration"]


def test_an_unreadable_first_run_leaves_no_trace(chrome):
    chrome.path.write_bytes(b"no database" * 500)
    with pytest.raises(NotNow, match="读不了 History"):
        chrome.run()
    assert chrome.ledger.cursors == {} and chrome.ledger.puts == 0


def test_a_file_that_keeps_changing_is_not_read(chrome, monkeypatch):
    chrome.start()
    real = shutil.copyfile

    def busy(source, target):
        real(source, target)
        with open(source, "ab") as f:
            f.write(b"\0" * 4096)
    monkeypatch.setattr(shutil, "copyfile", busy)
    chrome.waits("changed while it was copied")


def blank_page(path: Path, needed_by: int = 2000, *then: str) -> bytes:
    """Visits 100 to 3099 are new, `then` is done to them, and the page of `urls` that this one needs is blank. Returns the file as it was before that."""
    many = f"json_each('{json.dumps(list(range(100, 3100)))}')"
    sql(path, f"INSERT INTO urls (id, url, title) SELECT value, 'https://example.test/u/' || value, '' FROM {many}",
        f"INSERT INTO visits (id, url, visit_time, transition) SELECT value, value, 13385304000000000 + value, 0 FROM {many}", *then)
    whole = path.read_bytes()
    size = int.from_bytes(whole[16:18], "big")
    at = whole.index(b"https://example.test/u/%d" % needed_by) // size * size
    path.write_bytes(whole[:at] + b"\0" * size + whole[at + size:])
    return whole


def test_damage_that_shows_only_later_stops_the_run_there(chrome):
    """What was read before the blank page is delivered, the position stops at it, and the bookmark says since when and where."""
    whole = blank_page(chrome.path)
    with pytest.raises(NotNow, match="停住了"):
        chrome.start()
    got = chrome.mark["id"]
    assert 100 < got < 2000 and chrome.payloads.keys() == {i for i in (*range(1, 20), *range(100, 3100)) if i <= got}
    assert chrome.mark["down"]["from"] == got + 1 and "DatabaseError" in chrome.mark["down"]["why"]
    chrome.path.write_bytes(whole)
    assert chrome.run() == 3099 - got and len(chrome.payloads) == 3019 and "down" not in chrome.mark and "lost" not in chrome.mark


def test_the_next_generation_begins_when_it_is_read(chrome):
    """Named only, it changes nothing: 20 still waits. Read in part, it is the library of the bookmark, which says where it stopped."""
    chrome.start()
    goes_on(chrome)
    old, good, puts = chrome.mark, chrome.path.read_bytes(), chrome.ledger.puts
    chrome.generation = "2"
    chrome.path.write_bytes(b"no database" * 500)
    for _ in range(2):
        chrome.waits("读不了 History")
    assert {k: v for k, v in chrome.mark.items() if k != "down"} == old and chrome.ledger.puts == puts + 1       # said once

    chrome.path.write_bytes(good)
    rebuilt(chrome.path, 3)
    whole = blank_page(chrome.path)
    with pytest.raises(NotNow, match="停住了"):
        chrome.run()
    got = chrome.mark["id"]
    assert 100 < got < 2000 and chrome.payloads.keys() == {i for i in (1, 2, 3, *range(100, 3100)) if i <= got}
    assert chrome.mark["down"]["from"] == got + 1 and chrome.mark["library"] != old["library"]
    assert [p["id"] for p in chrome.mark["past"].values()] == [21] and tally(chrome) == (1, 0, True) and chrome.mark["lost"]["last"] == "20"      # 20 was seen
    chrome.path.unlink()
    chrome.waits("读不了 History")
    chrome.path.write_bytes(whole)
    assert chrome.run() == 3099 - got and len(chrome.payloads) == 3003 and "down" not in chrome.mark


@pytest.mark.parametrize("first, refused", [(2000, 0), (1700, 300)], ids=["the first page", "after a page that is refused"])
def test_a_next_generation_does_not_count_before_a_batch_of_it_was_read(chrome, first, refused):
    """The file opens and its ids can be read, but not the page the first batch needs. Nothing was seen of the new library, so the old one is not given
    up: 20 still waits there. Both ways out are open."""
    chrome.start()
    goes_on(chrome)
    old, good, puts = chrome.mark, chrome.path.read_bytes(), chrome.ledger.puts
    chrome.generation = "2"
    rebuilt(chrome.path, 3)
    whole = blank_page(chrome.path, 2000, f"DELETE FROM visits WHERE id < {first}", "UPDATE visits SET visit_time = 'x' WHERE id < 2000")
    with contextlib.closing(sqlite3.connect(chrome.path)) as db:
        assert len(db.execute("SELECT id FROM visits").fetchall()) == 3100 - first
        with contextlib.nullcontext() if refused else pytest.raises(sqlite3.DatabaseError):
            assert len(db.execute("SELECT u.url FROM visits v JOIN urls u ON u.id = v.url WHERE v.id < ?", (first + 100,)).fetchall()) == 100
    for _ in range(2):
        chrome.waits("读不了 History.*DatabaseError")
    assert {k: v for k, v in chrome.mark.items() if k != "down"} == old and chrome.ledger.puts == puts + 1       # said once
    assert "DatabaseError" in chrome.mark["down"]["why"] and str(chrome.path) not in json.dumps(chrome.mark, ensure_ascii=False)
    before, damaged = json.dumps(chrome.ledger.cursors), chrome.path.read_bytes()

    chrome.path.write_bytes(good)                                       # the old library again, under its old name: no question, nothing is lost
    sql(chrome.path, f"UPDATE visits SET visit_time = {unix_ms_to_chrome_us(BASE_MS + 20 * 60_000)} WHERE id = 20")
    chrome.visit(22)
    chrome.generation = "1"
    assert chrome.run() == 2 and chrome.payloads.keys() == set(range(1, 23)) and not {"stuck", "down", "lost"} & chrome.mark.keys()
    chrome.as_in_the_file()

    chrome.ledger.cursors = json.loads(before)                          # or the new one is repaired: from now on it counts, and 20 is lost
    chrome.path.write_bytes(damaged)
    chrome.generation = "2"
    chrome.waits("读不了 History")
    chrome.path.write_bytes(whole)
    assert chrome.run() == 1100 and len(chrome.mark.get("stuck", {})) == refused and chrome.mark["id"] == 3099 and "down" not in chrome.mark
    assert left(chrome) == [21] and tally(chrome) == (1, 0, True) and chrome.mark["lost"]["last"] == "20"


def test_a_known_library_says_from_where_it_cannot_be_read(chrome):
    """The control: nobody doubts which library it is, so the place is said as well."""
    chrome.start()
    goes_on(chrome)
    whole = blank_page(chrome.path, 2000, "DELETE FROM visits WHERE id BETWEEN 100 AND 1999")
    chrome.waits("从第 22 个起停住了.*DatabaseError")
    assert chrome.mark["down"]["from"] == 22
    chrome.path.write_bytes(whole)
    assert chrome.run() == 1100 and list(chrome.mark["stuck"]) == ["20"] and "down" not in chrome.mark


def test_an_answer_of_the_owner_outlives_a_first_page_that_cannot_be_read(chrome, tmp_path):
    """It is used up by a batch, not by a try. That the stream stands still is said as well, if it has a position."""
    damaged = shutil.copy(chrome.path, tmp_path / "damaged")
    whole = blank_page(Path(damaged), 150)

    def tries() -> None:
        with pytest.raises(Pending) as e:
            chrome.run()
        chrome.ledger.confirm(*e.value.ask)
        shutil.copy(damaged, chrome.path)
        answer = chrome.mark["confirmed_by_owner"]
        for _ in range(2):
            with pytest.raises(NotNow, match="读不了 History.*DatabaseError"):
                chrome.run()
            assert chrome.mark["confirmed_by_owner"] == answer
    tries()                                                             # a new source
    assert list(chrome.mark) == ["confirmed_by_owner"] and chrome.rows == {}
    chrome.path.write_bytes(whole)
    assert chrome.run() == 3019 and "confirmed_by_owner" not in chrome.mark

    rebuilt(chrome.path, 3)                                             # a library that returns
    chrome.generation = "2"
    assert chrome.run() == 3
    before = {k: v for k, v in chrome.mark.items()}
    chrome.path.write_bytes(whole)
    chrome.generation = "1"
    tries()
    assert {k: v for k, v in chrome.mark.items() if k not in ("down", "confirmed_by_owner")} == before
    assert "读不了 History" in chrome.mark["down"]["why"]                 # and no longer the question that was answered
    chrome.path.write_bytes(whole)
    assert chrome.run() == 0 and len(chrome.payloads) == 3019 and not {"down", "confirmed_by_owner"} & chrome.mark.keys() and left(chrome) == [3]


# ───────────── counts ─────────────

def tally(chrome: Browser) -> tuple:
    """How many are lost, how many of them may never have been visits (None: the bookmark does not say), and whether the total is uncertain."""
    return tuple(chrome.mark["lost"].get(k) for k in ("n", "unproven", "unknown"))


def test_ids_without_a_row_are_counted_once(chrome):
    sql(chrome.path, "DELETE FROM visits WHERE id IN (3, 7, 8)")
    assert chrome.start() == 16 and "lost" not in chrome.mark           # gone before the first run: never within reach
    chrome.visit(21, 25, 27)
    assert chrome.run() == 3
    assert tally(chrome) == (5, 5, True) and chrome.mark["lost"]["last"] == 26                                               # 20, 22 to 24, 26
    assert "上限" in chrome.mark["lost"]["why"]
    assert chrome.run() == 0 and tally(chrome) == (5, 5, True)

    # the only new row cannot be read, then it is purged: seen and lost, counted once although its id is a gap as well
    chrome.visit(29)
    sql(chrome.path, "UPDATE visits SET visit_time = 'x' WHERE id = 29")
    with pytest.raises(NotNow, match="visit_time 的类型不对"):
        chrome.run()
    assert chrome.mark["down"]["ids"] == [29] and chrome.mark["id"] == 27 and tally(chrome) == (5, 5, True)
    sql(chrome.path, "DELETE FROM visits WHERE id = 29")
    chrome.visit(30)
    assert chrome.run() == 1 and tally(chrome) == (7, 6, True) and "down" not in chrome.mark                              # 28, and 29 that was there
    assert len(chrome.payloads) == 16 + 3 + 1


def lose(chrome: Browser, i: int) -> None:
    """A visit is seen, never accepted, and then purged: a proven loss. The one after it is accepted."""
    chrome.visit(i, i + 1)
    sql(chrome.path, f"UPDATE visits SET visit_time = 'x' WHERE id = {i}")
    assert chrome.run() == 1 and list(chrome.mark["stuck"]) == [str(i)]
    sql(chrome.path, f"DELETE FROM visits WHERE id = {i}")
    assert chrome.run() == 0 and "stuck" not in chrome.mark and chrome.mark["lost"]["last"] == i


def test_a_count_with_a_gap_in_it_never_becomes_exact_again(chrome, tmp_path):
    chrome.start()
    lose(chrome, 20)
    assert tally(chrome) == (1, 0, None) and ROUGH not in chrome.mark["lost"]["why"]                    # exact: this one was there

    def rough(n: int) -> None:
        assert tally(chrome) == (n, 1, True) and chrome.mark["lost"]["why"].count(ROUGH) == 1           # only 22 may never have been a visit
        assert any(ROUGH in query.gone(*x) for x in query.bookmark(chrome.ledger.cursors[SOURCE])[1].items())       # status and the health check show `why`
    chrome.visit(23)                                                    # 22 has no row, and nothing shows that it ever had one
    assert chrome.run() == 1
    rough(2)
    lose(chrome, 24)                                                    # drain.py writes `lost` anew, with the reason of this one
    rough(3)
    assert "visit_time" in chrome.mark["lost"]["why"]
    assert chrome.run() == 0
    rough(3)
    good = shutil.copy(chrome.path, tmp_path / "good")
    chrome.path.write_bytes(b"no database" * 500)
    chrome.waits("读不了 History")
    rough(3)
    shutil.copy(good, chrome.path)
    with pytest.raises(Pending, match="别的进程"):
        slower(chrome, 2, lambda: (chrome.visit(26), chrome.run()))     # the copy ends before the position
    rough(3)
    rebuilt(chrome.path, 2)
    chrome.generation = "2"
    assert chrome.run() == 2                                            # streams.py writes it anew as well
    rough(3)
    lose(chrome, 3)
    rough(4)


@pytest.mark.parametrize("n", [0, 2])
def test_a_new_library_makes_an_exact_count_uncertain(chrome, n):
    """What was added to the old one after the last run can no longer be counted."""
    chrome.start()
    lose(chrome, 20)
    rebuilt(chrome.path, n)
    chrome.generation = "2"
    for _ in range(2):
        chrome.run()
        assert tally(chrome) == (1, 0, True) and chrome.mark["lost"]["why"].count(ROUGH) == 1


@pytest.mark.parametrize("breaks", [None, (1, False), (1, True), (2, False), (2, True)], ids=["whole", "lost", "no answer", "second lost", "second no answer"])
def test_an_id_without_a_row_is_not_a_proven_loss(chrome, tmp_path, monkeypatch, breaks):
    """20 and 21 never had a row that was seen. 23 had one: its loss is added and says nothing about those two. Sent again, nothing is counted twice."""
    monkeypatch.setattr(browser_history, "PAGE", 1)
    chrome.start()
    first = shutil.copy(chrome.path, tmp_path / "first")
    chrome.visit(22, 23, 24)
    sql(chrome.path, "UPDATE visits SET visit_time = 'x' WHERE id = 23")
    if breaks:
        with chrome.breaks_at(*breaks):
            chrome.run()
    chrome.run()
    for _ in range(2):
        assert tally(chrome) == (2, 2, True) and chrome.mark["lost"]["last"] == 21 and list(chrome.mark["stuck"]) == ["23"]
        assert chrome.run() == 0
    sql(chrome.path, "DELETE FROM visits WHERE id = 23")
    if breaks:
        with chrome.breaks_at(1, breaks[1]):
            chrome.run()
    for _ in range(2):
        assert chrome.run() == 0 and tally(chrome) == (3, 2, True) and chrome.mark["lost"]["last"] == 23 and "stuck" not in chrome.mark

    rebuilt(chrome.path, 2)                                             # another library, and then the first one again
    chrome.generation = "2"
    assert chrome.run() == 2 and tally(chrome) == (3, 2, True)
    shutil.copy(first, chrome.path)
    chrome.visit(22, 24)
    chrome.generation = "1"
    chrome.waits("以前用过的库又回来了", Pending)
    with pytest.raises(Pending) as e:
        chrome.run()
    chrome.ledger.confirm(*e.value.ask)
    for _ in range(2):
        assert chrome.run() == 0 and tally(chrome) == (3, 2, True)      # read from the start again: the ids without a row are not new


@pytest.mark.parametrize("unknown", [{}, {"unknown": True}], ids=["a count", "unknown"])
def test_an_older_count_does_not_say_that_all_of_it_is_proven(chrome, unknown):
    """Written before `unproven` was: no 0 is added to it, whatever happens later, and what was unknown stays so."""
    chrome.start()
    chrome.mark["lost"] = {"n": 2, "last": 18, "why": "earlier", "day": "2026-12-08", **unknown}
    was = unknown.get("unknown")
    assert chrome.run() == 0 and tally(chrome) == (2, None, was)
    lose(chrome, 20)
    assert tally(chrome) == (3, None, was)
    rebuilt(chrome.path, 2)
    chrome.generation = "2"
    for _ in range(2):
        chrome.run()
        assert tally(chrome) == (3, None, True)
    chrome.visit(4, minutes=20_000)                                     # 3 has no row: that much is known to be unproven
    assert chrome.run() == 1 and tally(chrome) == (4, 1, True)


def test_pages_and_their_counts(chrome, monkeypatch):
    monkeypatch.setattr(browser_history, "PAGE", 4)
    assert chrome.start() == 19
    chrome.visit(*range(21, 40, 2))
    puts = chrome.ledger.puts
    assert chrome.run() == 10 and chrome.ledger.puts == puts + 3 and tally(chrome) == (10, 10, True) and chrome.mark["id"] == 39


# ───────────── which library is it ─────────────

def rebuilt(path: Path, n: int, minutes: int = 10_000) -> None:
    """The browser starts another library in the same place: the ids start at 1 again."""
    sql(path, "DELETE FROM visits", "DELETE FROM visit_source", "DELETE FROM sqlite_sequence WHERE name = 'visits'",
        *(f"INSERT INTO visits (url, visit_time, transition) VALUES (1, {unix_ms_to_chrome_us(BASE_MS + (i + minutes) * 60_000)}, 0)" for i in range(n)))


@pytest.mark.parametrize("n, why", [(5, "编号却重新用过"), (19, "编号却重新用过"), (40, "编号却重新用过"), (0, "看不出")])
def test_a_rebuilt_library_waits_until_the_owner_names_it(chrome, tmp_path, ledger, n, why):
    chrome.start()
    kept = {x: [p for _, p in versions] for x, versions in chrome.rows.items()}
    rebuilt(chrome.path, n)
    assert chrome.waits(why, Pending).ask is None                       # nothing the owner confirms can make these ids the old ones

    # only this stream stands still: another one in the same source and token goes on
    other = library(tmp_path / "other", "2026-01-01", "a", "b")
    with pytest.raises(Pending) as e:
        collect(chrome.client, other, SOURCE)
    ledger.confirm(*e.value.ask)
    assert collect(chrome.client, other, SOURCE)["new"] == 2 and "down" in chrome.mark

    chrome.generation = "2"
    assert chrome.run() == n and chrome.payloads.keys() == set(range(1, n + 1))
    assert {x: [p for _, p in versions] for x, versions in chrome.rows.items() if x in kept} == kept      # nothing of the old library is overwritten


def test_visits_that_the_owner_deletes_in_the_browser_do_not_stop_it(chrome):
    """Also the one the bookmark stands on. Nothing is reported as deleted (#50)."""
    chrome.start()
    sql(chrome.path, "DELETE FROM visits WHERE id IN (5, 17, 18, 19)")
    assert chrome.run() == 0 and len(chrome.rows) == 19 and "lost" not in chrome.mark
    chrome.visit(20)
    assert chrome.run() == 1 and chrome.mark["id"] == 20
    sql(chrome.path, "DELETE FROM visits")
    assert chrome.waits("看不出", Pending).ask is None                    # no row is left that could show whose ids these are


@pytest.mark.parametrize("page", [1, 4, 100])
@pytest.mark.parametrize("breaks", [None, (1, False), (1, True), (2, False), (2, True)], ids=["whole", "lost", "no answer", "second lost", "second no answer"])
def test_a_refused_last_time_can_be_corrected(chrome, monkeypatch, page, breaks):
    """The ledger refuses the time of the highest visit. That time proves nothing about the library: only what the ledger took does."""
    monkeypatch.setattr(browser_history, "PAGE", page)
    chrome.last_time(2**62)
    if page == 1:                                                       # alone on its page and nothing after it: the position stays before it
        with pytest.raises(NotNow, match="从第 19 个起停住了"):
            chrome.start()
    else:
        assert chrome.start() == 18 and list(chrome.mark["stuck"]) == ["19"] and chrome.mark["rows"]["19"] is None
    assert chrome.payloads.keys() == set(range(1, 19))
    chrome.last_time()
    chrome.visit(20, 21)
    if breaks:
        with chrome.breaks_at(*breaks):
            chrome.run()
    chrome.run()
    assert chrome.run() == 0 and chrome.payloads.keys() == set(range(1, 22)) and not {"stuck", "down", "lost"} & chrome.mark.keys()
    chrome.as_in_the_file()
    chrome.last_time(unix_ms_to_chrome_us(BASE_MS + 7_301))             # accepted by now, so another time is another visit
    chrome.waits("编号却重新用过", Pending)


def test_a_refused_last_time_does_not_hide_another_library(chrome):
    chrome.last_time(2**62)
    chrome.start()
    sql(chrome.path, "UPDATE visits SET visit_time = visit_time + 1 WHERE id = 18")     # the last one the ledger has
    chrome.waits("编号却重新用过", Pending)
    chrome.last_time()
    chrome.visit(20)
    chrome.waits("编号却重新用过", Pending)
    sql(chrome.path, "UPDATE visits SET visit_time = visit_time - 1 WHERE id = 18")
    assert chrome.run() == 2 and "down" not in chrome.mark
    chrome.as_in_the_file()


def test_visits_that_wait_do_not_push_the_proof_out(chrome):
    """More of them than the bookmark keeps rows. One accepted visit that is still there is enough, and without one nothing is."""
    chrome.start()
    waiting = range(20, 20 + ROWS + 10)
    chrome.visit(*waiting, 500)
    sql(chrome.path, "UPDATE urls SET title = char(0) WHERE id = 1", "UPDATE visits SET url = 2 WHERE id = 500")
    assert chrome.run() == 1 and len(chrome.mark["stuck"]) == len(waiting)
    sql(chrome.path, "DELETE FROM visits WHERE id = 500 OR id BETWEEN 2 AND 19")
    assert chrome.run() == 0 and "down" not in chrome.mark
    sql(chrome.path, "DELETE FROM visits WHERE id = 1")
    chrome.waits("看不出", Pending)
    sql(chrome.path, f"INSERT INTO visits (id, url, visit_time) VALUES (1, 1, {unix_ms_to_chrome_us(BASE_MS + 1_000, 123)})", "UPDATE urls SET title = 'Home' WHERE id = 1")
    assert chrome.run() == len(waiting) and "stuck" not in chrome.mark


def test_a_library_that_returns_with_a_corrected_time_is_the_same_one(chrome, tmp_path):
    chrome.last_time(2**62)
    chrome.start()
    first = shutil.copy(chrome.path, tmp_path / "first")
    rebuilt(chrome.path, 3)
    chrome.generation = "2"
    assert chrome.run() == 3
    shutil.copy(first, chrome.path)
    chrome.last_time()
    chrome.visit(20)
    chrome.generation = "1"
    with pytest.raises(Pending) as e:
        chrome.run()
    assert e.value.ask[2] == "library"                                  # a question for the owner, not ids that were used again
    chrome.ledger.confirm(*e.value.ask)
    assert chrome.run() == 2 and chrome.payloads.keys() == set(range(1, 21))
    chrome.as_in_the_file()


def test_a_backup_that_grew_past_the_position_is_noticed(chrome, tmp_path):
    """The file goes back to an older state and grows again. The row at the position is missing and the rows that are left are the same: only
    an id that had no row when it was passed shows that the ids are issued again."""
    chrome.start()
    older = shutil.copy(chrome.path, tmp_path / "older")
    chrome.visit(20, 22)
    assert chrome.run() == 2
    shutil.copy(older, chrome.path)
    assert chrome.run() == 0                                            # still the same rows, and no other one
    chrome.visit(21, 23, 24, minutes=500)
    chrome.waits("编号却重新用过", Pending)


def test_a_library_that_was_never_auto_incremented_reuses_only_its_last_ids(chrome):
    chrome.start()
    sql(chrome.path, "DELETE FROM visits WHERE id = 19")
    chrome.visit(19, minutes=500)
    chrome.waits("编号却重新用过", Pending)


def test_more_rows_than_the_bookmark_keeps(chrome):
    chrome.start()
    chrome.visit(*range(20, 220))
    assert chrome.run() == 200 and list(chrome.mark["rows"]) == [str(i) for i in range(220 - ROWS, 220)]
    sql(chrome.path, f"DELETE FROM visits WHERE id > {220 - ROWS}")
    assert chrome.run() == 0                                            # one of the rows that were kept is left. It proves the ones before it as well
    assert list(chrome.mark["rows"]) == [str(i) for i in range(221 - 2 * ROWS, 221 - ROWS)] and chrome.mark["id"] == 219
    sql(chrome.path, f"DELETE FROM visits WHERE id > {220 - 2 * ROWS}")
    chrome.waits("看不出", Pending)                                       # older ones are still there, but nothing says whose they are


def test_a_library_that_returns_is_read_past_the_place_it_was_left_at(chrome, tmp_path, monkeypatch):
    monkeypatch.setattr(browser_history, "PAGE", 7)
    chrome.start()
    first = shutil.copy(chrome.path, tmp_path / "first")
    rebuilt(chrome.path, 3)
    chrome.generation = "2"
    assert chrome.run() == 3 and list(chrome.mark["past"].values())[0]["id"] == 19
    shutil.copy(first, chrome.path)
    chrome.visit(20, 21)
    chrome.generation = "1"
    with pytest.raises(Pending) as e:
        chrome.run()
    assert e.value.ask[2] == "library"
    chrome.ledger.confirm(*e.value.ask)
    assert chrome.run() == 2 and chrome.payloads.keys() == set(range(1, 22))
    assert [p["id"] for p in chrome.mark["past"].values()] == [3]       # a page ended exactly at 19: that position is proven and gone


def left(chrome: Browser) -> list[int]:
    """Where the libraries of `past` were left."""
    return sorted(p["id"] for at in chrome.mark["past"].values() for p in (at if isinstance(at, list) else [at]))


def comes_back(chrome: Browser, *changed: str, other: str = "2") -> None:
    """The library is left for another one, and then it is there again, changed. The owner is asked about that (`answered`)."""
    first = chrome.path.read_bytes()
    rebuilt(chrome.path, 3)
    chrome.generation = other
    assert chrome.run() == 3
    chrome.path.write_bytes(first)
    sql(chrome.path, *changed)
    chrome.generation = "1"


def answered(chrome: Browser) -> int:
    with pytest.raises(Pending) as e:
        chrome.run()
    assert e.value.ask[2] == "library"
    chrome.ledger.confirm(*e.value.ask)
    return chrome.run()


BEFORE = pytest.mark.parametrize("before", [True, False], ids=["new visits before it is confirmed", "new visits after that"])


@BEFORE
@pytest.mark.parametrize("page", [1, 7, 100])
@pytest.mark.parametrize("gone", [(), (19,), (17, 18, 19), (5,)], ids=["whole", "without the last", "without the last three", "without another one"])
def test_a_library_that_returns_goes_on_past_a_row_that_is_gone(chrome, monkeypatch, gone, page, before):
    """It was left at 19. That nothing is left up to there does not mean that nothing follows. The old position cannot be reached as it was, so it is
    still compared on every run, and says so when it cannot be told any more."""
    monkeypatch.setattr(browser_history, "PAGE", page)
    chrome.start()
    comes_back(chrome, *(f"DELETE FROM visits WHERE id = {i}" for i in gone))
    lost = tally(chrome)
    if before:
        chrome.visit(20, 21)
    assert answered(chrome) == (2 if before else 0)
    if not before:
        chrome.visit(20, 21)
        assert chrome.run() == 2
    chrome.visit(22)
    assert chrome.run() == 1 and chrome.mark["id"] == 22 and chrome.payloads.keys() == set(range(1, 23))
    assert left(chrome) == ([3, 19] if gone else [3]) and tally(chrome) == lost and not {"stuck", "down"} & chrome.mark.keys()
    mark = json.dumps(chrome.mark)
    for _ in range(2):
        assert chrome.run() == 0 and json.dumps(chrome.mark) == mark
    if not gone:
        return

    good = chrome.path.read_bytes()
    sql(chrome.path, "DELETE FROM visits WHERE id = 19")
    chrome.visit(19, minutes=500)
    chrome.waits("编号却重新用过", Pending)
    chrome.path.write_bytes(good)
    sql(chrome.path, "DELETE FROM visits WHERE id < 20")                # 20 to 22 are there, but nothing shows any more whose 19 it was
    chrome.waits("看不出", Pending)
    chrome.path.write_bytes(good)
    chrome.visit(23)
    assert chrome.run() == 1 and "down" not in chrome.mark and left(chrome) == [3, 19]


@BEFORE
@pytest.mark.parametrize("page", [1, 7, 100])
def test_what_was_settled_before_the_library_returned_is_not_counted_again(chrome, monkeypatch, page, before):
    """5 and 19 arrived before they were deleted: not lost. 20 and 22 never had a row that was seen, whichever run passes them."""
    monkeypatch.setattr(browser_history, "PAGE", page)
    chrome.start()
    comes_back(chrome, "DELETE FROM visits WHERE id IN (5, 19)")
    assert tally(chrome) == (0, 0, True)
    if before:
        chrome.visit(21, 23)
    assert answered(chrome) == (2 if before else 0)
    if not before:
        assert tally(chrome) == (0, 0, True)
        chrome.visit(21, 23)
        assert chrome.run() == 2
    for _ in range(2):
        assert tally(chrome) == (2, 2, True) and chrome.mark["lost"]["last"] == 22 and chrome.run() == 0


def test_a_library_that_returns_and_is_refused_was_read(chrome):
    """Its rows were seen, so it counts from then on, unlike one that cannot be read. They arrive later, and only 20 may never have been a visit."""
    chrome.start()
    comes_back(chrome, "UPDATE visits SET transition = 'x' || transition")
    with pytest.raises(NotNow, match="从第 1 个起停住了"):
        answered(chrome)
    assert left(chrome) == [3, 19] and chrome.mark["down"]["ids"] == [*range(1, 20)] and "id" not in chrome.mark
    sql(chrome.path, "UPDATE visits SET transition = CAST(substr(transition, 2) AS INTEGER)")
    chrome.visit(21)
    assert chrome.run() == 1 and left(chrome) == [3] and "down" not in chrome.mark
    assert tally(chrome) == (1, 1, True) and chrome.mark["lost"]["last"] == 20 and chrome.payloads.keys() == {*range(1, 20), 21}


def test_a_library_that_is_left_again_beyond_the_old_position(chrome):
    """Both positions are kept, and the second return passes the first one again and ends exactly at the second."""
    chrome.start()
    comes_back(chrome, "DELETE FROM visits WHERE id = 19")
    chrome.visit(20, 21)
    assert answered(chrome) == 2
    comes_back(chrome, other="3")
    assert left(chrome) == [3, 19, 21]
    chrome.visit(22)
    assert answered(chrome) == 1 and left(chrome) == [3, 3, 19] and chrome.payloads.keys() == set(range(1, 23)) and tally(chrome) == (0, 0, True)


def test_another_profile_does_not_continue_this_one(chrome, tmp_path):
    chrome.start()
    chrome.path = Path(build_primary_chrome_fixture(tmp_path / "Profile 1")["history_path"])
    before = json.dumps(chrome.payloads)
    with pytest.raises(Pending) as e:
        chrome.run()
    assert e.value.ask[2] == "account" and json.dumps(chrome.payloads) == before


# ───────────── the ledger: no answer, refusals, another writer ─────────────

@pytest.mark.parametrize("stored", [False, True])
def test_a_run_that_breaks_off_continues_where_the_ledger_stands(chrome, monkeypatch, stored):
    monkeypatch.setattr(browser_history, "PAGE", 5)
    with pytest.raises(Pending) as e:
        chrome.run()
    chrome.ledger.confirm(*e.value.ask)
    with chrome.breaks_at(3, stored):
        chrome.run()
    at = 15 if stored else 10
    assert chrome.mark["id"] == at and "stuck" not in chrome.mark
    assert chrome.run() == 19 - at and chrome.payloads.keys() == set(range(1, 20))


@pytest.mark.parametrize("known", [False, True], ids=["new", "known"])
@pytest.mark.parametrize("activity", [COLLECT, RETAIN, ACCESS])
def test_a_refused_source_is_not_read_at_all(chrome, monkeypatch, activity, known):
    """Not even the path is resolved. It is no first run either: the position waits, and after the approval the run goes on from it."""
    if known:
        chrome.start()
        chrome.visit(20)
    decision = SOURCE, activity, "device-a" if activity == ACCESS else HERE
    cursors, puts = json.dumps(chrome.ledger.cursors), chrome.ledger.puts
    with monkeypatch.context() as m:
        m.setattr(browser_history, "Path", lambda *_: pytest.fail("a file was touched"))
        with pytest.raises(pytest.fail.Exception, match="a file was touched"):
            chrome.run()                                                # permitted: this is where every read begins
        chrome.ledger.decisions[decision] = (DENY, None)
        for _ in range(2):
            with pytest.raises(UploadError) as e:
                chrome.run()
            assert e.value.status == 403
    assert json.dumps(chrome.ledger.cursors) == cursors and chrome.ledger.puts == puts
    del chrome.ledger.decisions[decision]
    assert (chrome.run() if known else chrome.start()) == (1 if known else 19)


def test_a_refusal_during_the_run_leaves_the_position(chrome, monkeypatch):
    monkeypatch.setattr(browser_history, "PAGE", 1)
    chrome.start()
    chrome.visit(20, 21)
    mark, decision = json.dumps(chrome.mark), (SOURCE, RETAIN, HERE)
    chrome.ledger.before_put = lambda: chrome.ledger.decisions.update({decision: (DENY, None)})
    with pytest.raises(UploadError) as e:
        chrome.run()
    assert e.value.status == 403 and json.dumps(chrome.mark) == mark
    del chrome.ledger.decisions[decision]
    assert chrome.run() == 2 and chrome.payloads.keys() == set(range(1, 22))


def test_another_writer_ends_the_run_and_nothing_is_delivered(chrome):
    chrome.start()
    chrome.visit(20, 21, 22)

    def overtakes() -> None:
        chrome.mark["id"] = 18
    chrome.ledger.before_put, puts = overtakes, chrome.ledger.puts
    with pytest.raises(Pending, match="有别的进程改了它"):
        chrome.run()
    assert chrome.ledger.puts == puts + 1 and chrome.payloads.keys() == set(range(1, 20)) and chrome.mark["id"] == 18


# ───────────── another run is faster than the copy ─────────────

def slower(chrome: Browser, at: int, meanwhile, path: Path | None = None) -> int:
    """One more run of the same collector. `meanwhile` happens right before it asks for the bookmark for the at-th time: 1 is before the file is
    copied, 2 after that and before the stream is opened, 3 before the first batch."""
    client, asked = chrome.ledger.client(), []
    exchange = client.exchange

    def ask(sources: list[str]) -> dict:
        asked.append(sources)
        if len(asked) == at:
            meanwhile()
        return exchange(sources)
    client.exchange = ask
    try:
        return sync(client, path or chrome.path, source=chrome.source, generation=chrome.generation)
    finally:
        assert len(asked) >= at


def stored(chrome: Browser) -> str:
    return json.dumps([chrome.ledger.cursors, chrome.payloads, len(chrome.rows)])


def goes_on(chrome: Browser) -> None:
    """20 cannot be read yet, 21 can."""
    chrome.visit(20, 21)
    sql(chrome.path, "UPDATE visits SET visit_time = 'x' WHERE id = 20")
    assert chrome.run() == 1 and list(chrome.mark["stuck"]) == ["20"] and chrome.mark["id"] == 21


def finds_another_library(chrome: Browser) -> None:
    rebuilt(chrome.path, 3)
    chrome.generation = "2"
    assert chrome.run() == 3


def is_reset(chrome: Browser) -> None:
    clear(chrome.client, SOURCE)


AFTER_THE_COPY = pytest.mark.parametrize("at", [2, 3], ids=["before the stream is opened", "before the batch"])
COPIES = pytest.mark.parametrize("copy", ["good", "missing", "damaged"])


def copied_from(chrome: Browser, copy: str) -> Path:
    """What the slower run finds at its path. In the same folder, so it is the same profile."""
    if copy == "good":
        return chrome.path
    path = chrome.path.with_name(copy)
    if copy == "damaged":
        path.write_bytes(b"no database" * 500)
    return path


@pytest.mark.parametrize("breaks", [None, (1, False), (1, True)], ids=["whole", "lost", "no answer"])
@AFTER_THE_COPY
def test_a_visit_that_only_the_faster_run_could_see_is_not_lost(chrome, at, breaks):
    """The copy ends at 19. Another run set 20 aside and delivered 21. That the copy has no 20 says nothing, and 20 can still be corrected."""
    chrome.start()
    after = []
    with pytest.raises(Pending, match="别的进程") as e:
        slower(chrome, at, lambda: (goes_on(chrome), after.append(stored(chrome))))
    assert e.value.ask is None and [stored(chrome)] == after
    assert chrome.payloads.keys() == {*range(1, 20), 21} and not {"down", "lost"} & chrome.mark.keys()

    sql(chrome.path, f"UPDATE visits SET visit_time = {unix_ms_to_chrome_us(BASE_MS + 20 * 60_000)} WHERE id = 20")
    if breaks:
        with chrome.breaks_at(*breaks):
            chrome.run()
        assert chrome.run() == (0 if breaks[1] else 1)
    else:
        assert chrome.run() == 1
    assert chrome.run() == 0 and len(chrome.rows) == 21 and chrome.payloads.keys() == set(range(1, 22))
    assert chrome.mark["id"] == 21 and not {"stuck", "down", "lost"} & chrome.mark.keys()
    chrome.as_in_the_file()


@COPIES
@AFTER_THE_COPY
@pytest.mark.parametrize("other", [goes_on, finds_another_library, is_reset])
def test_nothing_is_concluded_from_a_copy_that_another_run_overtook(chrome, other, at, copy):
    """Not from the rows it lacks, not from the library it shows, and not from the failure to read it. The owner is asked nothing."""
    chrome.start()
    after = []
    with pytest.raises(Pending if copy == "good" else NotNow, match="别的进程" if copy == "good" else "读不了 History") as e:
        slower(chrome, at, lambda: (other(chrome), after.append(stored(chrome))), copied_from(chrome, copy))
    assert getattr(e.value, "ask", None) is None and [stored(chrome)] == after
    if other is is_reset:
        with pytest.raises(Pending) as e:
            chrome.run()
        assert e.value.ask[2] == "new-stream"
        chrome.ledger.confirm(*e.value.ask)
    lost = chrome.mark.get("lost")
    assert chrome.run() == 0 and "down" not in chrome.mark and chrome.mark.get("lost") == lost
    assert json.loads(stored(chrome))[1:] == json.loads(after[0])[1:]                                     # nothing arrives twice


@AFTER_THE_COPY
def test_a_next_generation_that_cannot_be_read_does_not_stop_a_faster_run(chrome, at):
    chrome.start()
    after, chrome.generation = [], "2"

    def faster() -> None:
        chrome.generation = "1"
        goes_on(chrome)
        after.append(stored(chrome))
    with pytest.raises(NotNow, match="读不了 History"):
        slower(chrome, at, faster, copied_from(chrome, "damaged"))
    assert [stored(chrome)] == after and "down" not in chrome.mark


@pytest.mark.parametrize("at", [3, 4], ids=["before it is said", "under it"])
def test_a_next_generation_without_a_first_page_does_not_stop_a_faster_run(chrome, tmp_path, at):
    """The library was recognized. What the faster run wrote after that stays as it is."""
    chrome.start()
    damaged, after = Path(shutil.copy(chrome.path, chrome.path.with_name("damaged"))), []
    rebuilt(damaged, 0)
    blank_page(damaged, 150)
    chrome.generation = "2"

    def faster() -> None:
        chrome.generation = "1"
        goes_on(chrome)
        after.append(stored(chrome))
    with pytest.raises(NotNow, match="读不了 History.*DatabaseError"):
        slower(chrome, at, faster, damaged)
    assert [stored(chrome)] == after and "down" not in chrome.mark


def test_a_run_that_ended_before_the_copy_overtakes_nothing(chrome):
    chrome.start()
    assert slower(chrome, 1, lambda: (goes_on(chrome), chrome.visit(22))) == 1
    assert list(chrome.mark["stuck"]) == ["20"] and chrome.payloads.keys() == {*range(1, 20), 21, 22} and "lost" not in chrome.mark


@COPIES
@pytest.mark.parametrize("at", [2, 3, None], ids=["before the stream is opened", "before the batch", "under the batch"])
def test_another_stream_of_the_source_is_independent(chrome, tmp_path, at, copy):
    other = library(tmp_path / "other", "2026-01-01", "a")
    chrome.start()
    start(chrome.ledger.confirm, chrome.client, other, SOURCE)
    chrome.visit(20)

    def moves() -> None:
        sql(other, "INSERT INTO history (t, title) VALUES (1796810400000, 'b')")
        assert collect(chrome.client, other, SOURCE)["new"] == 1
    if at is None:                                                      # the bookmark changes between the last look and the batch: refused, and sent again
        chrome.ledger.before_put = moves
    path = copied_from(chrome, copy)
    if copy == "good":
        assert slower(chrome, at or 1, moves if at else lambda: None, path) == 1 and "down" not in chrome.mark
    else:                                                               # this stream says that it stands still, the other one goes on
        with pytest.raises(NotNow, match="读不了 History"):
            slower(chrome, at or 1, moves if at else lambda: None, path)
        assert chrome.mark["down"] and chrome.run() == 1 and "down" not in chrome.mark
    assert chrome.ledger.cursors[SOURCE]["history"]["id"] == 2 and chrome.payloads.keys() == set(range(1, 21)) and "lost" not in chrome.mark


@COPIES
@AFTER_THE_COPY
@pytest.mark.parametrize("activity", [COLLECT, RETAIN, ACCESS])
def test_a_permission_that_is_withdrawn_during_the_copy(chrome, activity, at, copy):
    """Nothing is delivered and nothing is written, also not that the file cannot be read. After the approval the run goes on from there."""
    chrome.start()
    goes_on(chrome)
    chrome.visit(22)
    before, decision = stored(chrome), (SOURCE, activity, "device-a" if activity == ACCESS else HERE)
    with pytest.raises(UploadError) as e:
        slower(chrome, at, lambda: chrome.ledger.decisions.update({decision: (DENY, None)}), copied_from(chrome, copy))
    assert e.value.status == 403 and stored(chrome) == before
    del chrome.ledger.decisions[decision]
    assert chrome.run() == 1 and list(chrome.mark["stuck"]) == ["20"] and not {"down", "lost"} & chrome.mark.keys()


@COPIES
def test_an_answer_of_the_owner_during_the_copy_is_kept_for_the_next_run(chrome, copy):
    with pytest.raises(Pending) as e:
        chrome.run()
    ask = e.value.ask
    with pytest.raises(NotNow, match="本人" if copy == "good" else "读不了 History"):
        slower(chrome, 2, lambda: chrome.ledger.confirm(*ask), copied_from(chrome, copy))
    assert chrome.rows == {} and list(chrome.mark) == ["confirmed_by_owner"]
    assert chrome.run() == 19


# ───────────── the command ─────────────

def named(chrome: Browser, monkeypatch, **other: str) -> None:
    """What the owner wrote for the command."""
    monkeypatch.setattr(browser_history, "Client", lambda *_: chrome.client)
    for name, value in {"BROWSER_SOURCE": SOURCE, "BROWSER_HISTORY": str(chrome.path), "BROWSER_GENERATION": "1", "LOCAL_HELPER_URL": "x",
                        "LOCAL_HELPER_TOKEN": "x", **other}.items():
        monkeypatch.setenv(name, value)


def test_the_command_reads_only_what_is_named(chrome, monkeypatch, caplog):
    for name in ("BROWSER_SOURCE", "BROWSER_HISTORY", "BROWSER_GENERATION"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(browser_history, "Client", lambda *_: chrome.client)
    monkeypatch.setattr(browser_history, "snapshot", lambda path: pytest.fail("read without being told which file"))
    with pytest.raises(SystemExit, match="什么都没读"):
        browser_history.main()
    monkeypatch.undo()

    named(chrome, monkeypatch)
    assert browser_history.main() == 1 and "local-helper confirm" in caplog.text        # a new source waits for the owner
    with pytest.raises(Pending) as e:
        chrome.run()
    chrome.ledger.confirm(*e.value.ask)
    assert browser_history.main() == 0 and len(chrome.payloads) == 19


@pytest.mark.parametrize("name", ["History ", "History\t", " History", "\u3000History\n"])
def test_the_command_reads_the_file_with_exactly_that_name(chrome, monkeypatch, name):
    """Two files whose names differ only in the blanks around them are two files. Whichever is named, the other one is not read."""
    chrome.start()
    plain, chosen = chrome.path, chrome.path.with_name(name)
    shutil.copy(plain, chosen)
    chrome.visit(21)
    sql(chosen, f"INSERT INTO visits (id, url, visit_time, transition) VALUES (20, 1, {unix_ms_to_chrome_us(BASE_MS + 20 * 60_000)}, 0)")
    before = json.loads(json.dumps(chrome.ledger.cursors))
    monkeypatch.chdir(plain.parent)
    named(chrome, monkeypatch, BROWSER_HISTORY=name)
    assert browser_history.main() == 0 and chrome.payloads.keys() == set(range(1, 21)) and "lost" not in chrome.mark
    chrome.path = chosen
    chrome.as_in_the_file()

    chrome.ledger.cursors = before
    named(chrome, monkeypatch, BROWSER_HISTORY="History")               # the control: the ordinary name, with the other file beside it
    assert browser_history.main() == 0 and chrome.mark["id"] == 21 and 21 in chrome.payloads
    chosen.unlink()
    named(chrome, monkeypatch, BROWSER_HISTORY=name)                    # not there: the other one does not stand in for it
    assert browser_history.main() == 1 and chrome.mark["down"] and chrome.mark["id"] == 21


@pytest.mark.parametrize("name, value", [
    ("BROWSER_GENERATION", "1 "), ("BROWSER_GENERATION", "\t1"), ("BROWSER_GENERATION", "1\n"), ("BROWSER_GENERATION", "2 "), ("BROWSER_GENERATION", " "),
    ("BROWSER_SOURCE", f"{SOURCE} "), ("BROWSER_SOURCE", f"\n{SOURCE}"), ("BROWSER_SOURCE", ""), ("BROWSER_HISTORY", " \t"), ("BROWSER_HISTORY", "")])
def test_the_command_does_not_guess_which_source_or_library_was_meant(chrome, monkeypatch, name, value):
    """`1 ` is neither read as `1` nor taken for the next library, which would give up what waits in this one."""
    chrome.start()
    goes_on(chrome)
    chrome.visit(22)
    before, puts = stored(chrome), chrome.ledger.puts
    with monkeypatch.context() as m:
        named(chrome, m, **{name: value})
        m.setattr(browser_history, "snapshot", lambda path: pytest.fail("read without knowing what was meant"))
        m.setattr(browser_history, "sync", lambda *_, **__: pytest.fail("the ledger was asked"))
        with pytest.raises(SystemExit, match="什么都没读"):
            browser_history.main()
    assert stored(chrome) == before and chrome.ledger.puts == puts
    named(chrome, monkeypatch)
    assert browser_history.main() == 0 and chrome.mark["id"] == 22 and list(chrome.mark["stuck"]) == ["20"] and "lost" not in chrome.mark


# ───────────── the real service ─────────────

def test_the_real_service_stores_them_once_and_keeps_an_erasure(request, tmp_path):
    try:
        env = request.getfixturevalue("env")
    except pytest.FixtureLookupError:
        pytest.skip("the real service needs conftest.py and LOCAL_HELPER_TEST_DSN")
    from local_helper import erase
    path = build_primary_chrome_fixture(tmp_path / "Default")["history_path"]
    client = Client(token=env.w.headers["Authorization"].removeprefix("Bearer "), http=env.http)
    run = lambda: sync(client, path, source=SOURCE, generation="1")
    readable = lambda: env.scalar("SELECT count(*) FROM records WHERE source_id = %s AND erased_by IS NULL", SOURCE)

    def confirmed() -> int:
        with pytest.raises(Pending) as e:
            run()
        with env.pool.connection() as conn:
            ingest.confirm(conn, *e.value.ask)
        return run()

    assert confirmed() == 19 and run() == 0 and readable() == 19        # the second run compares the times that came back from the database
    start, end = (datetime.fromtimestamp((BASE_MS + ms) / 1000, timezone.utc) for ms in (500, 1500))      # visit 1
    erase.execute(env.pool, env.ctx.blobs, erase.Scope(start, end, source=SOURCE), by="test", screenpipe=None)
    client.upload([], cursors={SOURCE: None}, if_cursors={SOURCE: bookmark_version(client.exchange([SOURCE]), SOURCE)})
    assert confirmed() == 0 and readable() == 18
