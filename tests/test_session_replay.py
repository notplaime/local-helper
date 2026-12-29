"""collectors/session_replay.py: invented sessions, whole and as they grow, through a network that fails (#43). No database.

Real: the parser of the sessions, collectors/streams.py, the client, the batch parser, the check of the bookmark, the version rules, the decisions.
Faked: the network and storage, as in tests/test_collector_faults.py. tests/test_session_replay_ledger.py runs the same tests against the real service.

  env -i HOME=… TMPDIR=… PATH=/usr/bin:/bin PYTHONPATH=. python -m pytest --noconftest tests/test_session_replay.py"""

from __future__ import annotations

import hashlib
import itertools
import json
import random
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import zstandard
from test_codex_sessions import AURORA, BOREALIS, SAMPLES, line, message, meta, raw, sent, shown, turn
from test_collector_faults import DAY, Memory, T, Wire, answer_lost, is_batch, iso, never_sent, not_allowed, rolled_back

from collectors import session_replay
from collectors.codex_sessions import ALLOWLIST
from collectors.drain import NotNow
from collectors.streams import OURS, Pending
from local_helper import client as client_module
from local_helper import ingest
from local_helper.client import MAX_PAYLOAD_BYTES, Client, UploadError, payload_bytes
from local_helper.textview import text_of

S = "s.jsonl"


@pytest.fixture()
def world() -> Memory:
    return Memory()


class Recorded(Wire):
    """Also keeps every record that left, and every file."""

    def __init__(self, inner: httpx.BaseTransport) -> None:
        super().__init__(inner)
        self.files: dict[str, bytes] = {}

    def send(self, request: httpx.Request) -> httpx.Response:
        if request.method == "PUT" and "/blobs/" in request.url.path:
            self.files[request.url.path.rpartition(":")[2]] = request.content
        return super().send(request)


class Sessions:
    """One device, one source, and a folder of invented sessions whose exact bytes are listed."""

    def __init__(self, world, folder: Path, device: str = "device-a") -> None:
        folder.mkdir(exist_ok=True)
        self.world, self.folder, self.source = world, folder, f"mac:sessions/{folder.name}"
        self.listed: dict[str, tuple[bytes, tuple]] = {}
        self.wire = Recorded(world.transport)
        self.client = Client(token=device, http=httpx.Client(base_url="http://testserver", transport=self.wire))

    def put(self, data: bytes, name: str = S, projects: tuple = (AURORA,)) -> None:
        self.listed[name] = data, projects
        (self.folder / name).write_bytes(data)
        (self.folder / ALLOWLIST).write_text("".join("\t".join([hashlib.sha256(d).hexdigest(), n, *p]) + "\n" for n, (d, p) in self.listed.items()))

    def run(self, name: str = S, projects: tuple = (AURORA,)) -> dict:
        """The owner confirms the first question about a new source, stream or device, and nothing else."""
        again = lambda: session_replay.sync(self.client, self.source, self.folder, name, projects, DAY)
        try:
            return again()
        except Pending as e:
            if not e.ask or e.ask[2] not in ("new-source", "new-stream", "device"):
                raise
            self.world.confirm(*e.ask)
            return again()

    def stops(self, why: str, name: str = S, projects: tuple = (AURORA,), error: type[Exception] = NotNow) -> None:
        """The run ends with this reason. No record is stored and the place stays."""
        before, at = self.versions(), self.place(name)
        with pytest.raises(error, match=why):
            self.run(name, projects)
        assert (self.versions(), self.place(name)) == (before, at)

    def versions(self) -> list[tuple[str, bool, dict]]:
        return sorted(self.world.versions(self.source), key=lambda v: (v[2]["at"]["file"], v[2]["at"]["line"], v[0]))

    def texts(self, name: str = S) -> list[tuple[int, str]]:
        """(line, text) of every version of every message."""
        return [(p["at"]["line"], p["text"]) for _, _, p in self.versions() if "text" in p and p["at"]["file"] == name]

    def entry(self, name: str = S) -> dict:
        return {k: v for k, v in self.world.cursor(self.source).get(name, {}).items() if k not in OURS}

    def place(self, name: str = S) -> dict:
        return {k: v for k, v in self.entry(name).items() if k not in ("stuck", "lost", "down")}

    def reasons(self, name: str = S) -> list[str]:
        return [why.split(" (")[0] for why in self.entry(name).get("stuck", {}).values()]

    def state(self) -> tuple:
        return self.versions(), {name: self.entry(name) for name in self.world.cursor(self.source)}


@pytest.fixture()
def sessions(world, monkeypatch, tmp_path):
    """No two batches have the same bytes: each has a time of its own."""
    clock = itertools.count(T // 1000)
    monkeypatch.setattr(client_module, "time", SimpleNamespace(time=lambda: next(clock)))
    return lambda at="one", device="device-a": Sessions(world, tmp_path / at, device)


def at(second: float, of: dict) -> dict:
    return {**of, "timestamp": iso(T + int(second * 1000))}


# a small session: two equal messages at one moment, times that run backwards, a line nobody knows, a tool and its result
STORY = raw(at(0, meta()), at(1, sent("go")), at(1, sent("go")), at(3, shown("done")), at(2, message("late", "in two parts")),
            at(4, line("event_msg", {"type": "token_count", "n": "SECRET-1"})),
            at(5, line("response_item", {"type": "function_call", "name": "shell", "call_id": "c-1", "arguments": "SECRET-2"})),
            at(6, line("response_item", {"type": "function_call_output", "call_id": "c-1", "output": "SECRET-3"})), at(7, turn(f"{AURORA}/lamps")), at(8, sent("go")))
WANT = [(2, "go"), (3, "go"), (4, "done"), (5, "late\nin two parts"), (10, "go")]


# ───────────── what is delivered ─────────────

def test_a_record_says_who_when_where_and_what_is_unknown(world, sessions):
    c, data = sessions(), (SAMPLES / "aurora.jsonl").read_bytes()
    c.put(data)
    assert c.run() == {"new": 11, "same": 0, "refused": 0, "stuck": 0, "lost": 0}
    found, lines = c.versions(), data.splitlines(keepends=True)
    assert [p["at"]["line"] for _, _, p in found] == list(range(1, 12))
    for _, gone, p in found:
        where = p["at"]
        assert not gone and data[where["offset"]:where["offset"] + where["length"]] == lines[where["line"] - 1]     # the exact evidence
        assert (p["session"], p["project"], where["file"]) == ("aurora-session-1", AURORA, S)
        assert p["time"] == json.loads(lines[where["line"] - 1])["timestamp"] and "tz_offset_min" in p["missing"]        # `Z` is no local time zone
        assert ("author" in p["missing"]) == ("text" in p) and "author" not in p
    by_line = {p["at"]["line"]: p for _, _, p in found}
    assert [by_line[n].get("role") for n in (2, 5, 6, 10, 11)] == ["developer", "user", "user", "assistant", "assistant"]
    assert "text" not in by_line[2] and [by_line[n]["scope"] for n in (3, 5)] == [1, 4]
    assert [by_line[5]["text"][m["start"]:m["end"]] for m in by_line[5]["marks"]] == ["> Dana wrote: the lamp is blue\n", "```\nassert lamp == \"green\"\n```\n"]
    assert (by_line[8]["tool"], by_line[8]["call_id"], by_line[9]["call_id"]) == ("shell", "call-1", "call-1")


def test_nothing_that_the_parser_left_out_leaves_the_folder(sessions):
    c = sessions()
    c.put(STORY)
    c.run()
    sent_bytes = b"".join(client_bytes(request) for request, _ in c.wire.batches)
    assert b"go" in sent_bytes and b"SECRET" in STORY and b"SECRET" not in sent_bytes and not c.wire.files


def client_bytes(request: httpx.Request) -> bytes:
    return zstandard.ZstdDecompressor().decompressobj().decompress(request.content)


def records(c: Sessions) -> list[dict]:
    """Every record that was sent, also of refused batches."""
    return [json.loads(x) for request, _ in c.wire.batches for x in client_bytes(request).splitlines()[1:]]


def test_parts_and_unknown_times_are_marked(sessions):
    c = sessions()
    c.put(raw(meta(), message("> a", "one", "> b"), line("event_msg", {"type": "user_message", "message": "when?"}, None),
              line("event_msg", {"type": "user_message", "message": "where?"}, "2026-12-07 18:31")))
    assert c.run()["new"] == 4
    _, (_, _, parts), (_, _, never), (_, _, naive) = c.versions()
    assert [parts["text"][a:b] for a, b in parts["parts"]] == ["> a", "one", "> b"]
    assert [parts["text"][m["start"]:m["end"]].strip() for m in parts["marks"] if m["kind"] == "quote"] == ["> a", "> b"]
    assert (never["time_from"], "time" in never, naive["time_from"], naive["time"]) == ("unknown", False, "unknown", "2026-12-07 18:31")
    assert [(r["t_event_ms"], r["t_captured_ms"], "tz_offset_min" in r) for r in records(c)[2:]] == [(0, 0, False)] * 2
    assert records(c)[0]["tz_offset_min"] == 60


def test_a_project_and_a_period_find_the_messages(sessions):
    """What the search index gets of a record, and the time it is filtered by. The query itself: tests/test_session_replay_ledger.py."""
    c = sessions()
    c.put((SAMPLES / "two-projects.jsonl").read_bytes(), projects=(AURORA, BOREALIS))
    c.run(projects=(AURORA, BOREALIS))
    indexed = {r["payload"]["at"]["line"]: text_of(r, None) for r in records(c)}
    assert {n: x[0] for n, x in indexed.items() if x} == {2: AURORA, 4: BOREALIS, 6: AURORA, 7: AURORA}
    assert all(r["t_event_ms"] > 0 for r in records(c))


# ───────────── whole and in pieces ─────────────

@pytest.mark.parametrize("page", [2, 100])
def test_growing_by_any_number_of_bytes_ends_like_one_import(sessions, monkeypatch, page):
    """Every line arrives once, when its line break is there. Before the first one is complete there is no session, and that is said."""
    monkeypatch.setattr(session_replay, "PAGE", page)
    whole = sessions("whole")
    whole.put(STORY)
    assert whole.run() == {"new": 9, "same": 0, "refused": 0, "stuck": 1, "lost": 0}
    assert whole.texts() == WANT and whole.reasons() == ["unknown_event"]
    first = STORY.index(b"\n") + 1
    for step in (1, 7, 97, 1000):
        c = sessions(f"by-{step}")
        for end in [*range(step, len(STORY), step), len(STORY)]:
            c.put(STORY[:end])
            if end < first:
                c.stops("unknown_format")
                continue
            receipt = c.run()
            assert receipt["same"] == 0 and len(c.versions()) + len(c.reasons()) == STORY[:end].count(b"\n"), end
        assert c.state() == whole.state()
        assert c.run()["new"] == 0 and c.state() == whole.state()


def test_equal_messages_stay_two(sessions):
    c = sessions()
    c.put(STORY)
    c.run()
    twice = [(x, p["at"]["line"]) for x, _, p in c.versions() if p.get("text") == "go"]
    assert len({x for x, _ in twice}) == 3 and [n for _, n in twice] == [2, 3, 10]


def test_streams_do_not_touch_each_other(sessions):
    """Two files of one source with the same session, kinds and times. One is gone: the other goes on."""
    c = sessions()
    c.put(STORY, "a.jsonl")
    c.put(STORY, "b.jsonl")
    assert c.run("a.jsonl")["new"] == c.run("b.jsonl")["new"] == 9
    (c.folder / "a.jsonl").unlink()
    a = c.place("a.jsonl")
    c.stops("unreadable", "a.jsonl")
    c.put(STORY + raw(at(9, sent("more"))), "b.jsonl")
    assert c.run("b.jsonl")["new"] == 1 and c.texts("b.jsonl") == [*WANT, (11, "more")] and c.texts("a.jsonl") == WANT
    assert c.place("a.jsonl") == a and "down" in c.entry("a.jsonl") and "down" not in c.entry("b.jsonl")


# ───────────── the network and other writers ─────────────

@pytest.mark.parametrize("kind, error, arrived", [(never_sent, httpx.ConnectError, 0), (answer_lost, httpx.ReadError, 1), (rolled_back, UploadError, 0),
                                                  (not_allowed, UploadError, 0)], ids=lambda x: getattr(x, "__name__", None))
def test_a_run_that_breaks_at_any_request(world, sessions, monkeypatch, kind, error, arrived):
    """Records and place are those of the last request that took effect. The next run ends like one that was not broken."""
    monkeypatch.setattr(session_replay, "PAGE", 2)
    head = STORY[:STORY.index(b"\n") + 1]

    def begun(name: str) -> Sessions:
        c = sessions(name)
        c.put(head)
        c.run()
        c.put(STORY)
        return c
    whole = begun("whole")
    trace = [whole.state()]
    whole.wire.after = lambda: trace.append(whole.state())
    whole.run()
    assert whole.texts() == WANT and len(trace) > 8
    for k in range(len(trace) - 1):
        c, requests = begun(f"at-{k}"), iter(range(99))
        c.wire.when, c.wire.fault = lambda _: next(requests) == k, kind(world, c)
        with pytest.raises(error):
            c.run()
        assert c.wire.when is None and c.state() == trace[k + arrived], k
        world.allow(c.source, True)
        c.run()
        assert c.state() == whole.state(), k


def test_batches_that_arrive_again_or_late_change_nothing(sessions, monkeypatch):
    """Again in reverse order: the first receipts. One that was held back until the next run was over: refused as a whole."""
    monkeypatch.setattr(session_replay, "PAGE", 2)
    c = sessions()
    c.put(STORY[:STORY.index(b"\n") + 1])
    c.run()
    c.put(STORY)
    held = []

    def hold(send, request):
        held.append(request)
        raise httpx.ReadTimeout("no answer")
    c.wire.when, c.wire.fault = is_batch, hold
    with pytest.raises(httpx.ReadTimeout):
        c.run()
    c.run()
    done, sent_before = c.state(), c.wire.batches[:]
    assert c.texts() == WANT
    late = c.wire.send(held[0])
    assert (late.status_code, late.json()["error"]) == (409, "bookmark_changed") and c.state() == done
    for request, first in reversed(sent_before):
        assert c.wire.send(request).json() == {**first.json(), "status": "duplicate"} and c.state() == done


def test_another_stream_is_merged_and_another_writer_is_not(sessions):
    c = sessions()
    for name in ("a.jsonl", "b.jsonl"):
        c.put(STORY[:STORY.index(b"\n") + 1], name)
        c.run(name)
    c.put(STORY, "a.jsonl")
    c.put(STORY, "b.jsonl")

    def meanwhile(name):
        def fault(send, request):
            c.run(name)
            return send(request)
        return fault
    c.wire.when, c.wire.fault = is_batch, meanwhile("b.jsonl")
    c.run("a.jsonl")                                                               # refused once, asked again, sent again with the new place of b
    assert c.texts("a.jsonl") == c.texts("b.jsonl") == WANT and c.place("a.jsonl") == c.place("b.jsonl") | {"before": c.place("a.jsonl")["before"]}

    c.put(STORY + raw(at(9, sent("more"))), "a.jsonl")
    c.wire.when, c.wire.fault = is_batch, meanwhile("a.jsonl")
    with pytest.raises(Pending, match="有别的进程改了它"):
        c.run("a.jsonl")
    assert c.texts("a.jsonl") == [*WANT, (11, "more")] and c.run("a.jsonl")["new"] == 0


# ───────────── a batch that the server refuses (docs/collector-contract.md, section 10) ─────────────

TWO, TWO_MORE = raw(at(0, meta()), at(1, sent("one"))), (at(2, sent("two")), at(3, sent("three")))


def bad_batch(*lines: int, detail: str = "") -> tuple[int, dict]:
    return 422, {"error": "bad_batch", "detail": detail, "bad": [{"line": n, "error": "refused for the test"} for n in lines]}


def begun_with_two(c: Sessions, added: tuple = TWO_MORE) -> Sessions:
    """Two lines are stored, and some tiny messages were added since."""
    c.put(TWO)
    assert c.run()["new"] == 2
    c.wire.batches.clear()
    c.put(TWO + raw(*added))
    return c


def refuse_once(c: Sessions, status: int, body: dict) -> list[int]:
    """The next batch gets this answer and does not reach the server. All later ones do. Returns the size of the refused one, unpacked."""
    sizes = []

    def fault(send, request):
        sizes.append(len(client_bytes(request)))
        return httpx.Response(status, json=body)
    c.wire.when, c.wire.fault = is_batch, fault
    return sizes


@pytest.mark.parametrize("status, body, added", [
    (*bad_batch(detail="压缩数据不完整：最后一帧没有读到结尾"), TWO_MORE),
    (*bad_batch(detail="解压后太大：超过 268435456 字节"), TWO_MORE),                 # the text is for people: a page of this size is not too large
    (*bad_batch(1), TWO_MORE), (*bad_batch(1, 3), TWO_MORE), (422, {"detail": "指纹必须是 64 位小写十六进制"}, TWO_MORE),
    (413, {"detail": "这批太大，请拆小"}, TWO_MORE[:1]),                              # one tiny record cannot be sent in smaller pieces
], ids=["unreadable", "unreadable, it says too large", "the header", "the header and a record", "no list", "one record too large"])
def test_a_refusal_that_names_no_record_stops_and_a_clean_retry_delivers_once(sessions, status, body, added):
    """Nothing else is tried in this run, so nothing passes the place. Every later batch would have been accepted."""
    c, clean = begun_with_two(sessions(), added), begun_with_two(sessions("clean"), added)
    stored = lambda: (c.versions(), json.dumps(c.world.cursor(c.source), sort_keys=True))
    before, sizes = stored(), refuse_once(c, status, body)
    with pytest.raises(UploadError) as e:
        c.run()
    assert (e.value.status, e.value.body, stored(), c.wire.batches) == (status, body, before, []) and len(sizes) == 1 and sizes[0] < 2000
    assert c.run() == clean.run() == {"new": len(added), "same": 0, "refused": 0, "stuck": 0, "lost": 0}
    assert len(c.wire.batches) == 1 and c.state()[1] == clean.state()[1] and c.texts() == clean.texts() == [(2, "one"), (3, "two"), (4, "three")][:1 + len(added)]
    assert c.run()["new"] == 0 and c.state()[1] == clean.state()[1]


@pytest.mark.parametrize("answer, batches, texts, stuck", [
    (None, [2], ["one", "two", "three"], {}),
    ((413, {"detail": "这批太大，请拆小"}), [1, 1], ["one", "two", "three"], {}),
    (bad_batch(2), [1], ["one", "three"], {240: "refused for the test"}),
    (bad_batch(3), [1], ["one", "two"], {359: "refused for the test"}),
    (bad_batch(2, 3), [0], ["one"], {240: "refused for the test", 359: "refused for the test"}),
], ids=["accepted", "too large", "the first record", "the last record", "every record"])
def test_a_refusal_that_says_what_to_do_goes_on(sessions, answer, batches, texts, stuck):
    """The same tiny page. Too large as sent: in smaller pieces, in order. Records that are listed: named, the others arrive."""
    c = begun_with_two(sessions())
    if answer:
        refuse_once(c, *answer)
    assert c.run() == {"new": sum(batches), "same": 0, "refused": 0, "stuck": len(stuck), "lost": 0}
    assert [client_bytes(request).count(b"\n") - 1 for request, _ in c.wire.batches] == batches
    assert [t for _, t in c.texts()] == texts and c.place()["offset"] == len(TWO + raw(*TWO_MORE)) == 480
    assert c.entry()["stuck"] == {f"byte {n}": f"{why} (since {DAY})" for n, why in stuck.items()}
    assert c.run()["new"] == 0 and [t for _, t in c.texts()] == texts


@pytest.mark.parametrize("kind, error, arrived", [(never_sent, httpx.ConnectError, 3), (answer_lost, httpx.ReadError, 5), (rolled_back, UploadError, 3),
                                                  (not_allowed, UploadError, 3)], ids=lambda x: getattr(x, "__name__", None))
def test_a_page_in_pieces_that_breaks_keeps_the_pieces_before(world, sessions, kind, error, arrived):
    """Too large, so it goes in two halves, and the second one fails. The place is behind the last line that arrived, never further."""
    added = (at(2, sent("two")), at(3, line("event_msg", {"type": "new"})), at(4, sent("three")), at(5, sent("four")))
    c, clean, half = begun_with_two(sessions(), added), begun_with_two(sessions("clean"), added), iter(range(9))
    clean.run()

    def too_large(send, request):
        c.wire.when, c.wire.fault = lambda r: is_batch(r) and next(half) == 1, kind(world, c)
        return httpx.Response(413, json={"detail": "这批太大，请拆小"})
    c.wire.when, c.wire.fault = is_batch, too_large
    with pytest.raises(error):
        c.run()
    ends = list(itertools.accumulate(map(len, (TWO + raw(*added)).splitlines(keepends=True))))      # with the unknown line, so [3] is behind 3 records
    assert c.wire.when is None and len(c.versions()) == arrived and c.place()["offset"] == ends[arrived]
    assert c.reasons() == ["unknown_event"]                                        # it is in the first half
    world.allow(c.source, True)
    assert c.run()["new"] == 5 - arrived and c.texts() == clean.texts() and c.state()[1] == clean.state()[1]


def test_only_one_page_is_built_before_it_is_accepted(sessions, monkeypatch):
    """The records hold every text once more. Those of a long session are not all in memory at once."""
    c, built, build = sessions(), [], session_replay._payload
    monkeypatch.setattr(session_replay, "PAGE", 2)
    monkeypatch.setattr(session_replay, "_payload", lambda session, e: built.append(e.at.line) or build(session, e))
    c.put(ALONE)
    c.wire.when, c.wire.fault = is_batch, never_sent(c.world, c)
    with pytest.raises(httpx.ConnectError):
        c.run()
    assert built == [1, 2]
    assert c.run()["new"] == 4 and built == [1, 2, 1, 2, 3, 5]


# ───────────── the file is not what it was ─────────────

ALONE = raw(at(0, meta()), at(1, sent("one")), at(2, sent("two")), at(3, line("event_msg", {"type": "new"})), at(4, sent("three")))       # no two lines share a time


def cut(n: int, data: bytes = ALONE) -> bytes:
    return b"".join(data.splitlines(keepends=True)[:n])


PAIR = raw(at(0, meta()), at(1, sent("sent1")), at(1, sent("sent2")), at(4, sent("three")))      # two messages at one moment
UNTIMED = raw(at(0, meta()), {**sent("sent1"), "timestamp": None}, {**sent("sent2"), "timestamp": None}, at(4, sent("three")))
MORE = raw(at(9, sent("more")))


def asked(c: Sessions, time: int, meanwhile) -> None:
    """`meanwhile` runs when c asks for the bookmark for this time. The first time is before the folder is opened, all others are after the file was read."""
    times = itertools.count(1)
    c.wire.when = lambda request: request.url.path == "/v1/exchange" and next(times) == time
    c.wire.fault = lambda send, request: (meanwhile(), send(request))[1]


AFTER_THE_SCAN = pytest.mark.parametrize("time", [2, 3], ids=["before the stream is opened", "before the batch"])


@AFTER_THE_SCAN
@pytest.mark.parametrize("seen, now, new", [(ALONE, ALONE + MORE, 1), (None, ALONE + MORE, 1), (ALONE, ALONE.replace(b'"s-1"', b'"s-2"'), 4)],
                         ids=["an older file", "no file", "the session before"])
def test_a_slow_scan_says_nothing_about_a_stream_that_another_call_moved(sessions, time, seen, now, new):
    """The other call reads the file later and is done first. What the slow one saw is no reason for `down` or a question to the owner."""
    c, after = sessions(), []
    c.put(ALONE)
    c.run()
    assert c.place()["offset"] == len(ALONE) == 572
    if seen is None:
        (c.folder / S).unlink()
    stored = lambda: (c.versions(), json.dumps(c.world.cursor(c.source), sort_keys=True))       # the whole entry, also what streams.py keeps in it

    def meanwhile() -> None:
        c.put(now)
        assert c.run()["new"] == new
        after.append(stored())
    asked(c, time, meanwhile)
    with pytest.raises(NotNow, match="有别的进程改了它") as e:
        c.run()
    assert getattr(e.value, "ask", None) is None and [stored()] == after
    assert c.place()["offset"] == len(now) and "down" not in c.entry()
    assert c.run()["new"] == 0 and [stored()] == after                             # read again, the file is the one that was delivered
    c.put(now + raw(at(10, sent("and more"))))
    assert c.run()["new"] == 1 and c.texts()[-1][1] == "and more"


@AFTER_THE_SCAN
def test_a_slow_scan_counts_when_only_a_neighbour_moved(sessions, time):
    """Good or failed, it says what it saw, and the neighbour keeps its new place."""
    c, data = sessions(), ALONE
    for name in (S, "b.jsonl"):
        c.put(data, name)
        c.run(name)

    def neighbour() -> None:
        c.put(data, "b.jsonl")
        assert c.run("b.jsonl")["new"] == 1
    data += MORE
    c.put(data)
    asked(c, time, neighbour)
    assert c.run()["new"] == 1 and c.place()["offset"] == c.place("b.jsonl")["offset"] == 692
    data += raw(at(10, sent("and more")))
    (c.folder / S).unlink()
    asked(c, time, neighbour)
    with pytest.raises(NotNow, match="unreadable"):
        c.run()
    assert c.place()["offset"] == 692 and "down" in c.entry() and "down" not in c.entry("b.jsonl") and c.place("b.jsonl")["offset"] == len(data)


def swapped(data: bytes) -> bytes:
    return data.replace(b"sent1", b"sent0").replace(b"sent2", b"sent1").replace(b"sent0", b"sent2")


REWRITTEN = {
    "another word": (ALONE, ALONE.replace(b'"two"', b'"2wo"')),
    "a longer line": (ALONE, ALONE.replace(b'"two"', b'"two and more"')),
    "another time": (ALONE, ALONE.replace(b":02+", b":03+")),
    "two of one time changed places": (PAIR, swapped(PAIR)),
    "two without a time changed places": (UNTIMED, swapped(UNTIMED)),
    "two of one time changed places, and one more": (PAIR, swapped(PAIR) + MORE),
    "cut": (ALONE, cut(2)),
    "cut, and another line": (ALONE, cut(2) + raw(at(9, sent("four")))),
    "one of two equal lines went": (STORY, cut(1, STORY) + STORY[len(cut(2, STORY)):]),
}


@pytest.mark.parametrize("data, other", REWRITTEN.values(), ids=REWRITTEN)
def test_a_file_whose_read_lines_are_others_stops_its_stream_only(sessions, data, other):
    """Nothing is sent, so no id gets the text of another line. The bookmark says so from the first day on, and the neighbour goes on.
    Twice there and back: the first text is the current one, and there is one version of it."""
    assert other != data
    c, clean = sessions(), sessions("clean")
    c.put(data)
    c.put(data, "b.jsonl")
    c.run()
    c.run("b.jsonl")
    stored, state = c.versions(), c.entry()
    for _ in range(2):
        c.put(other)
        for _ in range(2):
            c.stops("看不出那时的编号还是不是原来那几行", error=Pending)
            assert c.entry() == {**state, "down": {"day": DAY, "why": c.entry()["down"]["why"]}} and "看不出" in c.entry()["down"]["why"]
        assert len(records(c)) == len(stored)                                      # not even one that the ledger would have refused
        c.put(data)
        for _ in range(2):
            assert c.run()["new"] == 0 and (c.versions(), c.entry()) == (stored, state)
    c.put(other)
    c.stops("看不出", error=Pending)
    c.put(data + MORE, "b.jsonl")
    assert c.run("b.jsonl")["new"] == 1 and "down" in c.entry() and "down" not in c.entry("b.jsonl")
    for x in (c, clean):
        x.put(data + MORE)
        x.run()
    assert c.texts() == c.texts("b.jsonl") == clean.texts() and c.entry() == clean.entry()
    assert [(p["at"], p.get("text")) for _, _, p in c.versions() if p["at"]["file"] == S] == [(p["at"], p.get("text")) for _, _, p in clean.versions()]


def test_a_file_that_stays_another_one_is_delivered_under_its_own_name(sessions):
    """The way on that needs nobody's guess: its lines are other items, and those of the old name stay as they were."""
    c = sessions()
    c.put(PAIR)
    c.run()
    stored = c.versions()
    c.put(swapped(PAIR))
    c.stops("看不出", error=Pending)
    c.put(swapped(PAIR), "s-again.jsonl")
    assert c.run("s-again.jsonl")["new"] == 4
    assert [t for _, t in c.texts("s-again.jsonl")] == ["sent2", "sent1", "three"] and [v for v in c.versions() if v[2]["at"]["file"] == S] == stored
    assert not {x for x, _, p in c.versions() if p["at"]["file"] != S} & {x for x, _, _ in stored}


def test_a_cut_in_the_middle_of_a_line_is_named(sessions):
    """The program goes on behind half a line. Nothing after the damage shows which session or project it belongs to, until the session does."""
    c = sessions()
    c.put(cut(2) + b'{"timestamp": "2026-12-09T')
    assert c.run()["stuck"] == 0                                                   # still being written
    c.put(cut(2) + b'{"timestamp": "2026-12-09T' + raw(at(5, sent("lost")), at(6, sent("whose?")), at(7, meta()), at(8, sent("mine"))))
    c.run()
    assert c.texts() == [(2, "one"), (6, "mine")] and c.reasons() == ["not_json", "unknown_scope"]


def test_another_session_in_the_same_file_overwrites_nothing(sessions):
    """It has the same kinds and times. When the first one returns, the owner is asked, and then nothing arrives twice."""
    c, other = sessions(), ALONE.replace(b'"s-1"', b'"s-2"').replace(b'"two"', b'"2wo"')
    c.put(ALONE)
    c.run()
    c.put(other)
    assert c.run()["new"] == 4
    assert sorted(c.texts()) == [(2, "one"), (2, "one"), (3, "2wo"), (3, "two"), (5, "three"), (5, "three")]
    of = {p["session"]: {x for x, _, q in c.versions() if q["session"] == p["session"]} for _, _, p in c.versions()}
    assert len(of["s-1"]) == len(of["s-2"]) == 4 and not of["s-1"] & of["s-2"]
    assert "数不出来" in c.entry()["lost"]["why"]
    c.put(ALONE + raw(at(9, sent("four"))))
    with pytest.raises(Pending) as e:
        c.run()
    assert e.value.ask[2] == "library"
    c.world.confirm(*e.value.ask)
    assert c.run() | {"lost": 0} == {"new": 1, "same": 0, "refused": 0, "stuck": 0, "lost": 0}      # its line in `stuck` was counted in `lost`
    past = c.world.cursor(c.source)[S]["past"]
    assert len(past) == 1                                                          # it went on where s-1 was left, so only s-2 is still remembered


def test_a_new_token_goes_on_and_says_what_it_cannot_compare(sessions):
    """The fingerprint of the texts cannot be compared, that of the ids can. Nothing is sent again, and there is one note, however often it happens."""
    c = sessions()
    c.put(STORY)
    c.run()
    before = c.versions()
    for n, device in enumerate(("device-b", "device-c"), 1):
        c = sessions(device=device)
        c.put(STORY + MORE * n)
        assert c.run() == {"new": 1, "same": 0, "refused": 0, "stuck": 2, "lost": 0} and c.versions()[:len(before)] == before
        assert c.reasons() == ["unknown_event", "read with another token: whether a text was changed in between is unknown"]
        assert c.run()["new"] == 0 and len(c.reasons()) == 2
    c.put(STORY.replace(b"done", b"gone") + MORE * 2)                              # from now on a change is noticed again
    c.stops("看不出", error=Pending)


@pytest.mark.parametrize("other", [swapped(PAIR), cut(2, PAIR), cut(2, PAIR) + cut(4, PAIR)[len(cut(3, PAIR)):]], ids=["swapped", "cut", "a line went"])
def test_a_new_token_that_breaks_at_any_request_gives_no_id_to_another_line(sessions, monkeypatch, other):
    """The place never goes back, so the lines behind it are not forgotten when the file is another one after the break."""
    monkeypatch.setattr(session_replay, "PAGE", 1)
    broken = 0
    for fault, error in ((never_sent, httpx.ConnectError), (answer_lost, httpx.ReadError)):
        for k in range(99):
            a = sessions(f"{fault.__name__}-{k}")
            a.put(PAIR)
            a.run()
            stored, b, requests = a.versions(), sessions(f"{fault.__name__}-{k}", "device-b"), iter(range(99))
            b.put(PAIR + MORE)
            b.wire.when, b.wire.fault = lambda _: next(requests) == k, fault(b.world, b)
            try:
                b.run()
            except error:
                broken += 1
            if b.wire.when:                                                        # the run needs fewer requests
                break
            b.put(other)
            try:
                b.run()                                                            # before the place was taken over, the same ids look the same
                assert other == swapped(PAIR) and any(x.startswith("before") for x in b.entry()["stuck"])
            except Pending:
                pass
            assert [v for v in b.versions() if v[2].get("text") != "more"] == stored
    assert broken > 8


def test_a_library_that_returns_after_a_new_token_is_not_sent_again(sessions):
    """The place where it was left was written with the old token: the texts cannot be compared, so none is sent."""
    a = sessions()
    a.put(PAIR)
    a.run()
    stored = a.versions()
    b = sessions(device="device-b")
    b.put(ALONE.replace(b'"s-1"', b'"s-2"'))
    b.run()
    b.put(swapped(PAIR) + MORE)
    with pytest.raises(Pending) as e:
        b.run()
    assert e.value.ask[2] == "library"
    b.world.confirm(*e.value.ask)
    assert b.run()["new"] == 1 and "before byte" in "".join(b.entry()["stuck"])
    assert [v for v in b.versions() if v[2]["session"] == "s-1" and v[2].get("text") != "more"] == stored
    assert b.run()["new"] == 0


# ───────────── scope, consent, and what cannot be read ─────────────

def test_a_file_of_two_projects_needs_both_and_says_so(sessions):
    c, data = sessions(), (SAMPLES / "two-projects.jsonl").read_bytes()
    c.put(data, projects=(AURORA, BOREALIS))
    c.stops("project_not_selected")
    assert c.state() == ([], {})
    assert c.run(projects=(AURORA, BOREALIS))["new"] == 7
    assert [(p["at"]["line"], p["project"]) for _, _, p in c.versions()] == [(1, AURORA), (2, AURORA), (3, BOREALIS), (4, BOREALIS), (5, AURORA), (6, AURORA), (7, AURORA)]
    c.stops("project_not_selected")                                                # one was taken back
    assert "down" in c.entry()


def test_lines_outside_the_selection_are_named_and_another_selection_stops(sessions):
    """The list is wrong: it does not name the second project. With another selection other lines count, and so do their numbers."""
    c, data = sessions(), raw(at(0, meta()), at(1, sent("a")), at(2, turn(BOREALIS)), at(3, sent("b")), at(4, turn()), at(5, sent("c")))
    c.put(data)
    c.run()
    assert c.texts() == [(2, "a"), (6, "c")] and c.reasons() == ["project_not_selected"] * 2
    c.stops("看不出", projects=(AURORA, BOREALIS), error=Pending)
    assert c.run()["new"] == 0 and "down" not in c.entry() and c.reasons() == ["project_not_selected"] * 2


def test_a_smaller_selection_gives_no_id_to_another_line(sessions):
    """Both messages have one time. With both projects selected the second one is number 1. Alone it would be number 0, the id of the first."""
    c, data = sessions(), raw(at(0, meta()), at(1, turn(BOREALIS)), at(2, sent("b")), at(3, turn()), at(2, sent("a")))
    c.put(data)
    c.run(projects=(AURORA, BOREALIS))
    c.stops("看不出", error=Pending)
    assert c.texts() == [(3, "b"), (5, "a")]


def test_without_consent_the_folder_is_not_opened(world, sessions, monkeypatch):
    c = sessions()
    c.put(STORY)
    world.allow(c.source, False)
    with monkeypatch.context() as m, pytest.raises(UploadError) as e:
        m.setattr(session_replay, "inventory", lambda *_: pytest.fail("the folder was opened"))
        c.run()
    assert (e.value.status, e.value.body["error"], c.wire.batches) == (403, "not_authorized", [])
    world.allow(c.source, True)
    assert c.run()["new"] == 9


def test_a_server_without_conditions_stops_the_run_before_the_folder_is_opened(sessions, monkeypatch):
    def older(send, request):
        return httpx.Response(200, json={k: v for k, v in send(request).json().items() if k != "if_cursors"})
    c = sessions()
    c.put(STORY)
    c.wire.when, c.wire.fault = lambda _: True, older
    with monkeypatch.context() as m, pytest.raises(Pending, match="不会按条件换书签"):
        m.setattr(session_replay, "inventory", lambda *_: pytest.fail("the folder was opened"))
        c.run()
    assert c.state() == ([], {}) and c.run()["new"] == 9


def gone(c: Sessions) -> None:
    (c.folder / S).unlink()


def unlisted_bytes(c: Sessions) -> None:
    (c.folder / S).write_bytes(STORY + raw(at(9, sent("nobody listed this"))))


def no_list(c: Sessions) -> None:
    (c.folder / ALLOWLIST).unlink()


def no_folder(c: Sessions) -> None:
    c.folder.rename(c.folder.with_name("aside"))


def other_format(c: Sessions) -> None:
    c.put((SAMPLES / "other-format.jsonl").read_bytes())


def no_session_id(c: Sessions) -> None:
    c.put(raw(at(0, line("session_meta", {"cwd": AURORA})), at(1, sent("whose?"))))


@pytest.mark.parametrize("how, why", [(gone, "unreadable"), (unlisted_bytes, "other_bytes"), (no_list, "no_allowlist"), (no_folder, "unreadable_folder"),
                                      (other_format, "unknown_format"), (no_session_id, "no session id")], ids=lambda x: getattr(x, "__name__", None))
def test_a_source_that_cannot_be_read_stops_and_goes_on_later(sessions, how, why):
    c = sessions()
    c.put(STORY)
    c.run()
    how(c)
    c.stops(why)
    assert c.entry()["down"]["day"] == DAY
    if how is no_folder:
        c.folder.with_name("aside").rename(c.folder)
    c.put(STORY + raw(at(9, sent("more"))))
    assert c.run() == {"new": 1, "same": 0, "refused": 0, "stuck": 1, "lost": 0} and "down" not in c.entry()


def test_what_a_branch_says_is_counted_and_its_copied_lines_are_not_ours(sessions):
    """Only #44 decides what a branch inherits. Until then the first line keeps its place, what it says about a branch is counted and not shown,
    and lines behind the first line of another session are named, not delivered as words of this one."""
    first = at(0, line("session_meta", {"id": "s-2", "cwd": AURORA, "forked_from_id": "s-1", "git": {"branch": "BRANCH-NAME"}}))
    c = sessions()
    c.put(raw(first, at(1, sent("mine")), at(2, meta(id_="s-1")), at(3, sent("copied")), at(4, turn()), at(5, sent("whose?"))))
    c.run()
    assert c.texts() == [(2, "mine")] and c.reasons() == ["other_session"] * 4
    (_, _, p), _ = c.versions()
    assert (p["session"], p["unmapped"]) == ("s-2", 2) and "BRANCH-NAME" not in json.dumps(p) and "s-1" not in json.dumps(p)


def test_damage_is_named_and_shows_no_content(sessions):
    c = sessions()
    c.put((SAMPLES / "unknown-events.jsonl").read_bytes())
    assert c.run() == {"new": 1, "same": 0, "refused": 0, "stuck": 7, "lost": 0}      # the last line has no line break and waits
    assert c.reasons() == ["unknown_event"] * 5 + ["not_json", "unknown_scope"]
    assert "UNKNOWN-" not in json.dumps(c.world.cursor(c.source))


# ───────────── sizes ─────────────

def test_large_results_images_and_texts_fit_the_limits(sessions):
    """A tool result and an image stay where they are: the record says how long their line is. A long text goes along as a file, whole."""
    big = 3 * MAX_PAYLOAD_BYTES
    texts = {"one byte each": "x" * big, "three bytes": "灯" * (big // 3), "six in JSON": "\x01" * big, "> " + "a line\n> " * (big // 9): None}
    long = [k if v is None else v for k, v in texts.items()]
    image = {"type": "input_image", "image_url": "data:image/png;base64," + "A" * big}
    data = raw(at(0, meta()), at(1, line("response_item", {"type": "function_call_output", "call_id": "c-1", "output": "RESULT" * (big // 6)})),
               at(2, line("response_item", {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "see"}, image]})),
               *[at(3 + n, sent(x)) for n, x in enumerate(long)], at(9, sent("after")))
    c = sessions()
    c.put(data)
    assert c.run() == {"new": 8, "same": 0, "refused": 0, "stuck": 0, "lost": 0}
    _, (_, _, result), (_, _, picture), *cut_ones, (_, _, after) = c.versions()
    assert result["at"]["length"] > big and result["unmapped"] == 1 and "text" not in result
    assert picture["at"]["length"] > big and (picture["text"], picture["unmapped"]) == ("see", 1) and after["text"] == "after"
    for (_, _, p), whole in zip(cut_ones, long, strict=True):
        assert payload_bytes(p) <= MAX_PAYLOAD_BYTES and p["cut"] == {"text": len(whole)} and whole.startswith(p["text"]) and len(p["text"]) == session_replay.KEEP
        assert c.wire.files[hashlib.sha256(whole.encode()).hexdigest()] == whole.encode()
    assert len(c.wire.files) == 4 and [a.status_code for _, a in c.wire.batches][-1] == 200
    assert not any(b"RESULT" in x or b"AAAA" in x for x in [*c.wire.files.values(), *(client_bytes(r) for r, _ in c.wire.batches)])


PASTE = "[Pasted Content 9 chars]"


@pytest.mark.parametrize("texts, kept, missing", [
    (("> quote", "灯" * 400_000), {"marks": 1, "parts": 2}, {}),                    # the text alone is too large
    (("> quote", PASTE * 20_000), {"parts": 2}, {"marks": 20_001}),                # so are the marks
    (("> quote", *["x"] * 60_000), {"marks": 1}, {"parts": 60_001}),               # so are the ranges of the parts
    ((PASTE * 20_000, *["x"] * 60_000), {}, {"marks": 20_000, "parts": 60_001}),
    ((PASTE * 9_000, "end"), {"marks": 9_000, "parts": 2}, {}),                    # only together they are too large
], ids=["both fit", "no marks", "no parts", "neither", "together"])
def test_marks_and_parts_of_a_long_text_are_there_or_named(sessions, texts, kept, missing):
    c, whole = sessions(), "\n".join(texts)
    c.put(raw(at(0, meta()), at(1, message(*texts)), at(2, message("> short", "text"))))
    assert c.run() == {"new": 3, "same": 0, "refused": 0, "stuck": 0, "lost": 0}
    _, (_, _, p), (_, _, short) = c.versions()
    assert payload_bytes(p) <= MAX_PAYLOAD_BYTES and p["text"] == whole[:session_replay.KEEP] and list(c.wire.files.values()) == [whole.encode()]
    assert {k: len(p[k]) for k in ("marks", "parts") if k in p} == kept and p["cut"] == {"text": len(whole), **missing}
    if "parts" in kept:                                                            # ranges of the whole text, that is of the file
        assert [whole[a:b] for a, b in p["parts"]] == list(texts)
    if "marks" in kept:
        assert {whole[m["start"]:m["end"]].strip() for m in p["marks"]} == {"> quote" if texts[0] == "> quote" else PASTE}
    assert (short["text"], len(short["marks"]), len(short["parts"]), "cut" in short) == ("> short\ntext", 1, 2, False)


def test_a_full_page_of_the_largest_payloads(sessions, monkeypatch):
    """The reason for PAGE: at their limit, 100 of them stay below the 64 MiB of one batch, before compression. So a batch that cannot be
    unpacked is never one with too many records. The server in memory gets the limit of the real one here, it has a smaller one."""
    room, parse = MAX_PAYLOAD_BYTES - 2000, ingest.parse_batch
    monkeypatch.setattr(ingest, "parse_batch", lambda raw, _limit, *more: parse(raw, 64 * 1024 * 1024, *more))
    c = sessions()
    c.put(raw(at(0, meta()), *[at(n, shown(f"{n:03}" + "x" * room)) for n in range(1, 100)]))
    assert c.run()["new"] == len(c.versions()) == 100 and not c.wire.files
    (only, _), = c.wire.batches
    assert client_bytes(only).count(b"\n") == 101 and len(client_bytes(only)) < 64 * 1024 * 1024


@pytest.mark.parametrize("only, stuck", [(None, 0), ("the file", 1)], ids=["the batch", "the file"])
def test_what_is_too_large_for_the_server_holds_up_nothing_else(sessions, only, stuck):
    """A server with smaller limits. The batch: again in halves, down to one record. One file: its line is named, the others arrive."""
    c = sessions()
    c.put(raw(at(0, meta()), at(1, sent("one")), at(2, sent("y" * (2 * MAX_PAYLOAD_BYTES))), at(3, sent("three"))))
    inner = c.wire.send

    def limited(request):
        too_large = "/blobs/sha256" in request.url.path if only else is_batch(request) and client_bytes(request).count(b"\n") > 2
        return httpx.Response(413, json={"detail": "too large"}) if too_large else inner(request)
    c.wire.send = limited
    receipt = c.run()
    assert (receipt["new"], receipt["stuck"]) == (4 - stuck, stuck)
    assert [(n, x[:3]) for n, x in c.texts()] == [(2, "one"), *[(3, "yyy")] * (not stuck), (4, "thr")]
    assert c.reasons() == ["a file is over the size limit"] * stuck and c.run()["new"] == 0


def limits(c: Sessions, batch: float = float("inf"), file: float = float("inf")) -> dict[str, float]:
    """The server takes no more bytes than this in one request. As in api.py: counted as they arrive, so a batch counts compressed, with its bookmark.
    The returned limits can be changed."""
    inner, most = c.wire.send, {"batches": batch, "blobs": file}

    def limited(request):
        too_large = request.method == "PUT" and len(request.content) > most[request.url.path.split("/")[2]]
        return httpx.Response(413, json={"detail": "too large"}) if too_large else inner(request)
    c.wire.send = limited
    return most


def han(n: int) -> str:
    """Text that hardly gets smaller: the first 80,000 characters are about 175 KB in a batch."""
    return "".join(random.Random(43).choices([chr(x) for x in range(0x4E00, 0x9FA5)], k=n))


@pytest.mark.parametrize("before, after", [(0, 0), (1, 1), (2, 0), (0, 2), (3, 4)])
def test_a_line_that_fits_in_no_batch_waits_for_the_server_and_is_not_passed(sessions, before, after):
    """The file of its text is accepted, so only the batch is too large. The lines before it arrive. It is not called refused: the place stays before it,
    each later run says so again, and as soon as the server takes more it arrives, once, with the lines behind it."""
    c, clean = sessions(), sessions("clean")
    whole, small = han(200_000), [at(2 + n, sent(f"small {n}")) for n in range(before + after)]
    data = TWO + raw(*small[:before], at(20, sent(whole)), *small[before:])
    c.put(TWO)
    c.run()
    c.put(data)
    most, reached = limits(c, batch=131_072), len(TWO + raw(*small[:before]))
    for _ in range(3):
        with pytest.raises(UploadError) as e:
            c.run()
        assert (e.value.status, e.value.blob) == (413, None)
        assert c.place()["offset"] == reached and c.entry()["stuck"] == {} and [t for _, t in c.texts()] == ["one", *[f"small {n}" for n in range(before)]]
    assert c.wire.files == {hashlib.sha256(whole.encode()).hexdigest(): whole.encode()} and len(whole.encode()) == 600_000
    most["batches"] = float("inf")
    assert c.run() == {"new": 1 + after, "same": 0, "refused": 0, "stuck": 0, "lost": 0} and c.place()["offset"] == len(data)
    clean.put(data)
    clean.run()
    assert c.texts() == clean.texts() and c.state()[1] == clean.state()[1] and c.run()["new"] == 0 and c.texts() == clean.texts()


def test_a_file_that_is_too_large_is_named_and_a_batch_that_is_too_large_is_not(sessions):
    """Both in one page. Whatever request the run breaks at, the end is the same: the line whose file was refused is named and the others arrive once."""
    larger, smaller, broken = han(180_000), han(175_000), 0
    for fault, error in ((never_sent, httpx.ConnectError), (answer_lost, httpx.ReadError)):
        for k in range(99):
            c, own, requests = sessions(f"{fault.__name__}-{k}"), chr(0x4E00 + broken), iter(range(99))      # files of its own: the ledger is the same for all
            data = TWO + raw(at(2, sent(own + larger)), at(3, sent("three")), at(4, sent(own + smaller)), at(5, sent("five")))
            ends = list(itertools.accumulate(map(len, data.splitlines(keepends=True))))
            named = {f"byte {ends[1]}": f"a file is over the size limit (since {DAY})"}
            c.put(TWO)
            c.run()
            c.put(data)
            most = limits(c, batch=131_072, file=530_000)
            c.wire.when, c.wire.fault = lambda _: next(requests) == k, fault(c.world, c)
            with pytest.raises((error, UploadError)):
                c.run()
            assert c.place()["offset"] in ends[1:4], k
            done, c.wire.when = c.wire.when, None                                  # still there: the run needs fewer requests
            with pytest.raises(UploadError) as e:
                c.run()
            assert (e.value.status, e.value.blob, c.place()["offset"], c.entry()["stuck"]) == (413, None, ends[3], named), k      # behind "three"
            most["batches"] = float("inf")
            assert c.run()["new"] == 2 and c.run()["new"] == 0 and c.place()["offset"] == len(data) and c.entry()["stuck"] == named
            assert [n for n, _ in c.texts()] == [2, 4, 5, 6], k
            if done:
                break
            broken += 1
    assert broken > 20


def test_a_line_that_cannot_be_accepted_is_named_and_the_others_arrive(sessions):
    """The server refuses the time of one. The other has a name that is too long for a payload, and only a text can be cut."""
    c = sessions()
    c.put(raw(at(0, meta()), at(1, sent("one")), {**sent("never"), "timestamp": "0001-01-01T00:00:00+00:00"}, at(3, sent("three")),
              at(4, line("response_item", {"type": "function_call", "name": "n" * MAX_PAYLOAD_BYTES, "call_id": "c-1"})), at(5, sent("five"))))
    assert c.run() == {"new": 4, "same": 0, "refused": 0, "stuck": 2, "lost": 0}
    assert c.texts() == [(2, "one"), (4, "three"), (6, "five")] and {"t_event_ms" in x or x for x in c.reasons()} == {True, "payload over 512 KiB"}


def test_what_stays_after_an_erasure_shows_no_content(sessions):
    """The ids and the bookmark: only names of files, times, numbers, reasons and fingerprints. That of the text depends on the token."""
    c, other = sessions("a"), sessions("b", "device-b")
    for x in (c, other):
        x.put(STORY)
        x.run()
    assert {x.rpartition(":")[2] for x, _, _ in c.versions()} == {f"{T + s * 1000}.{n}" for s, n in ((0, 0), (1, 0), (1, 1), (2, 0), (3, 0), (5, 0), (6, 0), (7, 0), (8, 0))}
    assert set(c.entry()) == {"offset", "token", "before", "ids", "stuck"}
    assert c.entry()["before"] != other.entry()["before"] and c.entry()["ids"] == other.entry()["ids"]
