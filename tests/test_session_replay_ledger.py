"""The tests of tests/test_session_replay.py against the real service and a test database (LOCAL_HELPER_TEST_DSN), and the queries a reader has.

Only `world` is another one, that of tests/test_collector_faults_ledger.py."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from test_collector_contract import rows
from test_session_replay import *  # noqa: F403  the tests and what they need, except `world`
from test_session_replay import ALONE, AURORA, BOREALIS, DAY, TWO, S, T, at, han, line, message, meta, raw, sent, turn

import test_collector_faults_ledger as service
from collectors.streams import Pending
from local_helper.client import UploadError

world = service.world       # after the import above, which brings the one in memory

DAY_S = 86_400


def on(day: int) -> str:
    """The start of a day, counted from the day of T."""
    return (datetime.fromtimestamp(T / 1000, timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=day)).isoformat()


def test_a_reader_finds_a_project_and_a_day(env, sessions):
    """`/v1/records` gives the lines of a day, each with its project. `/v1/search` finds the messages of a project by a word of its folder.
    A message without a usable time is on no day: it is found without a period, and says that its time is unknown."""
    c, both = sessions(), (AURORA, BOREALIS)
    c.put(raw(at(0, meta()), at(1, sent("green lamp")), at(2, turn(BOREALIS)), at(3, sent("blue lamp")), at(DAY_S, sent("blue lamp again")), at(DAY_S + 1, turn()),
              at(DAY_S + 2, sent("green lamp again")), line("event_msg", {"type": "user_message", "message": "lamp at no time"}, None)), projects=both)
    assert c.run(projects=both)["new"] == 8
    env.project()

    def listed(**period) -> list[tuple[int, str]]:
        found = env.r.get("/v1/records", source=c.source, kind="session.submitted", order="asc", **period)["records"]
        return [(r["payload"]["at"]["line"], r["payload"]["project"]) for r in found]

    def found(q: str, **period) -> set[str]:
        answer = env.r.get("/v1/search", q=q, source=c.source, mode="keyword", **period)
        assert answer["keyword"] == {"behind": 0, "failed": 0}
        return {next(r["payload"]["text"] for r in rows(env, c.source) if r["seq"] == hit["seq"]) for hit in answer["results"]}
    first, second = {"from": on(0), "to": on(1)}, {"from": on(1), "to": on(2)}
    assert listed(**first) == [(2, AURORA), (4, BOREALIS)] and listed(**second) == [(5, BOREALIS), (7, AURORA)]
    assert found("aurora", **first) == {"green lamp"} and found("aurora", **second) == {"green lamp again"}
    assert found("borealis") == {"blue lamp", "blue lamp again"} and found("borealis lamp", **second) == {"blue lamp again"}
    assert found("aurora") == {"green lamp", "green lamp again", "lamp at no time"}
    untimed = next(r for r in rows(env, c.source) if r["payload"].get("text") == "lamp at no time")
    assert (untimed["t_event"], untimed["payload"]["time_from"], untimed["tz_offset_min"]) == (0, "unknown", None)


def test_the_file_of_a_long_text_can_be_read_back(env, sessions):
    c, parts = sessions(), ("> quote", "灯" * 400_000)
    text = "\n".join(parts)
    c.put(raw(at(0, meta()), at(1, message(*parts))))
    c.run()
    seq = next(r["seq"] for r in rows(env, c.source) if r["payload"].get("cut"))
    record = env.r.get(f"/v1/records/{seq}")
    payload, (blob,) = record["payload"], record["blobs"]
    assert payload["cut"] == {"text": len(text)} and [text[a:b] for a, b in payload["parts"]] == list(parts)
    assert [(m["kind"], text[m["start"]:m["end"]].strip()) for m in payload["marks"]] == [("quote", "> quote")]
    assert (blob["role"], blob["mime"], blob["byte_size"]) == ("text", "text/plain", len(text.encode()))
    assert env.http.get(f"/v1/blobs/sha256:{blob['sha256']}", headers=env.r.headers).content == text.encode()
    assert c.entry(S)["stuck"] == {}


def test_the_service_refuses_a_batch_and_then_a_file(env, sessions):
    """Both answers are 413 and come from the service itself, with its limits lowered for this test. The batch: its file was taken, and the line waits.
    The file: the line is named, and the next one arrives."""
    settings, c = env.http.app.state.settings, sessions()
    usual = {name: getattr(settings, name) for name in ("max_batch_bytes", "max_blob_bytes")}
    whole, other = han(200_000), "x" + han(200_000)
    c.put(TWO)
    c.run()
    try:
        object.__setattr__(settings, "max_batch_bytes", 131_072)                   # the settings are frozen; this instance belongs to the tests
        data = TWO + raw(at(2, sent(whole)), at(3, sent("three")))
        c.put(data)
        for _ in range(2):
            with pytest.raises(UploadError) as e:
                c.run()
            assert (e.value.status, e.value.blob, c.place()["offset"], c.entry()["stuck"], c.texts()) == (413, None, len(TWO), {}, [(2, "one")])
        (sha,) = c.wire.files
        assert c.wire.files[sha] == whole.encode() and env.w.exchange([c.source])["sources"][c.source]["cursor"][S]["offset"] == len(TWO)
        object.__setattr__(settings, "max_batch_bytes", usual["max_batch_bytes"])
        assert c.run() == {"new": 2, "same": 0, "refused": 0, "stuck": 0, "lost": 0} and c.run()["new"] == 0 and c.place()["offset"] == len(data)

        object.__setattr__(settings, "max_blob_bytes", 600_000)                    # one byte less than the next file
        c.put(data + raw(at(4, sent(other)), at(5, sent("five"))))
        assert c.run() == {"new": 1, "same": 0, "refused": 0, "stuck": 1, "lost": 0}
        assert c.entry()["stuck"] == {f"byte {len(data)}": f"a file is over the size limit (since {DAY})"} and [n for n, _ in c.texts()] == [2, 3, 4, 6]
    finally:
        for name, value in usual.items():
            object.__setattr__(settings, name, value)


def test_a_reader_sees_the_first_text_after_a_change_was_taken_back(env, sessions):
    """`/v1/records` gives the current version. It is the one of a clean import, with the place of each line."""
    def told(c) -> list[tuple]:
        found = env.r.get("/v1/records", source=c.source, kind="session.submitted", order="asc")["records"]
        return [(r["payload"]["text"], r["payload"]["at"]["line"], r["payload"]["at"]["offset"]) for r in found]
    clean = sessions("clean")
    clean.put(ALONE)
    clean.run()
    assert [(text, line) for text, line, _ in told(clean)] == [("one", 2), ("two", 3), ("three", 5)]
    for n, new in enumerate((b'"2wo"', b'"two and more"')):
        c = sessions(f"changed-{n}")
        for data in (ALONE, ALONE.replace(b'"two"', new), ALONE, ALONE):
            c.put(data)
            if data == ALONE:
                c.run()
            else:
                c.stops("看不出", error=Pending)
            assert told(c) == told(clean) and len(rows(env, c.source)) == 4
