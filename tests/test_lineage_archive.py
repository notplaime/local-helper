"""What an output was made from (local_helper/lineage.py), against PostgreSQL: the queries, what the workers record, and the scoped views.

What the module concludes from the rows is tested without a database in tests/test_lineage.py. All data is synthetic, every model is a fake in this process."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone

import psycopg
import pytest
import testdb
from conftest import email_record, make_eml, note
from psycopg.types.json import Jsonb
from test_screen_descriptions import QWEN, SCREEN, Clock, FakeModel, run, video, worker
from test_screen_summaries import VOICE, bj, said, transcribe_all
from test_voice import FakeAsr, sha

from local_helper import authorization, lineage, query
from local_helper.lineage import Affected, Gap, affected, earlier, pieces, trace
from local_helper.projections import errand, summary, touch
from local_helper.projections.describe import DESCRIPTION
from local_helper.projections.registry import REGISTRY
from local_helper.projections.screen import SEGMENT, bucket_of
from local_helper.projections.summary import DAY, HOUR
from local_helper.projections.voice import TRANSCRIPT
from local_helper.secretary import FACT, HABIT, INBOX, MESSAGE, PROACTIVE, REMINDER, SERVER, SOURCE as SECRETARY, consent, ledger

NOTES, MAIL = "iphone:notes", "mail:me@example.com"


def key(*t: int) -> str:
    return datetime(*t, tzinfo=timezone.utc).isoformat()


FIRST, FIRST_DAY = (SCREEN, HOUR, key(2026, 12, 8, 15)), (SCREEN, DAY, key(2026, 12, 7, 16))           # local 12-08 23:00, and local 12-08
OTHER, OTHER_DAY = (SCREEN, HOUR, key(2026, 12, 8, 16)), (SCREEN, DAY, key(2026, 12, 8, 16))           # local 12-09 00:00, and local 12-09


def seqs(env, ext_id: str) -> list[int]:
    return env.scalar("SELECT array_agg(seq ORDER BY seq) FROM records WHERE ext_id = %s", ext_id)


def look(env, ask, *scope):
    """One read. scope: (sources that may be read, sources whose model output may be read)."""
    with env.pool.connection() as conn, conn.transaction():
        if scope:
            authorization.enter(conn, *scope)
        return ask(conn)


def summaries(docs) -> set:
    return {d for d in docs if d[1] in (HOUR, DAY)}


@pytest.fixture()
def two(env):
    """An hour written from the screen and the phone, an hour of another day from the screen alone, and both days. Returns the frames, the memo, and how to go on."""
    asr = FakeAsr()
    frames = [bj(env, "2026-12-08T15:10:00", "Claude", "Claude", "改签航班 CA938"), bj(env, "2026-12-08T16:05:00", "Mail", "收件箱", "账单")]
    env.w.upload([*frames, said(env, asr, "a", "2026-12-08T15:30:00", ["周五交水电费"])])
    env.project()
    transcribe_all(env, asr)
    clock = Clock("2026-12-09T16:05:00")
    model = FakeModel(clock, loaded=QWEN)
    w = worker(env, model, clock)
    run(env, w)
    [f1], [f2], [memo] = seqs(env, frames[0]["ext_id"]), seqs(env, frames[1]["ext_id"]), seqs(env, "a")

    def again():
        transcribe_all(env, asr)
        run(env, w)
    return f1, f2, memo, asr, again, [f["ext_id"] for f in frames]


def test_a_changed_memo_reaches_its_hour_and_day_and_nothing_else(env, two):
    f1, f2, memo, asr, again, _ = two
    got = look(env, lambda c: trace(c, [FIRST, FIRST_DAY, OTHER, OTHER_DAY]))
    assert {d: [i.seq for i in x.inputs] for d, x in got.items()} == {FIRST: [f1, memo], FIRST_DAY: [f1, memo], OTHER: [f2], OTHER_DAY: [f2]}
    assert all(x.complete for x in got.values())
    assert got[FIRST].sources == {SCREEN, VOICE} and got[FIRST].within({SCREEN, VOICE}) and not got[FIRST].within({SCREEN})
    assert got[FIRST].inputs[1].files == (env.scalar("SELECT audio_sha256 FROM voice_transcripts"),)

    env.w.upload([said(env, asr, "a", "2026-12-08T15:30:00", ["改成去银行办卡"], captured="2026-12-08T15:40:00")])
    old, new = seqs(env, "a")
    assert old == memo and look(env, lambda c: earlier(c, [new])) == [old]
    hit = look(env, lambda c: affected(c, [old]))
    assert summaries(hit.made_from) == {FIRST, FIRST_DAY} and (VOICE, TRANSCRIPT, "a") in hit.made_from and not hit.unresolved
    assert SEGMENT not in {d[1] for d in hit.made_from} and DESCRIPTION not in {d[1] for d in hit.made_from}
    assert "screen_summaries" in hit.behind and not hit.settled       # the projectors have not seen the new version yet
    assert summaries(look(env, lambda c: affected(c, [f2])).made_from) == {OTHER, OTHER_DAY}

    env.project()
    again()
    assert look(env, lambda c: affected(c, [old])) == Affected()      # everything made from the old version is gone
    assert [i.seq for i in look(env, lambda c: trace(c, [FIRST]))[FIRST].inputs] == [f1, new]


def test_a_summary_from_before_the_upgrade_is_unknown(env, two):
    f1, f2, memo, *_ = two
    with env.pool.connection() as conn:
        conn.execute("UPDATE screen_summaries SET inputs = NULL")
    x = look(env, lambda c: trace(c, [FIRST]))[FIRST]
    assert x.inputs == () and {g.why for g in x.gaps} == {lineage.NOT_RECORDED} and not x.within({SCREEN, VOICE})
    hit = look(env, lambda c: affected(c, [memo]))
    assert set(hit.unresolved) == {FIRST, FIRST_DAY} and not summaries(hit.made_from) and not hit.settled


def put(conn, inputs: dict) -> None:
    assert conn.execute("UPDATE screen_summaries SET inputs = %s WHERE level = 'hour' AND t_start = %s", (Jsonb(inputs), FIRST[2])).rowcount == 1


def recorded(conn) -> dict:
    return conn.execute("SELECT inputs FROM screen_summaries WHERE level = 'hour' AND t_start = %s", (FIRST[2],)).fetchone()["inputs"]


def without(x: dict, memo: int) -> dict:
    """The memo taken out of every field that lists records or files. What is left holds together, and memo_prompt still says that there was one."""
    return {**x, "seqs": [n for n in x["seqs"] if n != memo], **{k: [e for e in x[k] if e[0] != memo] for k in ("files", "cut")}}


def instead(x: dict, memo: int, other: list) -> dict:
    """Another record (its number, and a file that it has) in every place that names the memo. It has the right shape, does not contradict itself, and the file is there."""
    n, _ = other
    return {**x, "seqs": sorted(n if s == memo else s for s in x["seqs"]), "files": sorted(other if e[0] == memo else e for e in x["files"]), "memo_prompt": [x["memo_prompt"][0], [n]]}


def with_file(conn, ext_id: str) -> list:
    return list(conn.execute("SELECT r.seq, b.sha256 FROM records r JOIN record_blobs b ON b.record_seq = r.seq WHERE r.ext_id = %s", (ext_id,)).fetchone().values())


@pytest.mark.parametrize("damage", [
    lambda x, memo, _: {**x, "seqs": [n for n in x["seqs"] if n != memo]},              # files still names it
    lambda x, memo, _: without(x, memo),
    lambda x, memo, _: {**without(x, memo), "memo_prompt": [x["memo_prompt"][0], []]},
    lambda x, memo, _: {**x, "seqs": []},
    lambda x, memo, _: {},
    lambda x, memo, _: {"at": x["at"]},
    lambda x, memo, _: {**x, "at": "then"},
    lambda x, memo, _: {**x, "files": [None]},
    lambda x, memo, _: {**x, "cut": [[memo]]},
    lambda x, memo, _: {**x, "images": [{}]},
    lambda x, memo, _: {**x, "gaps": ["unknown"]},
    lambda x, memo, _: {**x, "cut": [[memo, [[-1, 1]]]]},
    lambda x, memo, _: {**x, "cut": [[memo, [[2, 1]]]]},
    lambda x, memo, _: {**x, "cut": [[memo, [[0, 1]]], [memo, []]]},
    lambda x, memo, _: {**x, "seqs": [*x["seqs"], 2**63]},
    lambda x, memo, _: {**x, "files": [e for e in x["files"] if e[0] != memo]},
    instead,
    lambda x, memo, _: {k: v for k, v in x.items() if k != "memo_prompt"},
    lambda x, memo, _: {**x, "memo_prompt": ["", [memo]]},
    lambda x, memo, _: {**x, "left_out": [memo]},
    lambda x, memo, other: {**instead(x, memo, other), "seqs": sorted([*x["seqs"], other[0]]), "files": sorted([*x["files"], other])},
], ids=["the memo is missing", "the memo is only named next to its prompt", "a prompt for memos and no memo", "no record at all", "empty", "only the time", "a time that is none",
        "a file that is none", "a cut without its place", "an empty picture", "a gap of no kind", "a part before the text", "a part that ends before it begins",
        "a part and nothing of one memo", "a number no record has", "the recording of the memo is missing",
        "a frame in place of the memo", "a memo, and no prompt for memos", "a prompt for memos without its version", "a memo among the frames left out of the prompt",
        "the prompt names a frame next to the memo"])
def test_a_summary_whose_inputs_do_not_hold_together_is_unknown(env, two, damage):
    """Damage to one stored hour, not something the program writes."""
    f1, f2, memo, *_, frames = two
    rest = [FIRST_DAY, OTHER, OTHER_DAY]
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        whole, hit, other = trace(conn, [FIRST, *rest]), affected(conn, [memo]), affected(conn, [f2])
        assert all(x.complete for x in whole.values()) and summaries(hit.made_from) == {FIRST, FIRST_DAY} and hit.settled        # the same rows, undamaged
        written = recorded(conn)
        put(conn, written)                                            # put back the same way as the damage below, and nothing changes
        assert trace(conn, [FIRST, *rest]) == whole and affected(conn, [memo]) == hit and written["memo_prompt"] == [summary.MEMO_VERSION, [memo]]
        assert {p.table: p.lineage for p in pieces(conn, [FIRST])} == {"search_docs": whole[FIRST], "chunks": whole[FIRST]}

        put(conn, damage(written, memo, with_file(conn, frames[1])))
        got, now = trace(conn, [FIRST, *rest]), affected(conn, [memo])
        assert {p.table: p.lineage for p in pieces(conn, [FIRST])} == {"search_docs": got[FIRST], "chunks": got[FIRST]}
        assert got[FIRST].inputs == () and {g.why for g in got[FIRST].gaps} == {lineage.NOT_RECORDED}
        assert not got[FIRST].within({SCREEN}) and not got[FIRST].within({SCREEN, VOICE})
        assert list(now.unresolved) == [FIRST] and set(now.made_from) == set(hit.made_from) - {FIRST} and not now.settled
        assert {d: got[d] for d in rest} == {d: whole[d] for d in rest} and affected(conn, [f2]).made_from == other.made_from   # nothing else changed

        _, row = summary.request(conn, summary._day(conn, date(2026, 12, 8)), "m")         # and the day, written again from that hour
        assert row["inputs"]["gaps"] == [summary.SUMMED] and summary.store(conn, {**row, "summary": "…", "done": [], "open": [], "timeline": []})
        x = trace(conn, [FIRST_DAY])[FIRST_DAY]
        assert not x.complete and memo not in [i.seq for i in x.inputs] and set(affected(conn, [memo]).unresolved) == {FIRST, FIRST_DAY}

        authorization.enter(conn, {SCREEN}, {SCREEN})                 # who may not see the memo is not told of a damaged hour, nor that there is one
        assert trace(conn, [FIRST])[FIRST].gaps == (Gap(lineage.NO_OUTPUT, known=True),) and affected(conn, [memo]) == Affected()
        assert trace(conn, [OTHER])[OTHER] == whole[OTHER]


def test_a_summary_names_only_what_it_can_have_been_written_from(env, two):
    """Real records with their real files: a mail of that hour, and a memo that began in another. In place of the memo, or besides."""
    f1, f2, memo, asr, *_ = two
    mail, blobs = email_record(env.w, make_eml("账单", "周五交水电费"), source=MAIL, t="2026-12-08T15:20:00")
    env.w.upload([mail], blobs)
    env.w.upload([said(env, asr, "b", "2026-12-08T17:30:00", ["买牛奶"])])
    env.project()
    docs, every = [FIRST, OTHER], {SCREEN, VOICE, MAIL}
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        whole, written = trace(conn, docs), recorded(conn)
        assert all(x.complete for x in whole.values())
        for other in (with_file(conn, mail["ext_id"]), with_file(conn, "b")):
            for damaged in (instead(written, memo, other), {**written, "seqs": sorted([*written["seqs"], other[0]])},
                            {**written, "seqs": sorted([*written["seqs"], other[0]]), "files": sorted([*written["files"], other])}):
                put(conn, damaged)
                got = trace(conn, docs)
                assert got[FIRST].inputs == () and {g.why for g in got[FIRST].gaps} == {lineage.NOT_RECORDED} and not got[FIRST].within(every) and got[OTHER] == whole[OTHER]
                assert FIRST in affected(conn, [memo]).unresolved and FIRST not in affected(conn, [other[0]]).made_from
                _, row = summary.request(conn, summary._day(conn, date(2026, 12, 8)), "m")
                assert row["inputs"]["gaps"] == [summary.SUMMED] and row["inputs"]["seqs"] == [f1]
        put(conn, written)
        _, row = summary.request(conn, summary._day(conn, date(2026, 12, 8)), "m")
        assert trace(conn, docs) == whole and row["inputs"]["gaps"] == [] and row["inputs"]["seqs"] == sorted([f1, memo])
        put(conn, instead(written, memo, with_file(conn, mail["ext_id"])))
        authorization.enter(conn, {SCREEN, VOICE}, {SCREEN, VOICE})       # who sees the hour and not the mail learns that something is missing, not what
        got = trace(conn, docs)
        assert got[FIRST].gaps == (Gap(lineage.HIDDEN, known=True),) and MAIL not in repr(got) and not got[FIRST].within(every) and got[OTHER] == whole[OTHER]


@pytest.mark.parametrize("spans", [None, [], [[0, 1]], [[0, 2], [3, 6]]], ids=["all of it", "nothing of it", "its first character", "two parts"])
def test_the_part_of_a_memo_that_was_given_goes_on_to_the_day(env, two, spans):
    """The control for the damage above: the same hour with a part that its memo can have, and the day written again from it."""
    f1, f2, memo, *_ = two
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        other = trace(conn, [OTHER, OTHER_DAY])
        put(conn, {**recorded(conn), "cut": [] if spans is None else [[memo, spans]]})
        _, row = summary.request(conn, summary._day(conn, date(2026, 12, 8)), "m")
        assert row["inputs"]["gaps"] == [] and summary.store(conn, {**row, "summary": "…", "done": [], "open": [], "timeline": []})
        want = [(f1, None), (memo, None if spans is None else tuple(map(tuple, spans)))]
        assert all(x.complete and [(i.seq, i.spans) for i in x.inputs] == want for x in trace(conn, [FIRST, FIRST_DAY]).values())
        assert summaries(affected(conn, [memo]).made_from) == {FIRST, FIRST_DAY} and trace(conn, [OTHER, OTHER_DAY]) == other


def rewritten(conn, hour: str) -> tuple[str, dict, dict]:
    """This hour of 2026-12-08 and then its day, written again from what the tables say now, as the worker does. What the model is given for the hour, and the inputs of both."""
    [period] = summary._hours(conn, [datetime.fromisoformat(hour)])
    text, row = summary.request(conn, period, "m")
    assert summary.store(conn, {**row, "summary": "…", "blocks": [], "entities": []})
    _, day = summary.request(conn, summary._day(conn, date(2026, 12, 8)), "m")
    assert summary.store(conn, {**day, "summary": "…", "done": [], "open": [], "timeline": []})
    return text, row["inputs"], day["inputs"]


@pytest.mark.parametrize(("changed", "phone"), [
    ("source_id = 'ipad:voice'", VOICE), ("ext_id = 'b'", VOICE), ("source_id = 'ipad:voice', ext_id = 'b'", "ipad:voice"),
    ("record_seq = (SELECT seq FROM records WHERE ext_id = 'b')", VOICE), ("record_seq = (SELECT seq FROM records WHERE ext_id = 'b')", "ipad:voice"),
], ids=["another source", "another name", "the name of the other memo", "the number of another memo", "the number of a memo from another phone"])
def test_an_hour_takes_only_the_transcript_of_the_memo_it_names(env, two, changed, phone):
    """Another memo has the same time and the same recording, so neither tells whose words the row holds. The hour took them for those of the number alone, and was whole."""
    f1, f2, memo, asr, *_ = two
    twin = {**said(env, asr, "b", "2026-12-08T15:30:00", []), "source": phone}
    twin["blobs"][0]["sha256"] = env.scalar("SELECT audio_sha256 FROM voice_transcripts WHERE ext_id = 'a'")
    env.w.upload([twin])
    env.project()
    [other], docs, every = seqs(env, "b"), [FIRST, FIRST_DAY], {SCREEN, VOICE, phone}
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        rest = trace(conn, [OTHER, OTHER_DAY])
        text, hour, day = rewritten(conn, FIRST[2])                       # the control: the same rows, undamaged
        assert "周五交水电费" in text and hour["gaps"] == day["gaps"] == [] and hour["seqs"] == day["seqs"] == sorted([f1, memo])
        assert all(x.within({SCREEN, VOICE}) for x in trace(conn, docs).values()) and set(docs) <= set(affected(conn, [memo]).made_from)

        conn.execute("DELETE FROM voice_transcripts WHERE ext_id = 'b'")                  # one row for each record
        row = conn.execute(f"UPDATE voice_transcripts SET {changed} WHERE ext_id = 'a' RETURNING source_id, ext_id").fetchone()
        text, hour, day = rewritten(conn, FIRST[2])
        assert "周五交水电费" not in text and "memo_prompt" not in hour and hour["seqs"] == day["seqs"] == [f1] and hour["gaps"] == day["gaps"] == [summary.SUMMED]
        assert unknown(conn, (row["source_id"], TRANSCRIPT, row["ext_id"]))               # what the transcript says for itself is judged as before
        for scope in ((), (every, every)):
            with conn.transaction(force_rollback=True):
                if scope:
                    authorization.enter(conn, *scope)
                got = trace(conn, [*docs, OTHER, OTHER_DAY])
                assert all([i.seq for i in got[d].inputs] == [f1] and {g.why for g in got[d].gaps} == {lineage.NOT_RECORDED} and not got[d].within(every) for d in docs)
                assert {d: got[d] for d in rest} == rest
                for n in (memo, other):                               # either can be the one whose words these are
                    hit = affected(conn, [n])
                    assert set(docs) <= set(hit.unresolved) and not set(docs) & set(hit.made_from) and not hit.settled
        authorization.enter(conn, {SCREEN}, {SCREEN})                 # who may not see the memos learns of neither
        got = trace(conn, [*docs, OTHER])
        assert all(got[d].gaps == (Gap(lineage.NO_OUTPUT, known=True),) for d in docs) and got[OTHER] == rest[OTHER] and affected(conn, [memo, other]) == Affected()


def test_a_text_written_again_by_the_older_program_is_unknown(env, two):
    """After a return to the program before 037 it writes a text again, with the time, and leaves the column it does not know as it was."""
    f1, f2, memo, *_ = two
    docs = [FIRST, OTHER, (SCREEN, DESCRIPTION, env.scalar("SELECT ext_id FROM records WHERE seq = %s", f1))]
    assert all(x.complete for x in look(env, lambda c: trace(c, docs)).values())
    with env.pool.connection() as conn:
        conn.execute("UPDATE screen_summaries SET summary = '别的', summarized_at = clock_timestamp() WHERE t_start = %s AND level = 'hour'", (FIRST[2],))
        conn.execute("UPDATE screen_descriptions SET what = '别的', described_at = clock_timestamp() WHERE ext_id = %s", (docs[2][2],))
    got = look(env, lambda c: trace(c, docs))
    assert [got[d].complete for d in docs] == [False, True, False] and got[FIRST].inputs == ()
    assert FIRST in look(env, lambda c: affected(c, [memo])).unresolved


def test_reads_and_rewrites_go_on_when_one_connection_changes_what_it_may_see(env, two):
    """The same prepared queries, first on the tables, then on the views, and back. With a column less in the view, SELECT * failed here:
    cached plan must not change result type."""
    f1, f2, memo, *_ = two
    docs, now = [FIRST, FIRST_DAY, OTHER, OTHER_DAY], datetime(2026, 12, 9, 16, 5, tzinfo=timezone.utc)
    start = datetime.fromisoformat(FIRST[2])

    def read(conn):
        return (summary.due(conn, now), summary.to_retry(conn, "hour"), summary.to_retry(conn, "day"), summary.unwritten(conn, None, None, None, None),
                summary.docs(conn.cursor(), SCREEN, bucket_of(start)), query.list_summaries(conn), summary._hours(conn, [start]),
                [p.progress(conn) for p in REGISTRY if p.name in ("screen_descriptions", "screen_summaries")], trace(conn, docs), affected(conn, [f1, memo]), pieces(conn, docs))
    both = {SCREEN, VOICE}
    with psycopg.connect(testdb.DSN, row_factory=psycopg.rows.dict_row) as conn:
        conn.prepare_threshold = 0                                    # prepared at once, not after five times
        for n in range(3):
            got = {}
            for name, scope in (("all", None), ("both", (both, both)), ("one", ({SCREEN}, {SCREEN})), ("no model output", (both, set())), ("again", None), ("both again", (both, both))):
                with conn.transaction():
                    if scope:
                        authorization.enter(conn, *scope)
                    got[name] = read(conn)
                    assert "at" not in [k for r in got[name][5] for k in r] and "'inputs'" not in repr(got[name][:7])        # no reader is handed what a model was given
            assert got["all"] == got["again"] and got["both"] == got["both again"] and got["both"][8] == got["all"][8]
            assert not got["one"][8][FIRST].complete and got["one"][8][OTHER].complete and not any(x.complete for x in got["no model output"][8].values())
            with conn.transaction():                                  # and written again on the same connection
                [period] = summary._hours(conn, [start])
                _, row = summary.request(conn, period, "m")
                assert summary.store(conn, {**row, "summary": f"第 {n} 次", "blocks": [], "entities": []})
            with conn.transaction():
                x = trace(conn, [FIRST])[FIRST]
                assert x.complete and [i.seq for i in x.inputs] == [f1, memo] and conn.execute(summary._HOURS_OF, ("2026-12-08",)).fetchone()["summary"] == f"第 {n} 次"
    assert all(env.r.status()["projections"] for _ in range(7))


def test_a_row_of_an_index_that_is_behind_does_not_get_the_sources_of_the_new_text(env, two):
    f1, *_ = two
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        touch(conn, ["search"], SCREEN, bucket_of(datetime.fromisoformat(FIRST[2])))
        got = {(p.table, p.lineage.doc): p.lineage for p in pieces(conn, [FIRST, OTHER])}
    assert got["search_docs", FIRST].gaps == (Gap(lineage.STALE),) and [i.seq for i in got["search_docs", FIRST].inputs] == [f1]
    assert got["chunks", FIRST].complete and got["search_docs", OTHER].complete


def test_the_record_a_day_is_found_by_is_not_what_it_was_made_from(env):
    """The first hour had only a memo, and its summary failed. The second was written from a frame. The rows of the day name the memo, because its first hour begins there."""
    asr = FakeAsr()
    frame = bj(env, "2026-12-08T09:05:00", "Mail", "收件箱", "账单")
    env.w.upload([said(env, asr, "a", "2026-12-08T08:30:00", ["周五交水电费"]), frame])
    env.project()
    transcribe_all(env, asr)
    clock = Clock("2026-12-08T16:05:00")
    model = FakeModel(clock, loaded=QWEN)
    model.answers["2026-12-08 16:00–17:00"] = '{"summary": "断在半截'
    run(env, worker(env, model, clock))
    [memo], [f] = seqs(env, "a"), seqs(env, frame["ext_id"])
    day, hour, both = (VOICE, DAY, key(2026, 12, 7, 16)), (SCREEN, HOUR, key(2026, 12, 8, 9)), {SCREEN, VOICE}
    assert env.scalar("SELECT count(*) FROM screen_summaries WHERE level = 'hour' AND seq = %s AND summary IS NULL", memo) == 1
    assert {env.scalar(f"SELECT record_seq FROM {t} WHERE kind = %s", DAY) for t in ("search_docs", "chunks")} == {memo}
    for scope in ((), (both, both)):
        x = look(env, lambda c: trace(c, [day]), *scope)[day]
        assert x.complete and [i.seq for i in x.inputs] == [f] and {p.table: p.lineage for p in look(env, lambda c: pieces(c, [day]), *scope)} == {"search_docs": x, "chunks": x}
        hit = look(env, lambda c: affected(c, [memo]), *scope)
        assert (VOICE, TRANSCRIPT, "a") in hit.made_from and not summaries(hit.made_from) and hit.settled
        assert summaries(look(env, lambda c: affected(c, [f]), *scope).made_from) == {day, hour}
    assert look(env, lambda c: affected(c, [memo]), {SCREEN}, {SCREEN}) == Affected()
    assert summaries(look(env, lambda c: affected(c, [f]), {SCREEN}, {SCREEN}).made_from) == {hour}       # the day is out of sight

    with env.pool.connection() as conn, conn.transaction(force_rollback=True):       # the index can still hold a day from when the first hour had not failed
        touch(conn, ["search"], VOICE, bucket_of(datetime.fromisoformat(day[2])))
        got = {p.table: p.lineage for p in pieces(conn, [day])}
        assert got["chunks"].complete and got["search_docs"].inputs == () and got["search_docs"].gaps == (Gap(lineage.STALE),)
        hit = affected(conn, [memo])
        assert day not in hit.made_from and hit.unresolved == {day: (Gap(lineage.STALE),)} and not hit.settled
        assert summaries(affected(conn, [f]).made_from) == {day, hour}

    env.w.upload([said(env, asr, "a", "2026-12-08T08:30:00", ["改成去银行办卡"], captured="2026-12-08T08:40:00")])
    old, new = seqs(env, "a")
    hit = look(env, lambda c: affected(c, earlier(c, [new])))
    assert old == memo and day not in hit.made_from and day not in hit.unresolved and "screen_summaries" in hit.behind


def test_a_recording_that_is_gone_from_its_record_is_missed(env, two):
    f1, f2, memo, *_ = two
    docs = [(VOICE, TRANSCRIPT, "a"), FIRST, FIRST_DAY, OTHER]
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        assert all(x.complete for x in trace(conn, docs).values())
        conn.execute("DELETE FROM record_blobs WHERE record_seq = %s", (memo,))
        got = trace(conn, docs)
    assert [got[d].gaps for d in docs] == [(Gap(lineage.FILE, known=True),)] * 3 + [()]


def test_a_reminder_does_not_name_what_the_caller_may_not_see(env, two):
    """It came from a memo, and from an hour written from the screen and that memo."""
    f1, f2, memo, *_ = two
    with env.pool.connection() as conn, conn.transaction():
        seen = {"memo": {consent.Memo(VOICE, "a")}, "hour": {consent.Used(HOUR, f1, FIRST[2], memo)}, "other": {consent.Used(HOUR, f2, OTHER[2], memo)}}
        ledger.append(conn, env.ctx.blobs, SERVER, [ledger.record(REMINDER, k, {"text": k, "seen": consent.pack(v)}, ledger.now_ms()) for k, v in seen.items()], 1 << 20)
    a, b, c = docs = [(SECRETARY, REMINDER, k) for k in seen]
    ask = lambda conn: (trace(conn, docs), affected(conn, [f1]), affected(conn, [memo]))      # noqa: E731
    every = {SECRETARY, SCREEN, VOICE}
    got, f, m = look(env, ask)
    assert got[a].complete and [i.seq for i in got[a].inputs] == [memo] and {g.why for g in got[b].gaps} == {lineage.USED} and b in f.unresolved and a in m.made_from
    assert look(env, lambda c: trace(c, docs), every, every) == got

    got, f, m = look(env, ask, {SECRETARY, SCREEN}, {SECRETARY, SCREEN})
    assert got[a].gaps == (Gap(lineage.HIDDEN, known=True),) and got[b].gaps == (Gap(lineage.HIDDEN),) and {g.why for g in got[c].gaps} == {lineage.USED}
    assert VOICE not in repr(got) and f.unresolved[b] == (Gap(lineage.HIDDEN),) and a not in f.unresolved and m == Affected()
    got, *_ = look(env, ask, {SECRETARY}, {SECRETARY})
    assert all(x.gaps[0].why == lineage.HIDDEN and x.inputs == () for x in got.values()) and SCREEN not in repr(got) and "2026" not in repr(got)
    got, *_ = look(env, ask, every, {SECRETARY})                      # the records may be read, that there is a summary of them may not
    assert got[a].complete and got[b].gaps == got[c].gaps == (Gap(lineage.HIDDEN),)


def test_a_scoped_lookup_answers_only_what_the_caller_may_see(env, two):
    f1, f2, memo, *_ = two
    every = lambda c: (trace(c, [FIRST, FIRST_DAY, OTHER]), affected(c, [f1, memo]))      # noqa: E731
    both = {SCREEN, VOICE}
    assert look(env, every, both, both) == look(env, every)

    seen, hit = look(env, every, {SCREEN}, {SCREEN})
    assert [g.why for g in seen[FIRST].gaps] == [lineage.NO_OUTPUT] and seen[OTHER].complete
    assert {d[0] for d in hit.made_from} == {SCREEN} and not summaries(hit.made_from) and not hit.unresolved
    assert look(env, lambda c: affected(c, [memo]), {SCREEN}, {SCREEN}) == look(env, lambda c: affected(c, [10**9]), {SCREEN}, {SCREEN}) == Affected()
    seen, hit = look(env, every, both, set())                         # the records may be read, what a model wrote from them may not
    assert not any(x.complete for x in seen.values()) and {d[1] for d in hit.made_from} <= {SEGMENT, "voice.memo"}
    assert look(env, lambda c: affected(c, [f1, memo]), set(), set()) == Affected()
    assert env.scalar("SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public_visible' AND column_name = 'inputs'") == 0


def test_every_row_in_the_indexes_can_be_traced(env, two):
    f1, f2, memo, *_ = two
    with env.pool.connection() as conn:
        docs = [tuple(r.values()) for r in conn.execute("SELECT source_id, kind, ext_id FROM search_docs UNION SELECT source_id, kind, ext_id FROM chunks")]
        got = pieces(conn, docs)
    assert {SEGMENT, DESCRIPTION, HOUR, DAY, TRANSCRIPT} <= {p.lineage.doc[1] for p in got} and {p.table for p in got} == {"search_docs", "chunks"}
    assert all(p.lineage.complete and p.span for p in got), [p for p in got if not p.lineage.complete]
    hour = [p for p in got if p.lineage.doc == FIRST]
    assert {p.table for p in hour} == {"search_docs", "chunks"} and all([i.seq for i in p.lineage.inputs] == [f1, memo] for p in hour)
    with env.pool.connection() as conn:
        conn.execute("UPDATE search_docs SET body = body || '。' WHERE kind = %s AND ext_id = %s", (HOUR, FIRST[2]))
        old = {p.table: p.lineage for p in pieces(conn, [FIRST])}
    assert old["chunks"].complete and [g.why for g in old["search_docs"].gaps] == [lineage.STALE] and [i.seq for i in old["search_docs"].inputs] == [f1]


@pytest.fixture()
def filmed(env):
    """A frame whose picture is in a video file, its description, and its hour. Returns the two records, the two documents, and the file."""
    frame = bj(env, "2026-12-08T13:00:00", "Preview", "图", "一张图", None)
    env.w.upload([frame])
    mp4 = video(env, [("2026-12-08T13:00:00", "red")])
    env.w.upload([mp4])
    env.project()
    clock = Clock("2026-12-08T14:30:00")
    run(env, worker(env, FakeModel(clock, loaded=QWEN), clock))
    [f], [v] = seqs(env, frame["ext_id"]), seqs(env, mp4["ext_id"])
    return f, v, (SCREEN, DESCRIPTION, frame["ext_id"]), (SCREEN, HOUR, key(2026, 12, 8, 13)), sha(mp4)


def test_a_description_names_its_video_file(env, filmed):
    f, v, doc, hour, file = filmed
    got = look(env, lambda c: trace(c, [doc, hour]))
    assert got[doc].complete and [i.seq for i in got[doc].inputs] == [f, v] == [i.seq for i in got[hour].inputs]
    assert got[doc].images == ({"seq": f, "sha256": file, "frame": 0, "video": v},)
    assert set(look(env, lambda c: affected(c, [v])).made_from) == {doc, hour}
    # Without the video record, which files still names; with a picture that is none; without any record; and with a picture of the video record, or of no record, in both columns
    for damaged in ("jsonb_set(inputs, '{seqs}', to_jsonb(frame_seqs))", "jsonb_set(inputs, '{images}', '[{}]')", "NULL",
                    *(f"jsonb_set(inputs, '{{images,0,seq}}', '{n}'), image_seqs = '{{{n}}}'" for n in (v, 10**9))):
        with env.pool.connection() as conn, conn.transaction(force_rollback=True):
            conn.execute(f"UPDATE screen_descriptions SET inputs = {damaged}")
            hit, x = affected(conn, [v]), trace(conn, [doc])[doc]
            _, *written = rewritten(conn, hour[2])
            parents = {hour, (SCREEN, DAY, key(2026, 12, 7, 16))}
            assert parents <= set(affected(conn, [v]).unresolved) and not any(y.complete for y in trace(conn, parents).values())
        assert hit.made_from == (hour,) and [g.why for g in hit.unresolved[doc]] == [lineage.NOT_RECORDED] and [i.seq for i in x.inputs] == [f] and x.images == ()
        assert all(x["gaps"] == [summary.DESCRIBED] and x["seqs"] == [f] for x in written)          # the hour and the day, if they were written again now


def test_what_is_left_in_a_failed_description_is_not_given_to_the_model(env, filmed):
    """Details without a text, which the program never writes. The hour was given them and did not say so, and the video record they came from did not lead to it."""
    f, v, doc, hour, _ = filmed
    docs, marker = [hour, (SCREEN, DAY, key(2026, 12, 7, 16))], "details = '{from-image-3}'"
    for damaged, given, inputs, gaps in ((f"what = NULL, {marker}", False, [f], [summary.DESCRIBED]), (f"what = NULL, {marker}, inputs = NULL", False, [f], [summary.DESCRIBED]),
                                         ("what = NULL, details = NULL", False, [f], []), ("what = NULL, details = '{}'", False, [f], []), (marker, True, [f, v], [])):
        with env.pool.connection() as conn, conn.transaction(force_rollback=True):
            assert conn.execute(f"UPDATE screen_descriptions SET {damaged} WHERE ext_id = %s", (doc[2],)).rowcount == 1
            text, *written = rewritten(conn, hour[2])
            assert ("from-image-3" in text) is given and all(x["seqs"] == inputs and x["gaps"] == gaps for x in written)
            got, hit = trace(conn, docs), affected(conn, [v])
            assert all(x.within({SCREEN}) is (not gaps) and [i.seq for i in x.inputs] == inputs for x in got.values())
            assert set(docs) & set(hit.made_from) == (set(docs) if given else set()) and set(docs) & set(hit.unresolved) == (set(docs) if gaps else set())


@pytest.mark.parametrize("back", [0, 200, 3000])
def test_a_video_record_counts_at_the_time_of_its_frames(env, back):
    """Two frames, each in a file of its own. The collector dates the file of the second some minutes back, and that of the first to the time of the second.
    With inputs the files are known. Without them, as before 037, the frames each file holds still tell which texts it can have been used for."""
    frames = [bj(env, f"2026-12-08T{h}:00:00", "Preview", "图", text, None) for h, text in (("10", "一张图"), ("13", "另一张图"))]
    env.w.upload(frames)
    films = [video(env, [(f"2026-12-08T{h}:00:00", color)]) for h, color in (("10", "red"), ("13", "blue"))]
    assert [f["payload"]["frames"][0]["ext_id"] for f in films] == [f["ext_id"] for f in frames]
    at = films[1]["t_event_ms"]
    films[0].update(t_event_ms=at, t_event_end_ms=at)
    films[1].update(t_event_ms=at - back * 60_000, t_event_end_ms=at - back * 60_000)
    env.w.upload(films)
    env.project()
    clock = Clock("2026-12-08T16:05:00")
    run(env, worker(env, FakeModel(clock, loaded=QWEN), clock))
    day, made = (SCREEN, DAY, key(2026, 12, 7, 16)), {}
    for frame, film, h in zip(frames, films, (10, 13)):
        [f], [v] = seqs(env, frame["ext_id"]), seqs(env, film["ext_id"])
        made[v] = (SCREEN, DESCRIPTION, frame["ext_id"]), (SCREEN, HOUR, key(2026, 12, 8, h)), day
        assert [i.seq for i in look(env, lambda c: trace(c, made[v][:1]))[made[v][0]].inputs] == [f, v]
        assert look(env, lambda c: affected(c, [v])).made_from == tuple(sorted(made[v]))
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        conn.execute("UPDATE screen_descriptions SET inputs = NULL")
        conn.execute("UPDATE screen_summaries SET inputs = NULL")
        for v, docs in made.items():
            hit = affected(conn, [v])
            assert set(hit.unresolved) == set(docs) and hit.made_from == () and not hit.settled
            got = trace(conn, docs)
            assert all({g.why for g in x.gaps} == {lineage.NOT_RECORDED} and v not in [i.seq for i in x.inputs] and not x.within({SCREEN}) for x in got.values())


def test_an_earlier_frame_whose_text_was_left_out_is_an_input(env):
    """Two visits to one window. The second shows a line of the first again, and the model is only given the new one."""
    frames = [bj(env, "2026-12-08T13:00:00", "Mail", "收件箱", "账单到期"), bj(env, "2026-12-08T13:20:00", "Mail", "收件箱", "账单到期\n改签成功"),
              bj(env, "2026-12-08T13:40:00", "Notes", "清单", "买牛奶")]
    env.w.upload(frames)
    env.project()
    clock = Clock("2026-12-08T13:55:00")
    run(env, worker(env, FakeModel(clock, loaded=QWEN), clock))
    a, b, c = (seqs(env, x["ext_id"]) for x in frames)
    docs = [(SCREEN, DESCRIPTION, x["ext_id"]) for x in frames]
    got = look(env, lambda conn: trace(conn, docs))
    assert [[(i.seq, i.spans) for i in got[d].inputs] for d in docs] == [[(a[0], None)], [(a[0], ()), (b[0], ((5, 9),))], [(c[0], None)]]
    assert all(x.complete for x in got.values()) and set(docs) & set(look(env, lambda conn: affected(conn, a)).made_from) == set(docs[:2])


def unknown(conn, doc) -> bool:
    x = trace(conn, [doc])[doc]
    return x.inputs == () and {g.why for g in x.gaps} == {lineage.NOT_RECORDED} and not x.within({SCREEN, VOICE, NOTES, MAIL})


def test_a_row_that_names_a_record_it_cannot_have_been_made_from_proves_nothing(env, two):
    """A segment and its description are cut from the frames of one screen, a transcript is of the memo it is named after, a row of an index holds the record it is named after.
    Without the rows of the indexes, which name the right record on their own, only the lineage of the document says what it can have been made from."""
    f1, f2, memo, *_, frames = two
    env.w.upload([note("n1", "买牛奶"), note("n2", "周五交报告")])
    env.project()
    [n1], [n2] = seqs(env, "n1"), seqs(env, "n2")
    segment, described = ((SCREEN, kind, frames[0]) for kind in (SEGMENT, DESCRIPTION))
    transcript, first, second = (VOICE, TRANSCRIPT, "a"), (NOTES, "note", "n1"), (NOTES, "note", "n2")
    others = [(SCREEN, SEGMENT, frames[1]), (SCREEN, DESCRIPTION, frames[1]), OTHER, second]
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        whole = trace(conn, [segment, described, transcript, first, *others])
        assert all(x.complete for x in whole.values()) and affected(conn, [memo]).settled
        assert {segment, described} <= set(affected(conn, [f1]).made_from) and transcript in affected(conn, [memo]).made_from
        for table, doc in (("screen_segments", segment), ("screen_descriptions", described)):
            for wrong in ([], [f1, memo], [memo], [f1, f2], [f2], [f1, f1], [f1, 10**9]):
                with conn.transaction(force_rollback=True):
                    assert conn.execute(f"UPDATE {table} SET frame_seqs = %s::bigint[] WHERE ext_id = %s", (wrong, doc[2])).rowcount == 1
                    assert unknown(conn, doc) and trace(conn, others) == {d: whole[d] for d in others}
                    assert doc in affected(conn, [f1]).made_from      # its row in the index does name the first frame
                    conn.execute("DELETE FROM search_docs WHERE kind = %s", (doc[1],))
                    conn.execute("DELETE FROM chunks WHERE kind = %s", (doc[1],))
                    of_frame, of_memo, of_other = (affected(conn, [n]) for n in (f1, memo, f2))
                    assert doc in of_frame.unresolved and doc not in of_frame.made_from and not of_frame.settled
                    assert doc not in {*of_memo.made_from, *of_memo.unresolved} and of_memo.settled
                    assert doc not in {*of_other.made_from, *of_other.unresolved}         # a frame of another hour is none of its own, whatever the row says

        with conn.transaction(force_rollback=True):                   # the recording is attached to the wrong record as well, so the file does not tell
            conn.execute("INSERT INTO record_blobs (record_seq, sha256) SELECT %s, audio_sha256 FROM voice_transcripts WHERE ext_id = 'a'", (n1,))
            assert conn.execute("UPDATE voice_transcripts SET record_seq = %s WHERE ext_id = 'a'", (n1,)).rowcount == 1
            assert unknown(conn, transcript) and transcript not in {*affected(conn, [n1]).made_from, *affected(conn, [n1]).unresolved}
            conn.execute("DELETE FROM search_docs WHERE kind = %s", (TRANSCRIPT,))
            conn.execute("DELETE FROM chunks WHERE kind = %s", (TRANSCRIPT,))
            assert transcript in affected(conn, [memo]).unresolved and trace(conn, [FIRST])[FIRST].complete

        with conn.transaction(force_rollback=True):
            conn.execute("UPDATE search_docs SET record_seq = %s WHERE ext_id = 'n1'", (memo,))
            got = {p.table: p.lineage for p in pieces(conn, [first])}
            assert got["search_docs"].inputs == () and [g.why for g in got["search_docs"].gaps] == [lineage.NOT_RECORDED] and got["chunks"].complete
            assert first not in affected(conn, [memo]).made_from and first in affected(conn, [n1]).made_from
            conn.execute("DELETE FROM chunks WHERE ext_id = 'n1'")
            assert unknown(conn, first) and first in affected(conn, [n1]).unresolved and affected(conn, [n2]).made_from == (second,)
        assert trace(conn, [segment, described, transcript, first, *others]) == whole


@pytest.mark.parametrize("table", ["screen_segments", "screen_descriptions"])
@pytest.mark.parametrize("wrong", [lambda a, b: [a, None], lambda a, b: [[a, b]]], ids=["an empty place", "one list inside another"])
def test_a_column_that_is_no_list_of_numbers_stops_nothing(env, two, table, wrong):
    """bigint[] holds both. Either interrupted every answer that touched the row, and a list inside another also the projector that takes such a description away."""
    f1, f2, memo, *_, frames = two
    kind = {"screen_segments": SEGMENT, "screen_descriptions": DESCRIPTION}[table]
    doc, others = (SCREEN, kind, frames[0]), [(SCREEN, SEGMENT, frames[1]), (SCREEN, DESCRIPTION, frames[1]), FIRST, FIRST_DAY, OTHER, OTHER_DAY]
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        whole = trace(conn, [doc, *others])
        assert all(x.complete for x in whole.values())
        assert conn.execute(f"UPDATE {table} SET frame_seqs = %s::bigint[] WHERE ext_id = %s", (wrong(f1, f2), frames[0])).rowcount == 1
        for scope in ((), ({SCREEN, VOICE}, {SCREEN, VOICE})):
            with conn.transaction(force_rollback=True):
                if scope:
                    authorization.enter(conn, *scope)
                assert unknown(conn, doc) and trace(conn, others) == {d: whole[d] for d in others}
                rows = pieces(conn, [doc, *others])
                assert {doc, FIRST, OTHER} <= {p.lineage.doc for p in rows} and all(p.lineage.complete is (p.lineage.doc != doc) for p in rows)
                hit = affected(conn, [f1])
                assert {FIRST, FIRST_DAY, doc} <= set(hit.made_from) and doc not in {*(a := affected(conn, [f2])).made_from, *a.unresolved} and affected(conn, [memo]).settled
        with conn.transaction(force_rollback=True):                   # without the rows of the indexes, which name the first frame on their own
            for index in ("search_docs", "chunks"):
                conn.execute(f"DELETE FROM {index} WHERE kind = %s", (kind,))
            hit = affected(conn, [f1])
            assert doc in hit.unresolved and doc not in hit.made_from and not hit.settled

        with conn.cursor() as cur:                                    # the projectors put the segment right, and take the description away
            for name in ("screen_segments", "screen_descriptions"):
                [p] = [p for p in REGISTRY if p.name == name]
                p._touched.add_bucket(SCREEN, bucket_of(datetime(2026, 12, 8, 15, 10, tzinfo=timezone.utc)))
                p.flush(cur)
        left = trace(conn, [(SCREEN, SEGMENT, frames[0]), (SCREEN, DESCRIPTION, frames[0]), *others])
        assert left.pop((SCREEN, SEGMENT, frames[0])).complete and {d: left[d] for d in others} == {d: whole[d] for d in others}
        assert left[SCREEN, DESCRIPTION, frames[0]].complete is (table == "screen_segments")


@pytest.mark.parametrize(("wrong", "tables", "named", "gaps"), [
    (lambda a, b: [a, None], ("screen_segments",), True, [summary.SUMMED]), (lambda a, b: [a, None], ("screen_descriptions",), True, []),
    (lambda a, b: [a, None], ("screen_segments", "screen_descriptions"), True, [summary.DESCRIBED, summary.SUMMED]),
    (lambda a, b: [[a, b]], ("screen_segments",), False, []), (lambda a, b: [[a, b]], ("screen_descriptions",), True, []),
], ids=["the segment", "its description", "both, and they still belong together", "a segment nobody finds", "a description nobody finds"])
def test_an_hour_written_again_next_to_a_row_that_cannot_be_read(env, two, wrong, tables, named, gaps):
    """It stopped the hour. What is known goes in, with the first frame, by which the segment is found. The rest can be any record of its time. A description that no longer belongs to the segment, and a
    segment without a first frame, are not in the text of the hour (summary._SEGMENTS), so nothing is missing from what it was written from."""
    f1, f2, memo, *_, frames = two
    with env.pool.connection() as conn, conn.transaction(force_rollback=True):
        for table in tables:
            assert conn.execute(f"UPDATE {table} SET frame_seqs = %s::bigint[] WHERE ext_id = %s", (wrong(f1, f2), frames[0])).rowcount == 1
        [period] = summary._hours(conn, [datetime.fromisoformat(FIRST[2])])
        text, row = summary.request(conn, period, "m")
        assert row["inputs"]["seqs"] == ([f1, memo] if named else [memo]) and row["inputs"]["gaps"] == gaps and ("｜Claude｜" in text) is named
        if gaps:
            assert summary.store(conn, {**row, "summary": "…", "blocks": [], "entities": []})
            x = trace(conn, [FIRST, OTHER])
            assert [i.seq for i in x[FIRST].inputs] == [f1, memo] and {g.why for g in x[FIRST].gaps} == {lineage.NOT_RECORDED} and x[OTHER].complete
            assert all(FIRST in affected(conn, [n]).made_from for n in (f1, memo)) and FIRST in affected(conn, [f2]).unresolved      # a segment can go on into the next hour


def test_fragments_vectors_and_events_name_one_version(env):
    text = "".join(chr(0x4E00 + i * 7 % 5000) for i in range(9000))
    ld = {"@context": "http://schema.org", "@type": "FlightReservation", "reservationNumber": "ABC123", "underName": {"@type": "Person", "name": "ZHANG SAN"},
          "reservationFor": {"@type": "Flight", "flightNumber": "38", "airline": {"@type": "Airline", "name": "British Airways", "iataCode": "BA"},
                             "departureAirport": {"@type": "Airport", "name": "London Heathrow", "iataCode": "LHR"}, "departureTime": "2027-01-20T16:30:00+00:00",
                             "arrivalAirport": {"@type": "Airport", "iataCode": "PEK"}, "arrivalTime": "2027-01-21T09:40:00+08:00"}}
    html = f'<html><head><script type="application/ld+json">{json.dumps(ld)}</script></head><body><p>Thanks for booking</p></body></html>'
    mail, blobs = email_record(env.w, make_eml("Booking confirmation", "Thanks for booking", html=html), source=MAIL)
    env.w.upload([note("n1", text), note("n2", "别的一条")])
    env.w.upload([mail], blobs)
    env.project()
    [n1], [n2], [m] = seqs(env, "n1"), seqs(env, "n2"), seqs(env, mail["ext_id"])
    with env.pool.connection() as conn:
        rows = {(r["tab"], r["part"]): r["text"] for r in conn.execute("SELECT 'search_docs' AS tab, seg AS part, body AS text FROM search_docs WHERE ext_id = 'n1'"
                                                                       " UNION ALL SELECT 'chunks', ordinal, text FROM chunks WHERE ext_id = 'n1'")}
        got = pieces(conn, [(NOTES, "note", "n1")])
        [event] = [p for p in pieces(conn, [(MAIL, "email", mail["ext_id"])]) if p.table == "events"]
        cached = {r["text_sha256"] for r in conn.execute("SELECT text_sha256 FROM embed_cache")}
    assert {(p.table, p.part): text[slice(*p.span)] for p in got} == rows and len(rows) > 5
    assert all([i.seq for i in p.lineage.inputs] == [n1] and p.lineage.complete for p in got) and {p.text_sha256 for p in got if p.table == "chunks"} <= cached
    assert [i.seq for i in event.lineage.inputs] == [m] and event.lineage.inputs[0].files == (sha(mail),) and event.made_by.startswith("events_jsonld@")
    assert look(env, lambda c: affected(c, [n1])) == Affected(made_from=((NOTES, "note", "n1"),))
    assert look(env, lambda c: affected(c, [m])).made_from == ((MAIL, "email", mail["ext_id"]),)


def test_the_characters_of_a_vector_are_counted_without_the_white_space_around_the_text(env):
    """The projector strips the text before it cuts it for vectors, and not for full text. So the same three characters lie at another place."""
    text = "\n  abc"
    env.w.upload([note("n1", text)])
    env.project()
    rows = {"search_docs": env.scalar("SELECT body FROM search_docs WHERE ext_id = 'n1'"), "chunks": env.scalar("SELECT text FROM chunks WHERE ext_id = 'n1'")}
    got = {p.table: p.span for p in look(env, lambda c: pieces(c, [(NOTES, "note", "n1")]))}
    assert rows == {"search_docs": text, "chunks": "abc"} and got == {"search_docs": (0, 6), "chunks": (0, 3)}
    assert text[slice(*got["search_docs"])] == rows["search_docs"] and text.strip()[slice(*got["chunks"])] == rows["chunks"] != text[slice(*got["chunks"])]


def test_a_remembered_fact_names_the_versions_it_used(env):
    env.w.upload([note("n1", "周五交报告"), note("n2", "买牛奶")])
    with env.pool.connection() as conn, conn.transaction():
        ledger.append(conn, env.ctx.blobs, SERVER, [ledger.record(MESSAGE, "msg-1", {
            "conversation_id": "c-1", "message_id": "msg-1", "turn": 1, "text": "记住周五交报告", "sent_ms": ledger.now_ms()}, ledger.now_ms())], 1 << 20)
    env.project()                                                     # chat_turns knows which message the turn was
    [n1], [n2], [said_] = seqs(env, "n1"), seqs(env, "n2"), seqs(env, "msg-1")
    with env.pool.connection() as conn, conn.transaction():
        t = conn.execute("SELECT t_event FROM records WHERE seq = %s", (n1,)).fetchone()["t_event"].isoformat()
        facts = {"known": {("c-1", 1), consent.Used("note", n1, t, said_)}, "open": {consent.UNCLEAR}}
        ledger.append(conn, env.ctx.blobs, SERVER, [ledger.record(FACT, k, {"line": k, "origin": {"by": "said", "conversation_id": "c-1", "turn": 1}, "status": "active",
                                                                            "seen": consent.pack(v)}, ledger.now_ms()) for k, v in facts.items()], 1 << 20)
    known, unclear = (SECRETARY, FACT, "known"), (SECRETARY, FACT, "open")
    x = look(env, lambda c: trace(c, [known]))[known]
    assert x.complete and [i.seq for i in x.inputs] == [n1, said_] and x.sources == {NOTES, SECRETARY}
    hit = look(env, lambda c: affected(c, [n1]))
    assert known in hit.made_from and list(hit.unresolved) == [unclear]
    assert known not in look(env, lambda c: affected(c, [n2])).made_from
    # He writes the fact himself. An index that has not read that yet still holds the first text, and that one came from the note.
    env.project()
    with env.pool.connection() as conn, conn.transaction():
        ledger.append(conn, env.ctx.blobs, SERVER, [ledger.record(FACT, "known", {"line": "known", "origin": {"by": "written"}, "status": "active",
                                                                                  "seen": consent.pack(set())}, ledger.now_ms())], 1 << 20)
        first = conn.execute("SELECT min(seq) AS n FROM records WHERE ext_id = 'known'").fetchone()["n"]
        conn.execute("DELETE FROM search_docs WHERE ext_id = 'known'")
        conn.execute("INSERT INTO search_docs (source_id, kind, ext_id, seg, record_seq, t_event, body, tokens) VALUES (%s, %s, 'known', 0, %s, now(), 'known', '')", (SECRETARY, FACT, first))
    old = lambda c: [p.lineage for p in pieces(c, [known]) if p.table == "search_docs"]      # noqa: E731
    assert look(env, lambda c: trace(c, [known]))[known].within({SECRETARY})
    [row] = look(env, old)
    assert row.complete and [i.seq for i in row.inputs] == [n1, said_, first] and known in look(env, lambda c: affected(c, [n1])).made_from
    [row] = look(env, old, {SECRETARY}, {SECRETARY})
    assert [i.seq for i in row.inputs] == [said_, first] and [g.why for g in row.gaps] == [lineage.HIDDEN] and not row.within({SECRETARY}) and NOTES not in repr(row)


def test_a_fact_with_a_source_out_of_sight(env):
    env.w.upload([note("n1", "周五交报告")])
    [n1] = seqs(env, "n1")
    with env.pool.connection() as conn, conn.transaction():
        t = conn.execute("SELECT t_event FROM records WHERE seq = %s", (n1,)).fetchone()["t_event"].isoformat()
        ledger.append(conn, env.ctx.blobs, SERVER, [ledger.record(FACT, "known", {"line": "known", "origin": {"by": "written"}, "status": "active",
                                                                                  "seen": consent.pack({consent.Used("note", n1, t, n1)})}, ledger.now_ms())], 1 << 20)
    known = SECRETARY, FACT, "known"
    hidden = look(env, lambda c: trace(c, [known]), {SECRETARY}, {SECRETARY})[known]
    assert hidden.inputs == () and [g.why for g in hidden.gaps] == [lineage.HIDDEN] and not hidden.within({SECRETARY}) and NOTES not in repr(hidden)


E1, E2, E3, E4, E5 = ((errand.SOURCE, errand.DOC, f"e{i}") for i in range(1, 6))


def test_an_errand_that_quotes_a_remembered_line_comes_from_that_line_too(env):
    """The first errand quotes the line and notes which version was given. The second quotes a page. The third quotes the line, and nothing says which version."""
    t, both = ledger.now_ms() - 60_000, {errand.SOURCE, SECRETARY}

    def put(*recs: dict) -> list[int]:
        with env.pool.connection() as conn, conn.transaction():
            return ledger.append(conn, env.ctx.blobs, SERVER, list(recs), 1 << 20)

    def fact(line: str, at: int) -> dict:
        return ledger.record(FACT, "f1", {"line": line, "created_ms": t, "origin": {"by": "written"}, "status": "active", "seen": consent.pack(set())}, at)

    def step(id: str, at: int, reads: list, cite: dict, basis: str = "about_me") -> dict:
        return ledger.record(errand.STEP, id, {"state": "done", "do": "fill", "cell": "基本信息|姓", "on": "姓", "value": "ZHANG", "basis": basis, "exact": True, "source": "f1",
                                               "cites": [cite], "why": None, "memory_reads": reads}, at, source=errand.SOURCE)
    quoted = {"id": "f1", "line": "ZHANG"}
    [f1] = put(fact("ZHANG", t))
    [s1, s2] = put(step("e1/t1", t + 1000, [["f1", t, t]], quoted), step("e2/t1", t + 1000, [], {"line": "姓"}, "page"))
    env.project()
    assert "ZHANG" in env.scalar("SELECT body FROM search_docs WHERE kind = %s AND ext_id = 'e1'", errand.DOC)
    with env.pool.connection() as conn:
        assert f1 in {s.seq for s in consent.errand_sources(conn, "e1") if isinstance(s, consent.Used)}

    def numbers(got: dict) -> dict:
        return {d[2]: [i.seq for i in x.inputs] for d, x in got.items()}
    for scope in ((), (both, both)):
        x, rows = look(env, lambda c: trace(c, [E1, E2]), *scope), look(env, lambda c: pieces(c, [E1, E2]), *scope)
        assert numbers(x) == {"e1": [f1, s1], "e2": [s2]} and x[E1].within(both) and not x[E1].within({errand.SOURCE}) and x[E2].within({errand.SOURCE})
        assert {p.lineage.doc for p in rows if p.table == "search_docs"} == {E1, E2} and all(p.span and p.lineage == x[p.lineage.doc] for p in rows)
        # The line itself is not in the answer: it is what changed, not something made from it. No index holds a remembered line (textview.text_of)
        assert look(env, lambda c: affected(c, [f1]), *scope) == Affected(made_from=(E1,))
    only = {errand.SOURCE}, {errand.SOURCE}
    x, rows = look(env, lambda c: trace(c, [E1, E2]), *only), look(env, lambda c: pieces(c, [E1, E2]), *only)
    assert x[E1].gaps == (Gap(lineage.HIDDEN),) and numbers(x) == {"e1": [s1], "e2": [s2]} and SECRETARY not in repr((x, rows)) and FACT not in repr((x, rows))
    assert not x[E1].within(both) and x[E2].within({errand.SOURCE}) and all(p.lineage == x[p.lineage.doc] for p in rows)
    assert look(env, lambda c: affected(c, [f1]), *only) == look(env, lambda c: affected(c, [10**9]), *only) == Affected()

    [other] = put(fact("LI", t + 2000))
    [again] = put(fact("ZHANG", t + 3000))
    [s3] = put(step("e3/t1", t + 4000, [], quoted))
    x = look(env, lambda c: trace(c, [E1, E3]))
    assert x[E1].complete and [(i.seq, i.superseded) for i in x[E1].inputs] == [(f1, True), (s1, False)]       # what the errand had then, not what the line says now
    assert numbers(x)["e3"] == [s3] and x[E3].gaps == (Gap(lineage.VERSION, (FACT,), SECRETARY, "f1"),) and not x[E3].within(both)
    with env.pool.connection() as conn:
        assert {s.seq for s in consent.errand_sources(conn, "e3") if isinstance(s, consent.Used)} == {f1, again}
    first, second = (look(env, lambda c: affected(c, [n])) for n in (f1, again))
    assert E1 in first.made_from and list(first.unresolved) == [E3] and E1 not in second.made_from and list(second.unresolved) == [E3] and E3 not in second.made_from
    assert E1 not in {*(hit := look(env, lambda c: affected(c, [other]))).made_from, *hit.unresolved}

    # The line of one version with the times of another names neither of them. The control has the line and the times of the last version
    [s4, s5] = put(*(step(f"{id}/t1", t + 5000, [], {**quoted, "created_ms": t, "changed_ms": t + at}) for id, at in (("e4", 2000), ("e5", 3000))))
    for scope in ((), (both, both)):
        x = look(env, lambda c: trace(c, [E4, E5]), *scope)
        assert numbers(x) == {"e4": [s4], "e5": [again, s5]} and x[E4].gaps == (Gap(lineage.LOST),) and not x[E4].within(both) and x[E5].within(both)
        first, changed, last = (look(env, lambda c: affected(c, [n]), *scope) for n in (f1, other, again))
        assert (first.made_from, changed.made_from, last.made_from) == ((E1,), (), (E5,))
        assert [list(a.unresolved) for a in (first, changed, last)] == [[E3, E4]] * 3        # the gap of E3 stands for the line in any version, that of E4 for any record
    assert [x.gaps for x in look(env, lambda c: trace(c, [E4, E5]), *only).values()] == [(Gap(lineage.HIDDEN),)] * 2


def test_a_step_quotes_only_what_the_ledger_had_before_it(env):
    """The second errand quotes the number of the record that is written next. A later step of the same errand does not make that possible."""
    env.w.upload([note("n1", "周五交报告")])
    [n1] = seqs(env, "n1")

    def step(id: str, cite: dict, basis: str = "found") -> dict:
        return ledger.record(errand.STEP, id, {"state": "done", "do": "fill", "cell": "基本信息|姓", "on": "姓", "value": "ZHANG", "basis": basis, "exact": True, "source": "f1",
                                               "cites": [cite], "why": None, "memory_reads": []}, ledger.now_ms(), source=errand.SOURCE)

    def found(seq: int) -> dict:
        return {"found": "mcp__local-helper__search", "seq": seq, "line": "ZHANG"}
    [s1] = remember(env, step("e1/t1", found(n1)))
    [s2, late] = remember(env, step("e2/t1", found(s1 + 2)), line_of("f1", "ZHANG"))
    assert late == s1 + 2                                             # the number that the step before it quotes
    for more in ([], [step("e2/t2", {"line": "姓"}, "page")]):
        s3 = remember(env, *more) if more else []
        env.project()
        x, rows = look(env, lambda c: trace(c, [E1, E2])), look(env, lambda c: pieces(c, [E1, E2]))
        assert [i.seq for i in x[E1].inputs] == [n1, s1] and x[E1].within({errand.SOURCE, NOTES})
        assert [i.seq for i in x[E2].inputs] == [s2, *s3] and x[E2].gaps == (Gap(lineage.UNCLEAR),) and not x[E2].within({errand.SOURCE, SECRETARY, NOTES})
        assert {p.lineage.doc for p in rows if p.table == "search_docs"} == {E1, E2} and all(p.lineage == x[p.lineage.doc] for p in rows)
        first, hit = (look(env, lambda c: affected(c, [n])) for n in (n1, late))
        assert E1 in first.made_from and E2 in first.unresolved and E2 not in {*first.made_from, *hit.made_from} and (E2 in hit.unresolved) is bool(more)


@pytest.mark.parametrize("kind", [FACT, HABIT, REMINDER, PROACTIVE])
def test_a_quoted_number_brings_what_that_record_came_from(env, kind):
    """The assistant remembered it from a note. The first errand quotes it by its number, and was thought to be made without the note. The second quotes the note itself."""
    env.w.upload([note("n1", "周五交报告"), note("n2", "买牛奶")])
    [n1], [n2] = seqs(env, "n1"), seqs(env, "n2")
    with env.pool.connection() as conn:
        t = conn.execute("SELECT t_event FROM records WHERE seq = %s", (n1,)).fetchone()["t_event"].isoformat()
    now, seen = ledger.now_ms(), consent.pack({consent.Used("note", n1, t, n1)})
    said_ = {"conversation_id": INBOX, "text": "synthetic", "seen": seen}
    payload = {REMINDER: {**said_, "due_ms": now, "tz": "Asia/Shanghai", "status": "active", "fired_ms": None, "origin": "asked"},
               PROACTIVE: {**said_, "message_id": "f1", "alert": "synthetic", "reason": "check"}}.get(kind, {**line_of("f1", "synthetic")["payload"], "seen": seen})
    [m] = remember(env, ledger.record(kind, "f1", payload, now))

    def step(id: str, seq: int) -> dict:
        x = step_of(id)
        x["payload"].update(basis="found", source="f1", cites=[{"found": "mcp__local-helper__search", "seq": seq, "line": "synthetic"}])
        return x
    unused = env.scalar("SELECT nextval(pg_get_serial_sequence('records', 'seq'))")       # given out, and no record came of it
    [s1, s2, s3] = remember(env, step("e1", m), step("e2", n1), step("e3", unused))
    env.project()
    both, every = {SECRETARY, errand.SOURCE}, {SECRETARY, errand.SOURCE, NOTES}
    ask = lambda c: (trace(c, [E1, E2, E3]), pieces(c, [E1, E2, E3]), affected(c, [n1]), affected(c, [n2]))      # noqa: E731
    for scope in ((), (every, every)):
        x, rows, hit, other = look(env, ask, *scope)
        assert [i.seq for i in x[E1].inputs] == [n1, m, s1] and x[E1].within(every) and not x[E1].within(both) and [i.seq for i in x[E2].inputs] == [n1, s2] and x[E2].within({errand.SOURCE, NOTES})
        assert {(p.table, p.lineage.doc) for p in rows} == {(t, d) for t in ("search_docs", "chunks") for d in (E1, E2, E3)} and all(p.span and p.lineage == x[p.lineage.doc] for p in rows)
        assert {E1, E2} <= set(hit.made_from) and list(hit.unresolved) == list(other.unresolved) == [E3] and E1 not in other.made_from and x[E3].gaps == (Gap(lineage.HIDDEN),)
        assert set(look(env, lambda c: affected(c, [m]), *scope).made_from) - {(SECRETARY, kind, "f1")} == {E1}        # a reminder or a message has a row of its own in the index
    x, rows, hit, _ = look(env, ask, both, both)                      # the note is out of sight
    assert [i.seq for i in x[E1].inputs] == [m, s1] and x[E1].gaps == (Gap(lineage.HIDDEN, known=True),) and not x[E1].within(both) and NOTES not in repr((x, rows))
    assert all(p.lineage == x[p.lineage.doc] for p in rows) and hit == Affected()
    x, rows, hit, _ = look(env, ask, {errand.SOURCE, NOTES}, {errand.SOURCE, NOTES})       # the memory is: the answer is that for a number without a record, and the note is not ruled out
    assert x[E1].gaps == x[E3].gaps == (Gap(lineage.HIDDEN),) and [i.seq for i in x[E1].inputs] == [s1] and SECRETARY not in repr((x, rows)) and kind not in repr((x, rows))
    assert E2 in hit.made_from and set(hit.unresolved) == {E1, E3} and not hit.settled


def test_a_box_that_does_not_quote_the_lines_it_lists_is_not_whole(env):
    """The first line was taken from a note, the second from nothing. For about_me the gate writes one citation for each id in source (errand/gate.py, numbered). With a
    citation or its id gone, the errand looked like one that used no such line, and the note was ruled out."""
    env.w.upload([note("n1", "周五交报告"), note("n2", "买牛奶")])
    [n1], [n2], now = seqs(env, "n1"), seqs(env, "n2"), ledger.now_ms()
    with env.pool.connection() as conn:
        t = conn.execute("SELECT t_event FROM records WHERE seq = %s", (n1,)).fetchone()["t_event"].isoformat()
    [f1, f2] = remember(env, *(ledger.record(FACT, i, {**line_of(i, "synthetic")["payload"], "created_ms": now, "seen": consent.pack(seen)}, now)
                               for i, seen in (("f1", {consent.Used("note", n1, t, n1)}), ("f2", set()))))
    first, second, bare, read = {"id": "f1", "line": "synthetic"}, {"id": "f2", "line": "synthetic"}, {"line": "synthetic"}, ["f2", now, now]
    boxes = {                                                         # basis, source, cites, memory_reads, and what is known besides the step
        "w1": ("about_me", "f1", [first], [], [n1, f1]), "w2": ("about_me", "f1 f2", [first, second], [read], [n1, f1, f2]), "w3": ("page", "synthetic", [bare], [], []),
        "s1": ("about_me", "f1", [bare], [], []), "s2": ("about_me", "f1", [], [], []), "s3": ("about_me", "f1", {}, [], []), "s4": ("about_me", "f1 f2", [second], [read], [f2])}

    def box(id: str, basis: str, source: str, cites, reads: list) -> dict:
        x = step_of(id)
        x["payload"].update(value="synthetic", basis=basis, source=source, cites=cites, memory_reads=reads)
        return x
    steps = dict(zip(boxes, remember(env, *(box(i, *x[:4]) for i, x in boxes.items()))))
    env.project()
    docs = {i: (errand.SOURCE, errand.DOC, i) for i in boxes}
    short, unclear = [docs[i] for i in boxes if i.startswith("s")], (Gap(lineage.UNCLEAR),)
    both, every = {SECRETARY, errand.SOURCE}, {SECRETARY, errand.SOURCE, NOTES}
    ask = lambda c: (trace(c, docs.values()), pieces(c, docs.values()), *(affected(c, [n]) for n in (n1, n2, f2)))      # noqa: E731
    for scope in ((), (every, every)):
        x, rows, of_note, of_other, of_second = look(env, ask, *scope)
        assert {i: [y.seq for y in x[d].inputs] for i, d in docs.items()} == {i: [*boxes[i][4], steps[i]] for i in boxes}
        assert {d: x[d].gaps for d in docs.values()} == {d: unclear if d in short else () for d in docs.values()}
        assert [i for i, d in docs.items() if x[d].within(every)] == ["w1", "w2", "w3"] and [i for i, d in docs.items() if x[d].within(both)] == ["w3"]
        assert {(p.table, p.lineage.doc) for p in rows} == {(t, d) for t in ("search_docs", "chunks") for d in docs.values()} and all(p.span and p.lineage == x[p.lineage.doc] for p in rows)
        assert {docs["w1"], docs["w2"]} <= set(of_note.made_from) and docs["w3"] not in of_note.made_from and not of_note.settled
        assert of_note.unresolved == of_other.unresolved == dict.fromkeys(short, unclear) and {docs["w2"], docs["s4"]} <= set(of_second.made_from)
    x, rows, of_note, *_ = look(env, ask, both, both)                 # the note is out of sight
    assert [i for i, d in docs.items() if x[d].within(both)] == ["w3"] and all(x[d].gaps == unclear for d in short) and x[docs["w1"]].gaps == (Gap(lineage.HIDDEN, known=True),)
    assert all(p.lineage == x[p.lineage.doc] for p in rows) and NOTES not in repr((x, rows)) and of_note == Affected()


def test_a_box_that_lists_no_line_is_not_borne_out_by_a_number(env):
    """Two say that they rest on remembered lines, name none, and quote a note by its number. The third says that the note was found, and that is enough."""
    env.w.upload([note("n1", "周五交报告"), note("n2", "买牛奶")])
    [n1], [n2], docs = seqs(env, "n1"), seqs(env, "n2"), [E1, E2, E3]

    def box(doc, basis: str, source: str) -> dict:
        x = step_of(doc[2])
        x["payload"].update(basis=basis, source=source, cites=[{"found": "mcp__local-helper__search", "seq": n1, "line": "synthetic"}])
        return x
    steps = remember(env, box(E1, "about_me", ""), box(E2, "habit", "、, "), box(E3, "found", ""))
    env.project()
    both = {errand.SOURCE, NOTES}
    for scope in ((), (both, both)):
        x, rows, hit, other = look(env, lambda c: (trace(c, docs), pieces(c, docs), affected(c, [n1]), affected(c, [n2])), *scope)
        assert [[i.seq for i in x[d].inputs] for d in docs] == [[n1, s] for s in steps] and [x[d].within(both) for d in docs] == [False, False, True]
        assert x[E1].gaps == x[E2].gaps == (Gap(lineage.UNCLEAR),) and set(docs) <= set(hit.made_from) and list(other.unresolved) == [E1, E2]
        assert {(p.table, p.lineage.doc) for p in rows} == {(t, d) for t in ("search_docs", "chunks") for d in docs} and all(p.span and p.lineage == x[p.lineage.doc] for p in rows)


def test_a_message_whose_sources_have_an_older_shape_is_unclear_and_the_others_are_not(env):
    """tests/test_secretary_why.py stores a message with seen=[]. One such row stopped every answer."""
    env.w.upload([note("n1", "周五交报告")])
    [n1] = seqs(env, "n1")
    old = {"conversation_id": INBOX, "text": "你的包裹到前台了。", "alert": "包裹", "reason": "check"}
    with env.pool.connection() as conn, conn.transaction():
        t = conn.execute("SELECT t_event FROM records WHERE seq = %s", (n1,)).fetchone()["t_event"].isoformat()
        ledger.append(conn, env.ctx.blobs, SERVER, [
            ledger.record(REMINDER, "good", {"text": "交报告", "seen": consent.pack({consent.Used("note", n1, t, n1)})}, ledger.now_ms()),
            *(ledger.record(PROACTIVE, i, {**old, "message_id": i, "seen": seen}, ledger.now_ms()) for i, seen in (("p1", []), ("p2", {})))], 1 << 20)
    good, *bad = docs = [(SECRETARY, REMINDER, "good"), (SECRETARY, PROACTIVE, "p1"), (SECRETARY, PROACTIVE, "p2")]
    for scope in ((), ({SECRETARY, NOTES}, {SECRETARY, NOTES})):
        x, hit = look(env, lambda c: (trace(c, docs), affected(c, [n1])), *scope)
        assert x[good].complete and [i.seq for i in x[good].inputs] == [n1] and all(x[d].gaps == (Gap(lineage.UNCLEAR),) and not x[d].within({SECRETARY, NOTES}) for d in bad)
        assert good in hit.made_from and hit.unresolved == dict.fromkeys(bad, (Gap(lineage.UNCLEAR),))


def remember(env, *recs: dict) -> list[int]:
    with env.pool.connection() as conn, conn.transaction():
        return ledger.append(conn, env.ctx.blobs, SERVER, list(recs), 1 << 20)


def line_of(id: str, text: str) -> dict:
    return ledger.record(FACT, id, {"line": text, "created_ms": ledger.now_ms(), "origin": {"by": "written"}, "status": "active", "seen": consent.pack(set())}, ledger.now_ms())


def test_a_memory_that_contradicts_the_ledger_proves_nothing_and_stops_nothing(env):
    """Values that JSON can hold and the assistant never wrote, each in a message of its own, asked about together with a line and a reminder that are as they should be.
    The first two passed for messages made from that line alone. The days and the turn stopped the whole answer, the turn inside PostgreSQL."""
    env.w.upload([note("n1", "周五交报告")])
    [n1], nothing = seqs(env, "n1"), consent.pack(set())
    with env.pool.connection() as conn:
        t = conn.execute("SELECT t_event FROM records WHERE seq = %s", (n1,)).fetchone()["t_event"].isoformat()
    [a] = remember(env, line_of("alone", "ZHANG"))
    unused = env.scalar("SELECT nextval(pg_get_serial_sequence('records', 'seq'))")        # given out, and no record came of it, as after a batch that was cut off

    def using(kind: str, seq: int, at: str = "2026-12-08T12:05:00+00:00") -> dict:
        return {**nothing, "used": [{"kind": kind, "seq": seq, "t": at, "since": 1796810404000}]}
    seen = {"another kind": using("mail.message", a), "a kind nobody knows": using("mystery", a), "the first day": using(DAY, a, "0001-01-01T00:00:00+00:00"),
            "the last day": using(DAY, a, "9999-12-31T23:59:59+00:00"), "a turn": {**nothing, "turns": [["main", 3333333333333333]]}, "the next turn": {**nothing, "turns": [["main", 2**31]]},
            "a number": using("note", 2**63, t), "a segment": using(SEGMENT, n1, t), "another time": using("note", n1), "a later number": using("note", 10**9, t),
            "an earlier number without a record": using("note", unused, t)}
    own = remember(env, ledger.record(REMINDER, "good", {"text": "交报告", "seen": using("note", n1, t)}, ledger.now_ms()),
                   *(ledger.record(PROACTIVE, i, {"conversation_id": INBOX, "text": "你的包裹到前台了。", "alert": "包裹", "reason": "check", "message_id": i, "seen": x}, ledger.now_ms())
                     for i, x in seen.items()))
    assert a < unused < min(own) and max(own) < 10**9
    alone, good, *bad = docs = [(SECRETARY, FACT, "alone"), (SECRETARY, REMINDER, "good"), *((SECRETARY, PROACTIVE, i) for i in seen)]
    *bad, missing = bad
    for scope in ((), ({SECRETARY, NOTES}, {SECRETARY, NOTES})):
        x, of_line, of_note = look(env, lambda c: (trace(c, docs), affected(c, [a]), affected(c, [n1])), *scope)
        wrong = [*bad, *([] if scope else [missing])]                 # who has a scope cannot be told that there is no such record. A later number is wrong for everyone
        assert x[alone].within({SECRETARY}) and x[good].complete and [i.seq for i in x[good].inputs] == [n1]
        assert all(x[d].inputs == () and not x[d].within({SECRETARY, NOTES}) for d in (*bad, missing))
        assert all(x[d].gaps == (Gap(lineage.UNCLEAR),) for d in wrong) and (not scope or x[missing].gaps == (Gap(lineage.HIDDEN, known=True),))
        assert good not in of_line.made_from and good in of_note.made_from
        for hit in (of_line, of_note):
            assert not {*wrong} & {*hit.made_from} and hit.unresolved == dict.fromkeys(wrong, (Gap(lineage.UNCLEAR),)) and not hit.settled
    x = look(env, lambda c: trace(c, docs), {SECRETARY}, {SECRETARY})
    segment, later = (SECRETARY, PROACTIVE, "a segment"), (SECRETARY, PROACTIVE, "a later number")
    assert x[later].gaps == (Gap(lineage.UNCLEAR),) and x[segment].gaps == x[missing].gaps == (Gap(lineage.HIDDEN, known=True),)
    assert NOTES not in repr(x) and str(n1) not in repr(x[segment].gaps)


def test_a_memory_that_used_another_has_what_that_one_came_from(env):
    """consent.recalled writes the line and what it came from. A message that names only the line leaves out the note, and one that used that message leaves it out as well."""
    env.w.upload([note("n1", "周五交报告")])
    [n1] = seqs(env, "n1")
    with env.pool.connection() as conn:
        t = conn.execute("SELECT t_event FROM records WHERE seq = %s", (n1,)).fetchone()["t_event"].isoformat()

    def say(id: str, sources: set) -> dict:
        return ledger.record(PROACTIVE, id, {"conversation_id": INBOX, "text": "周五交报告。", "alert": "报告", "reason": "check", "message_id": id, "seen": consent.pack(sources)}, ledger.now_ms())
    line = line_of("f1", "周五交报告")
    line["payload"]["seen"] = consent.pack({consent.Used("note", n1, t, n1)})
    [f1] = remember(env, line)
    with env.pool.connection() as conn:
        both = consent.recalled([ledger.memory_entry(ledger.head(conn, FACT, "f1"))], f1)
    only = {s for s in both if s.seq == f1}
    assert len(both) == 2 and len(only) == 1
    [_, p2] = remember(env, say("whole", both), say("short", only))
    with env.pool.connection() as conn:
        t2 = conn.execute("SELECT t_event FROM records WHERE seq = %s", (p2,)).fetchone()["t_event"].isoformat()
    remember(env, say("after", {consent.Used(PROACTIVE, p2, t2, p2), *only}))
    whole, short, after = docs = [(SECRETARY, PROACTIVE, i) for i in ("whole", "short", "after")]
    for scope in ((), ({SECRETARY, NOTES}, {SECRETARY, NOTES})):
        x, of_note, of_line = look(env, lambda c: (trace(c, docs), affected(c, [n1]), affected(c, [f1])), *scope)
        assert x[whole].within({SECRETARY, NOTES}) and [i.seq for i in x[whole].inputs] == [n1, f1]
        assert [i.seq for i in x[short].inputs] == [f1] and [i.seq for i in x[after].inputs] == [f1, p2]
        assert all(x[d].gaps == (Gap(lineage.UNCLEAR),) and not x[d].within({SECRETARY, NOTES}) for d in (short, after))
        assert whole in of_note.made_from and set(of_note.unresolved) == {short, after} and not of_note.settled and {whole, short, after} <= set(of_line.made_from)
    x = look(env, lambda c: trace(c, docs), {SECRETARY}, {SECRETARY})
    assert not any(y.within({SECRETARY}) for y in x.values()) and x[whole].gaps == (Gap(lineage.HIDDEN, known=True),) and NOTES not in repr(x)


def step_of(id: str) -> dict:
    return ledger.record(errand.STEP, f"{id}/t1", {"state": "done", "do": "fill", "cell": "基本信息|姓", "on": "姓", "value": "ZHANG", "basis": "page", "exact": True, "source": "page",
                                                   "cites": [{"line": "姓"}], "why": None, "memory_reads": []}, ledger.now_ms(), source=errand.SOURCE)


def test_whatever_a_search_finds_can_be_named_by_a_memory(env, two):
    """The control. Each row of the index is named as the gateway names what it found (consent.at): kind, number and time. For most the number is that of a record of another kind.
    A remembered line is named by consent.recalled, with milliseconds."""
    env.w.upload([note("n1", "周五交报告")])
    [f1] = remember(env, line_of("f1", "ZHANG"))
    remember(env, step_of("e1"))
    env.project()
    with env.pool.connection() as conn:
        rows = conn.execute("SELECT DISTINCT kind, record_seq AS seq, t_event FROM search_docs ORDER BY kind, seq, t_event").fetchall()
        top = conn.execute("SELECT max(seq) AS n FROM records").fetchone()["n"]
        everything = {r["source_id"] for r in conn.execute("SELECT source_id FROM sources")}
        named = [(r["kind"], r["seq"], {consent.Used(*consent.at({**r, "t": r["t_event"].isoformat()}), top)}) for r in rows]
        named.append((FACT, f1, consent.recalled([ledger.memory_entry(ledger.head(conn, FACT, "f1"))], top)))
    assert {SEGMENT, DESCRIPTION, HOUR, DAY, TRANSCRIPT, errand.DOC, "note", FACT} <= {kind for kind, *_ in named}
    remember(env, *(ledger.record(REMINDER, f"r{i}", {"text": "x", "seen": consent.pack(used)}, ledger.now_ms()) for i, (*_, used) in enumerate(named)))
    docs = [(SECRETARY, REMINDER, f"r{i}") for i in range(len(named))]
    got = look(env, lambda c: trace(c, docs))
    for doc, (kind, seq, _) in zip(docs, named):
        x = got[doc]
        assert [i.seq for i in x.inputs] == ([] if kind in (HOUR, DAY) else [seq]), kind
        assert {g.why for g in x.gaps} == ({lineage.USED} if kind in (SEGMENT, DESCRIPTION, HOUR, DAY, errand.DOC) else set()), kind
        assert x.inputs == () or doc in look(env, lambda c: affected(c, [seq])).made_from, kind
    assert look(env, lambda c: trace(c, docs), everything, everything) == got


def test_a_name_without_a_record_leaves_only_its_kind_known(env):
    """No such memo, no such errand, and an errand that is there."""
    [step] = remember(env, step_of("e1"))
    sources = {"memo": consent.Memo(VOICE, "m9"), "wrong": consent.Errand("e9"), "right": consent.Errand("e1")}
    remember(env, *(ledger.record(REMINDER, i, {"text": "x", "seen": consent.pack({s})}, ledger.now_ms()) for i, s in sources.items()))
    memo, wrong, right = docs = [(SECRETARY, REMINDER, i) for i in sources]
    of_memo, of_wrong, of_right = Gap(lineage.VERSION, ("voice.memo",)), Gap(lineage.USED, source=errand.SOURCE), Gap(lineage.USED, source=errand.SOURCE, ext_id="e1")
    x, hit = look(env, lambda c: (trace(c, docs), affected(c, [step])))
    assert [x[d].gaps for d in docs] == [(of_memo,), (of_wrong,), (of_right,)] and hit.unresolved == {wrong: (of_wrong,), right: (of_right,)}
    hidden = Gap(lineage.HIDDEN, known=True)
    x = look(env, lambda c: trace(c, docs), {SECRETARY, errand.SOURCE}, {SECRETARY})
    assert [x[d].gaps for d in docs] == [(hidden,), (of_wrong,), (of_right,)]
    assert [x.gaps for x in look(env, lambda c: trace(c, docs), {SECRETARY}, {SECRETARY}).values()] == [(hidden,)] * 3


def test_the_upgrade_keeps_the_rows_and_says_nothing_about_them(env):
    with testdb.upgrading("037") as (conn, finish):
        conn.execute("INSERT INTO screen_descriptions (source_id, ext_id, frame_seqs, t_start, t_end, what, model, prompt, image_width, image_seqs, took_ms)"
                     " VALUES ('x', 'x', '{1,2}', now(), now(), 'x', 'm', 'p', 1920, '{1}', 1)")
        conn.execute("INSERT INTO screen_summaries (source_id, level, t_start, t_end, day, tz_offset_min, seq, basis, summary, model, prompt, took_ms)"
                     " VALUES ('x', 'hour', now(), now(), '2026-12-08', 480, 1, 'b', 'x', 'm', 'p', 1)")
        finish()
        assert [conn.execute(f"SELECT inputs, what_ FROM (SELECT inputs, {c} AS what_ FROM {t}) x").fetchall() for t, c in (("screen_descriptions", "what"), ("screen_summaries", "summary"))] \
            == [[{"inputs": None, "what_": "x"}]] * 2
