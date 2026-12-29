"""What an output was made from (local_helper/lineage.py), without a database: python -m pytest --noconftest tests/test_lineage.py

The ledger here is a stand-in that answers the module's own queries from lists. It shows what the module concludes from the rows, not that the
SQL is right: tests/test_lineage_archive.py runs the same cases against PostgreSQL. All data is synthetic."""

from __future__ import annotations

import json
import random
import re
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

from errand import gate
from local_helper import cjk, lineage
from local_helper.lineage import Gap, affected, earlier, pieces, trace
from local_helper.projections import describe, errand, screen, summary, vectors, voice
from local_helper.projections.screen_video import VIDEO
from local_helper.secretary import AUDIT_TYPED, CHECKLIST, FACT, HABIT, LEARN, MESSAGE, PROACTIVE, REMINDER, SERVER, SOURCE as SECRETARY, consent
from local_helper.secretary.ledger import memory_entry, ms

SCREEN, PHONE, MAIL = "mac:screen", "iphone:voice", "mail:me@example.com"
T = datetime(2026, 12, 8, 12, tzinfo=timezone.utc)
UTC = timezone.utc
NOT_SCOPED = (lineage._BUILT, lineage._BEHIND, lineage._SAID, lineage._OPEN_TIMES, lineage._UNREAD, summary._APPS, summary._DESCRIBED_FROM, summary._SUMMED_FROM)


def at(minutes: float) -> datetime:
    return T + timedelta(minutes=minutes)


WRITTEN = at(500)                    # when every description and summary here was stored


def stored(inputs: dict | None, written: datetime = WRITTEN) -> dict | None:
    """What the statements that store a text make of its inputs: they add the time of the row."""
    return None if inputs is None else {"at": written.isoformat(), **inputs}


class Rows(list):
    def fetchall(self) -> list:
        return list(self)

    def fetchone(self):
        return self[0] if self else None


class Ledger:
    """visible: the sources this caller may see, None is all of them."""

    def __init__(self) -> None:
        self.records, self.visible = {}, None
        self.segments, self.descriptions, self.summaries, self.transcripts = [], [], [], []
        self.rows, self.turns, self.projections, self.behind, self.apps = [], [], [], [], []
        self.given, self.unread = {}, set()

    def add(self, seq: int, source: str, kind: str, ext_id: str, t: datetime, *, end=None, payload=None, files=(), erased=False) -> int:
        assert seq not in self.records
        self.records[seq] = {"seq": seq, "source_id": source, "kind": kind, "ext_id": ext_id, "content_sha256": f"content-{seq}", "t_event": t,
                             "t_end": end or t, "payload": payload or {}, "files": list(files), "erased": erased, "gone": False}
        return seq

    def sees(self, r: dict) -> bool:
        return self.visible is None or r["source_id"] in self.visible

    @contextmanager
    def cursor(self):
        yield self

    def _named(self, r: dict) -> tuple:
        return r["source_id"], r["kind"], r["ext_id"]

    def execute(self, sql: str, args=()) -> Rows:
        assert sql.count("%s") == len(args) and sql.count("%") == len(args), sql
        got = [r for r in self._answer(sql, args)]
        return Rows(got if sql in NOT_SCOPED else [r for r in got if self.sees(r)])

    def _answer(self, sql: str, args) -> list[dict]:
        records = self.records.values()
        if sql == lineage._RECORDS:
            return [{**r, "superseded": any(self._named(n) == self._named(r) and n["seq"] > r["seq"] for n in records)} for r in records if r["seq"] in args[0]]
        if sql == describe.RECORDS:
            return [r for r in records if r["seq"] in args[0]]
        if sql == lineage._VERSIONS:
            return [r for r in records if self._named(r) in set(zip(*args))]
        if sql == lineage._EARLIER:
            return [{**o} for o in records if any(self._named(o) == self._named(self.records[n]) and o["seq"] < n for n in args[0])]
        if sql == lineage._OWN:
            last = {self._named(r): r for r in sorted(records, key=lambda r: r["seq"]) if self._named(r) in set(zip(*args))}
            return [r for r in last.values() if not r["gone"]]
        if sql == lineage._OWN_AT:
            return [r for r in records if r["seq"] in args[0] and not r["erased"]]
        if sql == lineage._IN_SIGHT:
            return [{"source_id": s} for s in args[0] if self.visible is None or s in {r["source_id"] for r in records}]
        if sql == lineage._NAMED:
            return [self.records.get(n, {"seq": n, "source_id": None, "kind": None, "t_event": None}) for n in args[0]]
        if sql == lineage._ERRANDS_NAMED:
            return [{**r, "id": errand.id_of(r["ext_id"])} for r in records if r["source_id"] == args[0] and errand.id_of(r["ext_id"]) in args[1]]
        if sql == lineage._OPEN_TIMES:
            return [{"a": a, "b": b} for a, b in zip(*args) if all(self.sees(r) for r in records if r["kind"] in (screen.FRAME, voice.MEMO) and a <= r["t_event"] < b)]
        if sql == lineage._UNREAD:
            return [dict(zip(("name", "source_id", "bucket"), x)) for x in zip(*args[:3]) if x in self.unread]
        if sql == summary._DESCRIBED_FROM:
            return [{"source_id": s, "name": x, **self.given[s, x]} for s, x in zip(*args)]
        if sql == summary._SUMMED_FROM:
            return [{**r, "name": r["t_start"], "named": [r["seq"]]} for r in self.summaries if r["level"] == "hour" and r["day"] == args[0]]
        if sql == lineage._REMEMBERED_AFTER:
            return [r for r in records if r["source_id"] == args[0] and r["kind"] in args[1] and r["seq"] > args[2]]
        if sql == lineage._ERRANDS_AFTER:
            return [{**r, "id": errand.id_of(r["ext_id"])} for r in records if r["source_id"] == args[0] and not r["erased"] and r["seq"] > args[1]]
        if len(args) == 4 and args[0] == SECRETARY and args[2] == SERVER:     # lineage._LINES, and the same lookup in consent._quoted
            return [r for r in records if r["source_id"] == args[0] and r["kind"] in args[1] and r["ext_id"] in args[3] and not r["erased"]]
        if sql == lineage._SAID:
            return [t for t in self.turns if (t["conversation_id"], t["turn"]) in set(zip(*args))]
        if sql in (lineage._BUILT, lineage._BEHIND):
            return self.projections if sql == lineage._BUILT else self.behind
        if sql in (lineage._ROWS_OF, lineage._PIECES):
            return [r for r in self.rows if self._named(r) in set(zip(*args[:3]))]
        if sql == lineage._ROWS_FROM:
            return [r for r in self.rows if r["record_seq"] in args[0]]
        if sql == lineage._SUMMARIES:
            return [r for r in self.summaries if r["summary"] is not None and (r["source_id"], r["level"], r["t_start"]) in set(zip(*args))]
        if sql == lineage._SUMMARIES_FROM:           # like the other candidates: every row there is
            return [r for r in self.summaries if r["summary"] is not None]
        for own, candidates, rows in ((lineage._SEGMENTS, lineage._SEGMENTS_FROM, self.segments), (lineage._DESCRIPTIONS, lineage._DESCRIPTIONS_FROM, self.descriptions),
                                      (lineage._TRANSCRIPTS, lineage._TRANSCRIPTS_FROM, self.transcripts)):
            if sql == own:
                return [r for r in rows if (r["source_id"], r["ext_id"]) in set(zip(*args))]
            if sql == candidates:
                return rows
        if sql == summary._APPS:
            return self.apps
        if len(args) == 3 and args[0] == errand.SOURCE:
            own = [r for r in records if r["source_id"] == args[0] and r["kind"] in args[1] and not r["erased"]]
            if isinstance(args[2], str):                                     # consent._quoted: every version, by number
                return sorted((r for r in own if errand.id_of(r["ext_id"]) == args[2]), key=lambda r: r["seq"])
            last = {self._named(r): r for r in sorted(own, key=lambda r: r["seq"]) if errand.id_of(r["ext_id"]) in args[2]}      # errand.docs, the projectors' own
            return sorted(({**r, "tz_offset_min": 0} for r in last.values() if not r["gone"]), key=lambda r: (r["t_event"], r["seq"]))
        raise AssertionError(f"not a query of this module: {sql}")

    # ── outputs ──

    def segment(self, ext_id: str, frames: list[int]) -> tuple:
        self.segments.append({"source_id": SCREEN, "ext_id": ext_id, "frame_seqs": frames, "t_start": self.records[frames[0]]["t_event"], "t_end": self.records[frames[-1]]["t_event"]})
        return SCREEN, screen.SEGMENT, ext_id

    def describe(self, ext_id: str, frames: list[int], inputs: dict | None, images=()) -> tuple:
        r = {n: self.records[n] for n in frames}
        self.descriptions.append({"source_id": SCREEN, "ext_id": ext_id, "frame_seqs": frames, "image_seqs": list(images), "inputs": stored(inputs), "prompt": "p", "model": "m",
                                  "image_width": 1920, "described_at": WRITTEN, "t_start": r[frames[0]]["t_event"], "t_end": r[frames[-1]]["t_event"]})
        return SCREEN, describe.DESCRIPTION, ext_id

    def summarize(self, period, **changed) -> tuple:
        """Stores what worker._summarize stores for this hour or day."""
        self.given.update({(s["source_id"], s["ext_id"]): {"inputs": stored(s["given"]), "named": s["frame_seqs"], "shown": s["shown"]} for s in getattr(period, "segs", ())})
        _, row = summary.request(self, period, "m")
        self.summaries.append({**row, "a": row["t_start"], "b": row["t_end"], "summary": "…", "blocks": [], "inputs": stored(row["inputs"]), "summarized_at": WRITTEN, **changed})
        return row["source_id"], {"hour": summary.HOUR, "day": summary.DAY}[row["level"]], summary.ext_id(row["t_start"])

    def remember(self, seq: int, kind: str, ext_id: str, seen: dict | None, **payload) -> tuple:
        self.add(seq, SECRETARY, kind, ext_id, at(200), payload={**payload, **({} if seen is None else {"seen": seen})})
        return SECRETARY, kind, ext_id

    def index(self, doc: tuple, seq: int, tab: str = "search_docs", part: int = 0, text: str | None = "x", made_by: str | None = None) -> None:
        self.rows.append({"tab": tab, "source_id": doc[0], "kind": doc[1], "ext_id": doc[2], "part": part, "record_seq": seq, "t_event": T, "text": text,
                          "text_sha256": sha256(text.encode()).hexdigest() if tab == "chunks" else None, "made_by": made_by})


def holding(*names: str) -> dict:
    """What a video record says of the frames in its file."""
    return {"frames": [{"ext_id": x, "offset_index": i} for i, x in enumerate(names)]}


def seg(frames: list[int], start: float, given: dict | None, what: str | None = "写代码") -> dict:
    """given, shown: the columns inputs and image_seqs of its description."""
    return {"source_id": SCREEN, "ext_id": f"f{frames[0]}", "t_start": at(start), "t_end": at(start + 1), "app": "Editor", "window_name": "main.py",
            "frame_seqs": frames, "what": what, "details": [], "described": True, "described_at": WRITTEN, "given": given,
            "shown": [i["seq"] for i in (given or {}).get("images", [])]}


def said(seq: int, minute: float, text: str = "周五交报告") -> dict:
    return {"record_seq": seq, "source_id": PHONE, "t_event": at(minute), "t_start": at(minute), "audio_sha256": "audio", "audio_s": 30.0, "text": text, "names": None}


def day_of(ledger: Ledger, source: str = SCREEN) -> summary.Day:
    return summary.Day(source, date(2026, 12, 8), [dict(r) for r in ledger.summaries if r["level"] == "hour"])


def hour(segs: list[dict], memos: list[dict] = (), start: datetime = T) -> summary.Hour:
    return summary.Hour(SCREEN if segs else PHONE, start, UTC, segs, list(memos))


@pytest.fixture()
def ledger() -> Ledger:
    """Two frames and their MP4 file, two versions of a memo from the phone, one more frame in another hour, one mail."""
    x = Ledger()
    x.add(1, SCREEN, screen.FRAME, "f1", at(5))
    x.add(2, SCREEN, screen.FRAME, "f2", at(5.5))
    x.add(3, SCREEN, VIDEO, "v1", at(5), end=at(5.5), payload=holding("f1", "f2"), files=["mp4-1"])
    x.add(4, PHONE, voice.MEMO, "m1", at(20), files=["audio-old"])
    x.add(5, PHONE, voice.MEMO, "m1", at(20), files=["audio"])
    x.add(6, SCREEN, screen.FRAME, "f6", at(65))
    x.add(7, MAIL, "mail.message", "<a@example.com>", at(30), files=["pdf"])
    return x


GIVEN = describe.inputs([1, 2, 3], images=[{"seq": 1, "sha256": "mp4-1", "frame": 0, "video": 3}])
# What an hour written from that description and the newer memo records
WHOLE = {**describe.inputs([1, 2, 3, 5], files=[(3, "mp4-1"), (5, "audio")]), "memo_prompt": [summary.MEMO_VERSION, [5]]}
WITHOUT_MEMO = describe.inputs([1, 2, 3], files=[(3, "mp4-1")])      # holds together, as long as nothing says that there was a memo


def instead(n: int, sha: str) -> dict:
    """WHOLE with another record in every place where it names the memo, and a file of that record. It has the right shape and does not contradict itself."""
    return {**describe.inputs([1, 2, 3, n], files=[(3, "mp4-1"), (n, sha)]), "memo_prompt": [summary.MEMO_VERSION, [n]]}


# ───────────── A summary from two sources ─────────────

def test_an_hour_from_the_screen_and_the_phone_names_every_version(ledger):
    doc = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    x = trace(ledger, [doc])[doc]
    assert x.complete and [i.seq for i in x.inputs] == [1, 2, 3, 5] and ledger.summaries[0]["inputs"] == stored(WHOLE)
    assert doc[0] == SCREEN and x.sources == {SCREEN, PHONE}          # the row carries one source, the lineage both
    memo = x.inputs[-1]
    assert (memo.source, memo.kind, memo.ext_id, memo.content, memo.files, memo.superseded) == (PHONE, voice.MEMO, "m1", "content-5", ("audio",), False)
    assert x.process == {"prompt": summary.PROMPT_VERSION, "model": "m", "memo_prompt": summary.MEMO_VERSION}
    assert x.within({SCREEN, PHONE}) and not x.within({SCREEN}) and not x.within({PHONE})


def test_a_changed_memo_reaches_its_hour_and_day_and_nothing_else(ledger):
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    other = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    ledger.apps = [{"app": "Editor", "minutes": 1.0, "seqs": [1, 2, 6]}]
    day = ledger.summarize(day_of(ledger))
    segment, untouched = ledger.segment("f1", [1, 2]), ledger.segment("f6", [6])
    ledger.add(8, PHONE, voice.MEMO, "m1", at(20))                    # the phone sent the memo again
    assert earlier(ledger, [8]) == [4, 5]

    got = affected(ledger, earlier(ledger, [8]))
    assert got.made_from == tuple(sorted([first, day])) and got.settled
    assert trace(ledger, [first])[first].inputs[-1].superseded        # and the hour itself says that its input is an old version
    assert affected(ledger, [8]) == lineage.Affected()                # nothing was made from the new version yet
    assert affected(ledger, [4]).made_from == ()                      # nor from the one before the one that was used
    assert affected(ledger, [6]).made_from == tuple(sorted([other, day, untouched]))
    assert affected(ledger, [2]).made_from == tuple(sorted([first, day, segment]))
    assert affected(ledger, [7]) == lineage.Affected()                # a mail from the same hour is no input


def test_a_day_adds_the_frames_its_minutes_were_counted_from(ledger):
    ledger.summarize(hour([], [said(5, 20)]))
    ledger.apps = [{"app": "Editor", "minutes": 1.0, "seqs": [6]}]
    day = ledger.summarize(day_of(ledger, PHONE))
    x = trace(ledger, [day])[day]
    assert x.complete and [(i.seq, i.spans) for i in x.inputs] == [(5, None), (6, ())] and x.sources == {SCREEN, PHONE}      # of a counted frame no text was used


def test_a_long_memo_and_a_full_prompt_say_which_part_was_given(ledger):
    long = "字" * (summary.MEMO_CHARS + 10)
    period = hour([seg([1], 5, describe.inputs([1])), {**seg([2], 7, describe.inputs([2])), "t_end": at(9)}], [said(5, 20, long)])
    doc = ledger.summarize(period)
    ledger.summaries[-1]["inputs"]["left_out"] = period.left_out(1)   # as worker._summarize does when the prompt lists the longest segment only
    x = trace(ledger, [doc])[doc]
    half = summary.MEMO_CHARS // 2
    assert x.inputs[-1].spans == ((0, half), (half + 10, len(long))) and "".join(long[a:b] for a, b in x.inputs[-1].spans) == "字" * summary.MEMO_CHARS
    assert [i.spans for i in x.inputs[:-1]] == [None, None] and x.left_out == (1,)
    assert x.uses([1])                                                # left out of the prompt, but the prompt says how many were


# ───────────── Incomplete lineage ─────────────

# One field each that is not what describe.Stored says. The first four failed the whole call before.
SHAPES = {"files": [None], "cut": [[5]], "images": [{}], "gaps": ["unknown"], "seqs": [1, 2, 3, "5"], "left_out": None, "memo_prompt": summary.MEMO_VERSION, "a later field": 1}
# Parts of memo 5 that no text has, or that contradict each other. Those a text can have: test_the_part_of_a_memo_that_was_given_goes_on_to_the_day
NO_PARTS = {"before the text": [[5, [[-1, 1]]]], "ends before it begins": [[5, [[2, 1]]]], "without a character": [[5, [[1, 1]]]], "a part and nothing": [[5, [[0, 1]]], [5, []]],
            "nothing and a part": [[5, []], [5, [[0, 1]]]], "nothing twice": [[5, []], [5, []]], "one part twice": [[5, [[0, 1], [0, 1]]]], "not in order": [[5, [[3, 4], [0, 1]]]]}
UNUSABLE = {
    **{f"{k} has another shape": stored({**WHOLE, k: v}) for k, v in SHAPES.items()},
    **{f"cut: {k}": stored({**WHOLE, "cut": v}) for k, v in NO_PARTS.items()},
    **{f"no record has the number {n}": stored({**WHOLE, "seqs": sorted([*WHOLE["seqs"], n])}) for n in (0, -7, 2**63)},
    "a picture, which only a description has": stored({**WHOLE, "images": GIVEN["images"]}),
    "the memo is only named next to its prompt": stored({**WITHOUT_MEMO, "memo_prompt": WHOLE["memo_prompt"]}),
    "a prompt for memos and no memo": stored({**WITHOUT_MEMO, "memo_prompt": [summary.MEMO_VERSION, []]}),
    "before 037": None,
    "written again by the program before 037": stored(WHOLE, at(499)),
    "the memo is missing": stored({**WHOLE, "seqs": [1, 2, 3]}),                         # files still names it
    "the video record is missing": stored({**WHOLE, "seqs": [1, 2, 5]}),
    "the recording of the memo is missing": stored({**WHOLE, "files": [[3, "mp4-1"]]}),
    "the memo has two recordings": stored({**WHOLE, "files": [[3, "mp4-1"], [5, "audio"], [5, "audio-old"]]}),
    "the memo is named twice": stored({**WHOLE, "memo_prompt": [summary.MEMO_VERSION, [5, 5]]}),
    "the file of the video record is missing": stored({**WHOLE, "files": [[5, "audio"]]}),        # only the ledger knows that 3 is not a frame
    # From here on only the ledger knows that a record cannot be what its place says (describe.possible)
    "a mail in place of the memo": stored(instead(7, "pdf")),
    "a mail besides": stored({**WHOLE, "seqs": [1, 2, 3, 5, 7]}),
    "a mail besides, with its file": stored({**WHOLE, "seqs": [1, 2, 3, 5, 7], "files": [*map(list, WHOLE["files"]), [7, "pdf"]]}),
    "a frame in place of the memo": stored(instead(6, "jpeg")),
    "a video record in place of the memo": stored({**WITHOUT_MEMO, "memo_prompt": [summary.MEMO_VERSION, [3]]}),
    "a memo, and no prompt for memos": stored({k: v for k, v in WHOLE.items() if k != "memo_prompt"}),
    "a prompt for memos without its version": stored({**WHOLE, "memo_prompt": ["", [5]]}),
    "a memo that the prompt was not given": stored({**WHOLE, "seqs": [1, 2, 3, 4, 5], "files": [[3, "mp4-1"], [4, "audio-old"], [5, "audio"]]}),
    "a memo among the frames left out of the prompt": stored({**WHOLE, "left_out": [5]}),
    "characters of a video record": stored({**WHOLE, "cut": [[3, [[0, 1]]]]}),
    "the frame its row names is missing": stored({**WHOLE, "seqs": [2, 3, 5]}),
    "no record at all": stored({**WHOLE, "seqs": []}),
    "a frame without text is missing": stored({**WHOLE, "cut": [[9, []]]}),
    "a frame left out of the prompt is missing": stored({**WHOLE, "left_out": [9]}),
    "a field is missing": stored({k: v for k, v in WHOLE.items() if k != "gaps"}),
    "only the time": stored({}),
    "empty": {},
    "no time": WHOLE,
    "a time that is none": {**WHOLE, "at": "then"},
}


@pytest.mark.parametrize("inputs", UNUSABLE.values(), ids=UNUSABLE)
def test_a_summary_without_usable_inputs_is_unknown_and_not_one_input(ledger, inputs):
    """The hour records WHOLE (test_an_hour_from_the_screen_and_the_phone_names_every_version). What is left of a damaged record is not a shorter answer."""
    doc = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]), inputs=inputs)
    ledger.index(doc, 1)                                              # its search row names one record, the first frame
    x = trace(ledger, [doc])[doc]
    assert not x.complete and x.inputs == () and {g.why for g in x.gaps} == {lineage.NOT_RECORDED}
    assert not x.within({SCREEN}) and not x.within({SCREEN, PHONE, MAIL, SECRETARY})        # a gap allows nothing, whatever is allowed

    memo = affected(ledger, [5])
    assert memo.made_from == () and list(memo.unresolved) == [doc] and not memo.settled     # not claimed, not dropped
    assert affected(ledger, [1]).made_from == (doc,)                  # the search row does name this one
    assert affected(ledger, [7]) == lineage.Affected()                # a mail can never be what is missing
    ledger.add(9, SCREEN, screen.FRAME, "f9", at(180))
    assert affected(ledger, [9]) == lineage.Affected()                # nor a frame hours later

    day = ledger.summarize(day_of(ledger))                            # a day written from this hour does not know more than the hour does
    assert trace(ledger, [day])[day].inputs == () and set(affected(ledger, [5]).unresolved) == {doc, day}


@pytest.mark.parametrize(("kind", "minute", "can"), [
    (voice.MEMO, 0, True), (voice.MEMO, 59.9, True), (voice.MEMO, -0.1, False), (voice.MEMO, 60, False),        # it began in the hour
    (screen.FRAME, -60, True), (screen.FRAME, 69.9, True), (screen.FRAME, -60.1, False), (screen.FRAME, 70.1, False),      # its text was shown before, or its segment went on
])
def test_a_record_is_an_input_only_of_a_text_about_its_time(ledger, monkeypatch, kind, minute, can):
    """The memo and the frame come from other devices, so a wrong one would also name a wrong source. In the day too, which is about more than this hour."""
    source = {voice.MEMO: "ipad:voice", screen.FRAME: "other:screen"}[kind]
    ledger.add(8, source, kind, "x", at(minute), files=["audio-8"] if kind == voice.MEMO else [])
    x = instead(8, "audio-8") if kind == voice.MEMO else {**WHOLE, "seqs": [1, 2, 3, 5, 8]}
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]), inputs=stored(x))
    other = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    day = ledger.summarize(day_of(ledger))
    ledger.index(first, 1, text="写代码")
    monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {("search_docs", first): (1, "写代码", None)})
    got = trace(ledger, [first, other, day])
    assert got[first].complete is got[day].complete is can and got[other].within({SCREEN}) and [p.lineage for p in pieces(ledger, [first])] == [got[first]]
    assert [numbers(got[d]) for d in (first, day)] == ([x["seqs"], sorted([*x["seqs"], 6])] if can else [[], [6]]) and (source in got[first].sources) is can
    assert not {first, day} & set(affected(ledger, [8]).made_from) or can
    assert can or set(affected(ledger, [2, 5]).unresolved) == {first, day}


def test_the_time_of_a_video_record_is_not_held_against_it(ledger):
    """Its collector writes that time, and need not write an end (docs/protocol.md). Which frames it holds is said elsewhere."""
    ledger.records[3].update(t_event=at(-200), t_end=at(-200))
    described, first = ledger.describe("f1", [1, 2], GIVEN, images=[1]), ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    assert all(x.complete and 3 in numbers(x) for x in trace(ledger, [described, first, ledger.summarize(day_of(ledger))]).values())


HELD = {"its frames": holding("f1", "f2"), "no list of them": {}, "a list that is none": {"frames": None}, "frames nobody has": holding("f99")}


@pytest.mark.parametrize("held", HELD.values(), ids=HELD)
@pytest.mark.parametrize("minutes", [5, -200, -3000, 65])
def test_a_video_record_counts_at_the_time_of_its_frames(ledger, minutes, held):
    """Texts from before 037 do not say which file their pictures came from. When the collector says the file was made rules nothing out. The frames it holds do, if they are known."""
    ledger.records[3].update(t_event=at(minutes), t_end=at(minutes), payload=held)
    ledger.add(8, SCREEN, VIDEO, "v8", at(5), end=at(5.5), payload=holding("f6"))                          # its time is that of the first two frames, and it holds another
    ledger.add(9, "other:screen", VIDEO, "v9", at(5), end=at(5.5), payload=holding("f1", "f2"))
    first = [ledger.describe("f1", [1, 2], None, images=[1]), ledger.summarize(hour([seg([1, 2], 5, None)]), inputs=None)]
    second = [ledger.describe("f6", [6], None, images=[6]), ledger.summarize(hour([seg([6], 90, None)], start=at(90)), inputs=None)]      # the hour is not about f6
    day = ledger.summarize(day_of(ledger), inputs=None)
    used = ledger.remember(30, HABIT, "h", consent.pack({source(describe.DESCRIPTION, 1, at(5))}))          # it does not say which file either
    text = ledger.describe("f2", [2], None)                           # written without a picture
    hit = affected(ledger, [3])
    assert hit.made_from == () and not hit.settled and set(hit.unresolved) == {*first, day, used, *([] if held == HELD["its frames"] else second)}
    assert set(affected(ledger, [8]).unresolved) == {second[0], day, first[1]}         # f6 is within ten minutes of the first hour: its last segment can go on that long
    assert text not in {*hit.unresolved, *affected(ledger, [9]).unresolved} and not {first[0], second[0], used} & set(affected(ledger, [9]).unresolved)
    ledger.descriptions[0]["inputs"] = stored(GIVEN)                  # once it is known, it is known
    assert affected(ledger, [3]).made_from == (first[0],)


def test_the_time_of_an_erased_video_record_is_open(ledger):
    """What it held went with its content. Only the screen it was from is left."""
    doc, whole = ledger.describe("f1", [1, 2], None, images=[1]), ledger.describe("f6", [6], describe.inputs([6]))
    ledger.records[3].update(t_event=at(-3000), t_end=at(-3000), payload={}, erased=True)
    ledger.add(9, "other:screen", VIDEO, "v9", at(5), erased=True)
    assert list(affected(ledger, [3]).unresolved) == [doc] and affected(ledger, [9]) == lineage.Affected() and trace(ledger, [whole])[whole].within({SCREEN})


@pytest.mark.parametrize("seen", [False, True], ids=["no frame of that screen", "a frame of that screen"])
def test_a_video_record_comes_with_a_frame_of_its_screen(ledger, seen):
    """It is only used for the picture of a frame. Alone it would add a source that nothing in the hour came from."""
    ledger.add(8, "other:screen", VIDEO, "v8", at(5), files=["mp4-8"])
    ledger.add(9, "other:screen", screen.FRAME, "f9", at(6))
    x = describe.inputs([1, 2, 3, 5, *([9] if seen else [])], files=[(3, "mp4-1"), (5, "audio"), (8, "mp4-8")])
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]), inputs=stored({**x, "memo_prompt": WHOLE["memo_prompt"]}))
    got = trace(ledger, [first, ledger.summarize(day_of(ledger))])
    assert all(x.complete is seen and ("other:screen" in x.sources) is seen for x in got.values())
    ledger.visible = {SCREEN, PHONE}                                  # both are out of sight together, so the answer does not tell which of the two it was
    assert trace(ledger, [first])[first].gaps == (Gap(lineage.HIDDEN, known=True),)


DAY_WHOLE = describe.inputs([1, 2, 3, 5, 6], files=[(3, "mp4-1"), (5, "audio")])


@pytest.mark.parametrize("inputs", [
    {**DAY_WHOLE, "seqs": [1, 2, 3, 5, 6, 7]}, describe.inputs([1, 2, 3, 6, 7], files=[(3, "mp4-1"), (7, "pdf")]), {**DAY_WHOLE, "memo_prompt": WHOLE["memo_prompt"]},
    {**DAY_WHOLE, "left_out": [1]}, describe.inputs([1, 2, 3, 5, 6, 8], files=[(3, "mp4-1"), (5, "audio"), (8, "audio-8")]), {**DAY_WHOLE, "seqs": [1, 2, 3, 5, 6, 9]},
], ids=["a mail besides", "a mail in place of the memo", "a prompt for memos, which only an hour has", "frames left out, which only an hour has", "a memo of another day", "a frame of another day"])
def test_a_day_is_held_to_what_a_day_is_written_from(ledger, inputs):
    """A day does not say which of its files are memos: that is no contradiction, and the control has one."""
    ledger.add(8, "ipad:voice", voice.MEMO, "m8", at(3000), files=["audio-8"])
    ledger.add(9, "other:screen", screen.FRAME, "f9", at(3000))
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    other = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    day = ledger.summarize(day_of(ledger))
    whole = trace(ledger, [first, other, day])
    assert ledger.summaries[-1]["inputs"] == stored(DAY_WHOLE) and whole[day].within({SCREEN, PHONE})
    ledger.summaries[-1]["inputs"] = stored(inputs)
    got = trace(ledger, [first, other, day])
    assert got[day].inputs == () and {g.why for g in got[day].gaps} == {lineage.NOT_RECORDED} and {d: got[d] for d in (first, other)} == {d: whole[d] for d in (first, other)}
    assert affected(ledger, [5]).made_from == (first,) and list(affected(ledger, [5]).unresolved) == [day] and affected(ledger, [7, 8, 9]) == lineage.Affected()


def test_an_hour_that_names_a_record_out_of_sight_does_not_tell_what_it_is(ledger):
    """A mail stands where the memo was. Who may see that hour and not the mail gets the answer for a number without a record, and never more than that something is missing."""
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]), inputs=stored(instead(7, "pdf")))
    other = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)), inputs=stored({**describe.inputs([6, 99], files=[(99, "pdf")]), "memo_prompt": [summary.MEMO_VERSION, [99]]}))
    assert {g.why for g in trace(ledger, [first])[first].gaps} == {lineage.NOT_RECORDED}
    ledger.visible = {SCREEN, PHONE}
    x = trace(ledger, [first, other])
    assert x[first].gaps == x[other].gaps == (Gap(lineage.HIDDEN, known=True),) and MAIL not in repr(x) and not x[first].within({SCREEN, PHONE, MAIL})
    assert affected(ledger, [7]) == lineage.Affected()
    ledger.visible = None
    day = ledger.summarize(day_of(ledger))                            # a number without a record is not made up for in the day either
    x = trace(ledger, [day])[day]
    assert numbers(x) == [6] and {g.why for g in x.gaps} == {lineage.NOT_RECORDED, lineage.HIDDEN}


def test_an_hour_next_to_a_damaged_one_does_not_make_up_for_it(ledger):
    """The first hour does not name the file of the video record, the second does. The day has the file then, and still does not know what the first was written from."""
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]), inputs=stored({**WHOLE, "files": [[5, "audio"]]}))
    second = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)), inputs=stored(describe.inputs([3, 6], files=[(3, "mp4-1")])))
    day = ledger.summarize(day_of(ledger))
    x = trace(ledger, [first, second, day])
    assert not x[first].inputs and x[second].within({SCREEN}) and numbers(x[day]) == [3, 6] and not x[day].complete and set(affected(ledger, [5]).unresolved) == {first, day}


@pytest.mark.parametrize("field", SHAPES)
def test_a_row_that_cannot_be_read_leaves_the_others_as_they_were(ledger, field):
    """In one call with documents that are intact. Only the damaged one becomes unknown, and with the row put back it is known again."""
    described = ledger.describe("f1", [1, 2], GIVEN, images=[1])
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    other = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    docs = [described, first, other]
    whole = trace(ledger, docs)
    assert all(x.complete for x in whole.values()) and set(affected(ledger, [3]).made_from) == {described, first}
    for row, doc, intact in ((ledger.descriptions[0], described, first), (ledger.summaries[0], first, described)):
        kept, row["inputs"] = row["inputs"], {**row["inputs"], field: SHAPES[field]}
        got, hit = trace(ledger, docs), affected(ledger, [3])
        assert {g.why for g in got[doc].gaps} == {lineage.NOT_RECORDED} and not got[doc].within({SCREEN, PHONE})
        assert all(got[d] == whole[d] for d in docs if d != doc) and hit.made_from == (intact,) and list(hit.unresolved) == [doc]
        row["inputs"] = kept
    assert trace(ledger, docs) == whole


@pytest.mark.parametrize(("cut", "spans"), [([], None), ([[5, []]], ()), ([[5, [[0, 1]]]], ((0, 1),)), ([[5, [[0, 2], [3, 5]]]], ((0, 2), (3, 5)))],
                         ids=["all of it", "nothing of it", "its first character", "two parts"])
def test_the_part_of_a_memo_that_was_given_goes_on_to_the_day(ledger, cut, spans):
    """The control for the parts above that no text has: the same hour, and only the cut is another one."""
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]), inputs=stored({**WHOLE, "cut": cut}))
    day = ledger.summarize(day_of(ledger))
    assert ledger.summaries[-1]["inputs"]["cut"] == cut and ledger.summaries[-1]["inputs"]["gaps"] == []
    assert all(x.complete and [(i.seq, i.spans) for i in x.inputs] == [(1, None), (2, None), (3, None), (5, spans)] for x in trace(ledger, [first, day]).values())
    assert affected(ledger, [5]).made_from == tuple(sorted([first, day])) and affected(ledger, [5]).settled


def test_a_day_names_a_memo_once_with_every_part_its_hours_were_given(ledger):
    """Hours of time zones half an hour apart can overlap, and two versions of the program can cut one memo differently. Parts that overlap do not contradict each other."""
    for start, given in ((0, [[0, 3]]), (-30, [[2, 5]]), (-15, [[0, 3]])):
        ledger.summarize(hour([], [said(5, 20)], start=at(start)), inputs=stored({**describe.inputs([5], files=[(5, "audio")]), "cut": [[5, given]], "memo_prompt": WHOLE["memo_prompt"]}))
    day = ledger.summarize(day_of(ledger, PHONE))
    x = trace(ledger, [day])[day]
    assert ledger.summaries[-1]["inputs"]["cut"] == [[5, [[0, 3], [2, 5]]]] and x.complete and [(i.seq, i.spans) for i in x.inputs] == [(5, ((0, 3), (2, 5)))]


def test_an_hour_without_a_memo_is_whole_without_one(ledger):
    """The control for the two cases above that take the memo out: the writer records just that for an hour without a memo, and it is good evidence."""
    doc = ledger.summarize(hour([seg([1, 2], 5, GIVEN)]))
    x = trace(ledger, [doc])[doc]
    assert ledger.summaries[0]["inputs"] == stored(WITHOUT_MEMO) and "memo_prompt" not in x.process
    assert x.within({SCREEN}) and [i.seq for i in x.inputs] == [1, 2, 3]
    assert affected(ledger, [5]) == lineage.Affected() and affected(ledger, [3]).made_from == (doc,)


def test_a_day_that_was_given_no_text_of_a_record_has_no_inputs_and_no_gap(ledger):
    """Its only hour failed, and no frames were counted. Here an empty record is the whole answer, and has to stay one."""
    ledger.summarize(hour([], [said(5, 20)]), summary=None)
    day = ledger.summarize(day_of(ledger, PHONE))
    x = trace(ledger, [day])[day]
    assert ledger.summaries[-1]["inputs"] == stored(describe.inputs([])) and x.complete and x.inputs == ()


def test_one_unknown_part_leaves_the_whole_unknown(ledger):
    """A description from before 037 does not say which file its screenshots came from, nor which earlier frames it left text out for. The hour and the day
    written from it say so too."""
    first = ledger.summarize(hour([seg([1, 2], 5, None)], [said(5, 20)]))
    second = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)), inputs=None)
    day = ledger.summarize(day_of(ledger))
    got = trace(ledger, [first, second, day])
    assert [(i.seq, i.spans) for i in got[first].inputs] == [(1, None), (2, None), (5, None)]         # it does not say that a frame's text was not used either
    assert [(g.why, g.kinds) for g in got[first].gaps] == [(lineage.NOT_RECORDED, (VIDEO,)), (lineage.NOT_RECORDED, (screen.FRAME,))]
    assert not got[day].complete and [i.seq for i in got[day].inputs] == [1, 2, 5]
    assert not any(x.within({SCREEN, PHONE}) for x in got.values())
    assert set(affected(ledger, [3]).unresolved) == {first, day}      # the second hour is unknown too, but the file is not from its time
    assert set(affected(ledger, [6]).unresolved) == {second, day}     # this one can be what the second hour, and so the day, does not say


def test_a_failed_description_leaves_no_gap(ledger):
    doc = ledger.summarize(hour([seg([1, 2], 5, None, what=None)]))   # no text of a model went in: the frames are all there is, and only their time and window
    x = trace(ledger, [doc])[doc]
    assert x.complete and [i.spans for i in x.inputs] == [(), ()]


@pytest.mark.parametrize("given", [GIVEN, None], ids=["with inputs", "without them"])
def test_what_is_left_in_a_failed_description_is_not_given_to_the_model(ledger, given):
    """Details without a text. Nothing else takes such a row for a description, and the hour was given the details without saying what they came from. Now it is not, and says that
    something is wrong. A description that only failed says nothing and leaves nothing open, and one with a text is given with its details."""
    failed = seg([1, 2], 5, given, what=None)
    torn = hour([{**failed, "details": ["from-image-3"]}])
    docs = [ledger.summarize(torn), ledger.summarize(day_of(ledger))]
    assert torn.prompt() == hour([failed]).prompt() and "from-image-3" not in torn.prompt()
    assert all(numbers(x) == [1, 2] and {g.why for g in x.gaps} == {lineage.NOT_RECORDED} and not x.within({SCREEN}) for x in trace(ledger, docs).values())
    assert affected(ledger, [3]).made_from == () and set(affected(ledger, [3]).unresolved) == set(docs)
    for left, inputs in (({"details": None}, [1, 2]), ({"details": []}, [1, 2]), *([({"what": "写代码", "details": ["from-image-3"]}, [1, 2, 3])] if given else [])):
        ledger.summaries.clear()
        period = hour([{**failed, **left}])
        docs = [ledger.summarize(period), ledger.summarize(day_of(ledger))]
        assert all(x.within({SCREEN}) and numbers(x) == inputs for x in trace(ledger, docs).values()) and ("from-image-3" in period.prompt()) is (3 in inputs)
        assert affected(ledger, [3]) == lineage.Affected(tuple(sorted(docs)) if 3 in inputs else ())


def material(segs: list[dict], memos: list[dict], start: datetime = T, offset: int = 0) -> list[summary.Hour]:
    """The hour from this time, as summary._hours makes it from the rows of the tables."""
    rows = {q: [{**r, "at": start, "tz_offset_min": offset} for r in x] for q, x in ((summary._SEGMENTS_OF, segs), (summary._MEMOS_OF, memos))}
    return summary._hours(SimpleNamespace(execute=lambda sql, args: Rows(rows[sql])), [start])


def test_a_transcript_that_does_not_fit_its_memo_is_left_out_of_the_hour(ledger):
    """matches is voice.MATCH, which the database decides (tests/test_lineage_archive.py). Without it nobody can tell whose words these are, so the hour and the day do not have
    them and say so."""
    screen_, memo = seg([1, 2], 5, GIVEN), said(5, 20)
    for matches, inputs in ((True, [1, 2, 3, 5]), (False, [1, 2, 3])):
        ledger.summaries.clear()
        [period] = material([screen_], [{**memo, "matches": matches}])
        docs = [ledger.summarize(period), ledger.summarize(day_of(ledger))]
        assert ("周五交报告" in period.prompt()) is matches and ("memo_prompt" in ledger.summaries[0]["inputs"]) is matches
        assert all(numbers(x) == inputs and x.within({SCREEN, PHONE}) is matches for x in trace(ledger, docs).values())
        assert affected(ledger, [5]) == lineage.Affected(tuple(sorted(docs))) if matches else set(affected(ledger, [5]).unresolved) == set(docs)
    assert material([], [{**memo, "matches": False}]) == []            # nothing to write from
    [half] = material([seg([1, 2], 35, GIVEN)], [{**said(5, 10), "matches": False}], start=at(30), offset=330)
    assert not half.unmatched                                         # it belongs to the hour before


def test_the_older_program_cannot_leave_its_text_with_the_inputs_of_another(ledger):
    """It writes a text again, changes the time of the row, and leaves the column it does not know. The hour and day written from that row do not trust it either."""
    described = ledger.describe("f1", [1, 2], GIVEN, images=[1])
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    day = ledger.summarize(day_of(ledger))
    assert all(x.complete for x in trace(ledger, [described, first, day]).values())
    ledger.descriptions[0]["described_at"] = ledger.summaries[0]["summarized_at"] = at(600)
    got = trace(ledger, [described, first])
    assert [i.seq for i in got[described].inputs] == [1, 2] and got[first].inputs == () and not any(x.within({SCREEN, PHONE}) for x in got.values())
    assert set(affected(ledger, [3]).unresolved) == {described, first} and affected(ledger, [3]).made_from == (day,)
    again = ledger.summarize(day_of(ledger))
    assert not trace(ledger, [again])[again].complete


def test_a_document_that_does_not_exist_is_not_an_empty_lineage(ledger):
    docs = [(SCREEN, summary.HOUR, "not a time"), (SCREEN, summary.HOUR, summary.ext_id(T)), (SCREEN, screen.SEGMENT, "none"), (MAIL, "mail.message", "none"), (SECRETARY, FACT, "none")]
    got = trace(ledger, docs)
    assert set(got) == set(docs) and all(not x.complete and not x.within({x.doc[0]}) for x in got.values())
    assert trace(ledger, []) == {} and pieces(ledger, docs) == [] and affected(ledger, []) == lineage.Affected()


# ───────────── Scope ─────────────

def test_an_input_out_of_sight_is_a_gap_without_a_name(ledger):
    doc = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    ledger.visible = {SCREEN}
    x = trace(ledger, [doc])[doc]
    assert [i.seq for i in x.inputs] == [1, 2, 3] and x.gaps == (Gap(lineage.HIDDEN, known=True),)
    assert not x.within({SCREEN}) and PHONE not in repr(x) and "seq=5" not in repr(x) and "memo" not in repr(x)
    assert affected(ledger, [5]) == affected(ledger, [999]) == lineage.Affected()           # a hidden record answers like one that does not exist
    assert affected(ledger, [5, 1]) == affected(ledger, [1]) and affected(ledger, [1]).made_from == (doc,)
    ledger.visible = {PHONE}                                          # the summary itself is out of sight
    assert affected(ledger, [5]) == lineage.Affected() and not trace(ledger, [doc])[doc].complete


def test_an_erased_input_is_known_and_still_not_complete(ledger):
    doc = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    ledger.records[5]["erased"] = True
    x = trace(ledger, [doc])[doc]
    assert [i.seq for i in x.inputs] == [1, 2, 3, 5] and [g.why for g in x.gaps] == [lineage.ERASED] and not x.within({SCREEN, PHONE})
    assert affected(ledger, [5]).made_from == (doc,) and affected(ledger, [4]) == lineage.Affected()


# ───────────── Descriptions, transcripts ─────────────

def test_a_description_names_the_file_its_screenshot_came_from(ledger, monkeypatch):
    """What describe.build records, with a stand-in for the video and the model."""
    monkeypatch.setattr(describe.video, "read", lambda conn, blobs, sha: b"")
    monkeypatch.setattr(describe.video, "frame_jpeg", lambda data, index, width: b"")
    frames = [{"seq": 1, "t_event": at(5), "payload": {"text": "甲" * 50}, "blob": None, "mp4": "mp4-1", "offset_index": 4, "video_seq": 3},
              {"seq": 2, "t_event": at(5.5), "payload": {"text": "乙" * 900}, "blob": None, "mp4": None, "offset_index": None, "video_seq": None}]
    conn = SimpleNamespace(execute=lambda sql, args: Rows(frames if sql == describe._FRAMES else []))
    room = SimpleNamespace(room=lambda *a: describe.IMAGE_TOKENS + 1500, tokens=len)
    job = describe.build(conn, SimpleNamespace(vision=room, blobs=None), {**seg([1, 2], 5, None), "url": None})
    assert job.inputs["seqs"] == [1, 2, 3] and job.inputs["images"] == [{"seq": 1, "sha256": "mp4-1", "frame": 4, "video": 3}] and job.inputs["gaps"] == []
    [[seq, [[start, end]]]] = job.inputs["cut"]                       # the short frame is whole, the long one is not
    assert seq == 2 and start == 0 and 50 <= end < 900 and "乙" * end in job.content[-1]["text"] and "乙" * (end + 1) not in job.content[-1]["text"]

    doc = ledger.describe("f1", [1, 2], job.inputs, images=[1])
    x = trace(ledger, [doc])[doc]
    assert x.complete and [i.seq for i in x.inputs] == [1, 2, 3] and x.images[0]["sha256"] == "mp4-1" and x.inputs[1].spans == ((0, end),)
    assert affected(ledger, [3]).made_from == (doc,)                  # the MP4 file came in a new version


@pytest.mark.parametrize("inputs", [None, describe.inputs([1, 3], images=GIVEN["images"]), describe.inputs([1, 2]), stored(GIVEN, at(499)),
                                    {**GIVEN, "seqs": [1, 2]}, {**GIVEN, "files": []}, {**GIVEN, "cut": [[90, []]]}, {},
                                    {**GIVEN, "files": [None]}, {**GIVEN, "cut": [[1]]}, {**GIVEN, "gaps": [summary.DESCRIBED]},
                                    {**GIVEN, "cut": [[1, [[2, 1]]]]}, {**GIVEN, "cut": [[1, [[0, 1]]], [1, []]]},
                                    *(describe.inputs([1, 2, 3], files=[(3, "mp4-1")], images=[{**GIVEN["images"][0], **x}]) for x in (
                                        {"frame": -1}, {"frame": 2**31}, {"video": 0}, {"video": None, "frame": 4})),
                                    *(describe.inputs([1, 2, *more], images=GIVEN["images"], files=files) for more, files in (((7,), ()), ((5,), [(5, "audio")]), ((11,), ()), ((6,), ()))),
                                    describe.inputs([1, 2], images=[{**GIVEN["images"][0], "video": 2}]),
                                    describe.inputs([1, 2, 12], images=[{**GIVEN["images"][0], "video": 12}]), {**GIVEN, "left_out": [1]}],
                         ids=["before 037", "a frame short", "other pictures", "written again by the program before 037",
                              "the video record is missing", "a picture without its file", "an earlier frame is missing", "only the time",
                              "a file that is none", "a cut without its place", "it says itself that it is not whole",
                              "a part that ends before it begins", "a part and nothing of one frame",
                              "a picture before the first", "a picture after the last there can be", "a video no record has", "the fifth picture of a still one",
                              "a mail besides", "a memo besides", "a frame of another screen", "a frame of a later hour", "a video record that is a frame", "a video of another screen",
                              "frames left out, which only an hour has"])
def test_a_description_whose_record_does_not_fit_keeps_the_frames_of_its_row(ledger, inputs):
    ledger.add(11, "other:screen", screen.FRAME, "f1", at(4))
    ledger.add(12, "other:screen", VIDEO, "v2", at(5), end=at(5.5), files=["mp4-1"])
    doc = ledger.describe("f1", [1, 2], inputs, images=[1])
    x = trace(ledger, [doc])[doc]
    assert [i.seq for i in x.inputs] == [1, 2] and {g.why for g in x.gaps} == {lineage.NOT_RECORDED} and not x.within({SCREEN})
    assert list(affected(ledger, [3]).unresolved) == [doc]
    ledger.add(9, SCREEN, VIDEO, "v9", at(5), end=at(6), payload=holding("f13"))
    ledger.add(10, "other:screen", VIDEO, "v1", at(5), end=at(6), payload=holding("f1", "f2"))
    ledger.add(13, SCREEN, screen.FRAME, "f13", at(40))
    assert affected(ledger, [9, 10]) == lineage.Affected()            # it holds a frame of another time, or is from another source: ruled out

    first = ledger.summarize(hour([{**seg([1, 2], 5, inputs), "shown": [1]}]))           # an hour written from it judges it the same way
    x = trace(ledger, [first])[first]
    assert [i.seq for i in x.inputs] == [1, 2] and {g.why for g in x.gaps} == {lineage.NOT_RECORDED} and not x.within({SCREEN})
    assert set(affected(ledger, [3]).unresolved) == {doc, first}


@pytest.mark.parametrize("wrong", [3, 6, 910], ids=["the video record", "a frame of another segment", "no record"])
def test_a_picture_is_of_a_frame_that_was_described(ledger, wrong):
    """The column and inputs name the same wrong number, and the video record is still there. The hour and the day written from it say so too."""
    for n, inputs in ((1, [1, 2, 3]), (wrong, [1, 2])):
        ledger.descriptions.clear()
        ledger.summaries.clear()
        given = {**GIVEN, "images": [{**GIVEN["images"][0], "seq": n}]}
        docs = [ledger.describe("f1", [1, 2], given, images=[n]), ledger.summarize(hour([seg([1, 2], 5, given)])), ledger.summarize(day_of(ledger))]
        got, hit = trace(ledger, docs), affected(ledger, [3])
        assert all(numbers(x) == inputs and x.within({SCREEN}) is (n == 1) for x in got.values()) and [i["seq"] for i in got[docs[0]].images] == ([1] if n == 1 else [])
        assert (hit.made_from, set(hit.unresolved)) == ((tuple(sorted(docs)), set()) if n == 1 else ((), set(docs)))


def test_a_description_from_text_alone_needs_no_file(ledger):
    doc, old = ledger.describe("f1", [1, 2], describe.inputs([1, 2])), ledger.describe("f6", [6], None)
    assert trace(ledger, [doc])[doc].complete
    ledger.add(9, SCREEN, screen.FRAME, "f9", at(40))
    ledger.add(10, SCREEN, screen.FRAME, "f10", at(3))
    assert [g.kinds for g in trace(ledger, [old])[old].gaps] == [(screen.FRAME,)] and list(affected(ledger, [9]).unresolved) == [old]
    assert affected(ledger, [3]) == affected(ledger, [10]) == lineage.Affected()             # no file, and more than an hour before it


@pytest.mark.parametrize("lost", ["mp4-1", "audio"])
def test_a_file_that_is_gone_from_its_record_leaves_everything_read_from_it_incomplete(ledger, lost):
    """Only the reference in the ledger counts. A file of the same time on another record is no substitute."""
    described = ledger.describe("f1", [1, 2], GIVEN, images=[1])
    ledger.transcripts.append({"source_id": PHONE, "ext_id": "m1", "record_seq": 5, "audio_sha256": "audio", "model": "asr", "names_dict": "d"})
    transcript = PHONE, voice.TRANSCRIPT, "m1"
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    alone = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    day = ledger.summarize(day_of(ledger))
    docs = [described, transcript, first, alone, day]
    assert all(x.complete for x in trace(ledger, docs).values())
    owner = 3 if lost == "mp4-1" else 5
    ledger.records[owner]["files"] = []
    ledger.add(9, SCREEN if owner == 3 else PHONE, VIDEO if owner == 3 else voice.MEMO, "near", ledger.records[owner]["t_event"], files=[lost])
    got = trace(ledger, docs)
    want = {first, day, described if owner == 3 else transcript}
    assert {d for d, x in got.items() if not x.complete} == want and all(got[d].gaps == (Gap(lineage.FILE, known=True),) and not got[d].within({SCREEN, PHONE}) for d in want)
    assert set(affected(ledger, [owner]).made_from) == want and affected(ledger, [9]) == lineage.Affected()           # which record it was is still known
    ledger.records[owner]["files"] = ["another"]
    assert not trace(ledger, [first])[first].complete


@pytest.mark.parametrize("cut", [[], [[5, []]], [[5, [[0, 2], [3, 5]]]]], ids=["all of it", "nothing of it", "two parts"])
@pytest.mark.parametrize("attached", [True, False], ids=["the ledger has the files", "the ledger has lost them"])
@pytest.mark.parametrize("owner", [5, 3], ids=["memo", "video record"])
def test_what_was_read_through_a_file_counts_only_with_the_file(ledger, monkeypatch, owner, attached, cut):
    """A memo is used as its transcript and a video record as its pictures, so each is noted with the file. A record that leaves the file out says nothing about whether
    the ledger still has it, and nothing certain at all. With the file named, a ledger that lost it is a gap of that file only."""
    period = hour([seg([1, 2], 5, GIVEN)], [said(5, 20)])
    whole = stored({**WHOLE, "cut": cut})
    first, alone = ledger.summarize(period, inputs=whole), ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    ledger.index(first, 1, text="写代码")
    monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {("search_docs", first): (1, "写代码", None)})
    day = ledger.summarize(day_of(ledger))
    if not attached:
        ledger.records[owner]["files"] = []
    gaps = () if attached else (Gap(lineage.FILE, known=True),)
    got = trace(ledger, [first, alone, day])                          # the control: what the program writes
    assert [got[d].gaps for d in (first, alone, day)] == [gaps, (), gaps] and numbers(got[first]) == [1, 2, 3, 5] and numbers(got[day]) == [1, 2, 3, 5, 6]
    assert [p.lineage for p in pieces(ledger, [first])] == [got[first]] and affected(ledger, [owner]) == lineage.Affected(tuple(sorted([first, day])))

    row, kept = ledger.summaries[-1], ledger.summaries[-1]["inputs"]
    row["inputs"] = {**kept, "files": [x for x in kept["files"] if x[0] != owner]}           # the day itself was damaged, and the hour was not
    got = trace(ledger, [first, alone, day])
    assert got[day].inputs == () and {g.why for g in got[day].gaps} == {lineage.NOT_RECORDED} and got[first].gaps == gaps and got[alone].within({SCREEN})
    assert affected(ledger, [owner]).made_from == (first,) and list(affected(ledger, [owner]).unresolved) == [day]

    ledger.summaries[0]["inputs"] = {**whole, "files": [x for x in whole["files"] if x[0] != owner]}
    again = ledger.summarize(day_of(ledger))                          # the hour was damaged, and the day written again from it
    ledger.summaries.remove(row)
    got = trace(ledger, [first, alone, again])
    assert again == day and all(not got[d].inputs or numbers(got[d]) == [6] for d in (first, day)) and got[alone].within({SCREEN})
    assert all({g.why for g in got[d].gaps} == {lineage.NOT_RECORDED} and not got[d].within({SCREEN, PHONE}) for d in (first, day))
    assert [p.lineage for p in pieces(ledger, [first])] == [got[first]]
    for n in (owner, 2):
        hit = affected(ledger, [n])
        assert set(hit.unresolved) == {first, day} - set(hit.made_from) and day in hit.unresolved and not hit.settled


def test_a_description_that_names_a_video_record_and_no_picture_is_unknown(ledger):
    """The row says that it saw no picture. Then no video record can be among its inputs."""
    doc, other = ledger.describe("f1", [1, 2], describe.inputs([1, 2, 3])), ledger.describe("f6", [6], describe.inputs([6]))
    x = trace(ledger, [doc, other])
    assert numbers(x[doc]) == [1, 2] and {g.why for g in x[doc].gaps} == {lineage.NOT_RECORDED} and x[other].within({SCREEN})
    assert affected(ledger, [3]).made_from == ()


def test_a_screenshot_kept_with_its_frame_is_looked_for_there(ledger):
    given = describe.inputs([1, 2], images=[{"seq": 1, "sha256": "jpeg", "frame": 0, "video": None}])
    doc = ledger.describe("f1", [1, 2], given, images=[1])
    assert given["files"] == [[1, "jpeg"]] and [g.why for g in trace(ledger, [doc])[doc].gaps] == [lineage.FILE]
    ledger.records[1]["files"] = ["jpeg"]
    assert trace(ledger, [doc])[doc].complete


# ───────────── Which characters ─────────────

def built(texts: list[str], room: int, before: list[tuple[int, str]] = ()) -> describe.Job:
    """describe.build for frames 1, 2, … that show these texts. before: earlier frames of the same window."""
    frames = [{"seq": i, "t_event": at(5 + i / 10), "payload": {"text": x}, "blob": None, "mp4": None, "offset_index": None, "video_seq": None} for i, x in enumerate(texts, 1)]
    conn = SimpleNamespace(execute=lambda sql, args: Rows(frames if sql == describe._FRAMES else [{"seq": n, "text": x} for n, x in before]))
    vision = SimpleNamespace(room=lambda *a: room, tokens=len)
    return describe.build(conn, SimpleNamespace(vision=vision, blobs=None), {**seg(list(range(1, len(texts) + 1)), 5, None), "url": None})


def used(job: describe.Job, seq: int, text: str) -> str:
    """The text the spans of this frame point at."""
    cut = dict(job.inputs["cut"])
    return "\n".join(text[a:b] for a, b in cut[seq]) if seq in cut else text


@pytest.mark.parametrize("earlier_segment", [False, True])
def test_spans_point_into_the_text_of_the_frame_and_not_into_what_was_left_of_it(earlier_segment):
    """The frame repeats a line shown before. That line is left out before the text is cut, so what was given does not start at 0."""
    old, text = "甲" * 50, "甲" * 50 + "\n" + "乙" * 900
    seq, job = (1, built([text], 1500, [(90, old)])) if earlier_segment else (2, built([old, text], 1500))
    prompt = job.content[-1]["text"]
    [[start, end]] = dict(job.inputs["cut"])[seq]
    assert start == 51 and 51 < end < 951 and used(job, seq, text) == "乙" * prompt.count("乙") and (("甲" in prompt) is not earlier_segment)


def test_spans_give_back_exactly_the_text_that_was_sent():
    """Indents, blank lines, other line breaks, repeats and cuts, over synthetic screens."""
    rng = random.Random(33)
    for _ in range(300):
        texts = ["".join(rng.choice(["  ", "\t", ""]) + rng.choice("甲乙丙丁戊己庚辛") * rng.randrange(0, 60) + rng.choice(["\n", "\n\n", "\r\n", "\u2028", " \n"])
                         for _ in range(rng.randrange(0, 8))) for _ in range(rng.randrange(1, 5))]
        job = built(texts, rng.choice([700, 900, 100_000]) + 1000, [(90, texts[-1][:40])])
        sent = [x for i, text in enumerate(texts, 1) if (x := used(job, i, text))]
        assert all(x in job.content[-1]["text"] for x in sent)
        if "放不下" not in job.content[-1]["text"]:                      # nothing cut: the frames' parts, one after the other, are the whole material
            assert "\n".join(sent) in job.content[-1]["text"].replace("（没有新出现的字）", "") or not sent
        assert all(0 <= a < b <= len(texts[n - 1]) for n, spans in job.inputs["cut"] if n != 90 for a, b in spans)
        assert describe.recorded(stored(job.inputs), WRITTEN, range(1, len(texts) + 1), []) == stored(job.inputs)          # what the program writes can always be read


def test_a_frame_that_text_was_left_out_for_is_an_input_without_text(ledger):
    """Its text was not sent. If it changes, what is left out changes: a lookup from it has to find the description."""
    ledger.add(90, SCREEN, screen.FRAME, "f90", at(2))
    ledger.add(91, SCREEN, screen.FRAME, "f91", at(3))
    ledger.add(92, SCREEN, screen.FRAME, "f92", at(4))
    job = built(["甲" * 9 + "\n" + "乙" * 9, "乙" * 9], 100_000, [(90, "甲" * 9), (91, "甲" * 9 + "\n" + "丙"), (92, "丁")])
    assert job.inputs["seqs"] == [1, 2, 90] and dict(job.inputs["cut"]) == {1: [[10, 19]], 2: [], 90: []}
    doc = ledger.describe("f1", [1, 2], job.inputs)
    x = trace(ledger, [doc])[doc]
    assert x.complete and [(i.seq, i.spans) for i in x.inputs] == [(1, ((10, 19),)), (2, ()), (90, ())] and x.within({SCREEN})
    assert affected(ledger, [90]).made_from == affected(ledger, [2]).made_from == (doc,)
    assert affected(ledger, [91]) == affected(ledger, [92]) == lineage.Affected()            # frame 90 showed that line already, frame 92 none of it
    first = ledger.summarize(hour([seg([1, 2], 5, job.inputs)]))
    assert [(i.seq, i.spans) for i in trace(ledger, [first])[first].inputs] == [(1, ((10, 19),)), (2, ()), (90, ())]


FRAMES = {"none": [], "a memo besides": [1, 5], "a memo alone": [5], "the first is missing": [2], "one of another time": [1, 6], "one twice": [1, 1, 2],
          "not in order": [2, 1], "one of another screen": [1, 11], "a number without a record": [1, 999],
          "an empty place": [1, None], "the first place is empty": [None, 2], "one list inside another": [[1, 2]], "two inside another": [[1], [2]], "zero": [0, 1]}      # bigint[] takes all of these


@pytest.mark.parametrize("inputs", [None, GIVEN], ids=["before 037", "with inputs"])
@pytest.mark.parametrize("name", FRAMES)
def test_a_segment_is_cut_from_frames_of_its_screen_and_nothing_else(ledger, name, inputs):
    """Its row says which: the first gives it its name and its start, the last its end. The same for the description of it, whatever its inputs say."""
    ledger.add(11, "other:screen", screen.FRAME, "f2", at(5.5))
    docs = [ledger.segment("f1", [1, 2]), ledger.describe("f1", [1, 2], inputs, images=[1])]
    others = [ledger.segment("f6", [6]), ledger.describe("f6", [6], describe.inputs([6]))]
    whole = trace(ledger, docs + others)
    assert all(numbers(whole[d])[:2] == [1, 2] for d in docs) and whole[docs[0]].within({SCREEN}) and set(affected(ledger, [2]).made_from) == set(docs)
    ledger.segments[0]["frame_seqs"] = ledger.descriptions[0]["frame_seqs"] = FRAMES[name]
    for scope in (None, {SCREEN}):                                    # who sees the row sees every frame it can name, so the answer is the same, and tells nothing of the record
        ledger.visible = scope
        got = trace(ledger, docs + others)
        assert all(got[d].inputs == () and {g.why for g in got[d].gaps} == {lineage.NOT_RECORDED} and not got[d].within({SCREEN, PHONE}) for d in docs)
        assert all(got[d] == whole[d] and got[d].within({SCREEN}) for d in others)
        for n in (1, 2):                                              # what it was cut from is not cleared
            assert set(affected(ledger, [n]).unresolved) == set(docs) and not affected(ledger, [n]).made_from
        assert affected(ledger, [5, 7, 11, 999]) == lineage.Affected() and affected(ledger, [6]) == lineage.Affected(tuple(sorted(others)))


NO_NUMBERS = {"an empty place": [1, None], "one list inside another": [[1, 2]]}


@pytest.mark.parametrize("column", ["frame_seqs", "image_seqs"])
@pytest.mark.parametrize("wrong", NO_NUMBERS.values(), ids=NO_NUMBERS)
def test_a_column_that_is_no_list_of_numbers_stops_nothing(ledger, monkeypatch, wrong, column):
    """It interrupted every answer that touched the row, and the hour written again from it. The rows of an index, the hour and the day next to it are read as before."""
    doc = ledger.describe("f1", [1, 2], GIVEN, images=[1])
    first, other = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)])), ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    ledger.index(doc, 1)
    ledger.index(other, 6)
    whole = trace(ledger, [first, other])
    ledger.descriptions[0][column] = wrong
    # describe.docs writes a description only where its frames are those of the segment
    monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {} if column == "frame_seqs" else {("search_docs", doc): (1, "x", None)})
    x = trace(ledger, [doc, first, other])
    assert not x[doc].complete and {g.why for g in x[doc].gaps} == {lineage.NOT_RECORDED} and numbers(x[doc]) == ([] if column == "frame_seqs" else [1, 2])
    assert {d: x[d] for d in whole} == whole and [p.lineage.complete for p in pieces(ledger, [doc])] == [False]
    assert describe.recorded(stored(GIVEN), WRITTEN, wrong if column == "frame_seqs" else [1, 2], [1] if column == "frame_seqs" else wrong) is None
    hit = affected(ledger, [2])
    assert first in hit.made_from and doc in {*hit.made_from, *hit.unresolved} and doc in affected(ledger, [3]).unresolved and hit.settled is (column == "image_seqs")


@pytest.mark.parametrize("what", ["写代码", None], ids=["described", "not described"])
def test_an_hour_written_again_next_to_a_segment_that_cannot_be_read(ledger, what):
    """What is known goes in, with the first frame, by which the segment was found. The hour says that the rest can be any record of its time. The control can be read."""
    ledger.add(8, SCREEN, screen.FRAME, "f8", at(40))
    ledger.add(9, SCREEN, screen.FRAME, "f9", at(40.5))
    good, other = seg([1, 2], 5, GIVEN, what), seg([8, 9], 40, describe.inputs([8, 9]), what)
    for segs in ([good, {**other, "frame_seqs": [8, None]}], [{**other, "frame_seqs": [8, None]}]):       # the second hour has nothing else, and its row names that frame
        ledger.summaries.clear()
        period = hour(segs, [said(5, 20)])
        doc = ledger.summarize(period)
        x = trace(ledger, [doc])[doc]
        known = sorted({n for s in segs for n in s["frame_seqs"] if n} | {5} | ({3} if what and good in segs else set()))
        assert numbers(x) == known and not x.within({SCREEN, PHONE}) and set(ledger.summaries[0]["inputs"]["gaps"]) == {summary.SUMMED, *([summary.DESCRIBED] if what else [])}
        assert all(affected(ledger, [n]).made_from == (doc,) for n in known) and list(affected(ledger, [9]).unresolved) == [doc] and affected(ledger, [7]) == lineage.Affected()
        assert period.left_out(0) == [n for n in known if n not in (3, 5)]
    ledger.summaries.clear()
    control = ledger.summarize(hour([good, other], [said(5, 20)]))
    assert trace(ledger, [control])[control].complete


@pytest.mark.parametrize(("wrong", "first"), [([1, None], 1), ([[1, 2]], None), ([], None)], ids=["an empty place", "one list inside another", "none"])
def test_a_description_whose_frames_cannot_be_read_is_removed_with_the_other_old_ones(monkeypatch, wrong, first):
    """The projector that takes away what no longer fits the segments (describe.ScreenDescriptionsProjector.flush) stopped at a list inside another and at no
    frame at all, so these stayed for ever. first is what PostgreSQL gives for frame_seqs[1]."""
    done = []

    class Cursor:
        def execute(self, sql, args):
            done.append((sql.split()[0], args))
            return [{"ext_id": "f1", "frame_seqs": wrong, "first": first}, {"ext_id": "f6", "frame_seqs": [6], "first": 6}, {"ext_id": "f7", "frame_seqs": [7], "first": 7}] if sql.startswith("SELECT") else None
    monkeypatch.setattr(screen, "segments", lambda cur, source, start: [SimpleNamespace(ext_id="f1", frames=[1, 2]), SimpleNamespace(ext_id="f6", frames=[6])])
    projector = describe.ScreenDescriptionsProjector()
    projector._touched.add_bucket(SCREEN, T)
    projector.flush(Cursor())
    assert [args[-1] for word, args in done if word == "DELETE"] == [["f1", "f7"], [first, 7]]


@pytest.mark.parametrize("inputs", [None, GIVEN], ids=["before 037", "with inputs"])
@pytest.mark.parametrize("damage", [{"frame_seqs": [1]}, {"t_start": at(3)}, {"t_end": at(9)}, {"t_start": at(-3000), "t_end": at(-2999)}],
                         ids=["the last is missing", "an earlier start", "a later end", "another day"])
def test_a_segment_reaches_from_its_first_frame_to_its_last(ledger, damage, inputs):
    """The frames it names can be its own. What is between them and its times is missing, or the times are wrong. So these count, and others may."""
    docs = [ledger.segment("f1", [1, 2]), ledger.describe("f1", [1, 2], inputs, images=[1])]
    ledger.segments[0].update(damage)
    ledger.descriptions[0].update(damage)
    ledger.add(8, SCREEN, screen.FRAME, "f8", ledger.segments[0]["t_end"])
    got = trace(ledger, docs)
    assert all(numbers(x) == ledger.segments[0]["frame_seqs"] and {g.why for g in x.gaps} == {lineage.NOT_RECORDED} and not x.within({SCREEN}) for x in got.values())
    assert affected(ledger, [1]).made_from == tuple(sorted(docs)) and set(affected(ledger, [8]).unresolved) == set(docs)
    hit = affected(ledger, [2])
    assert {*hit.made_from, *hit.unresolved} == set(docs) and hit.settled is ("frame_seqs" not in damage)


@pytest.mark.parametrize(("seq", "right"), [(5, True), (7, False), (1, False), (8, False), (999, False)], ids=["its memo", "a mail", "a frame", "another memo", "no record"])
def test_a_transcript_is_of_the_memo_it_is_named_after(ledger, seq, right):
    """Each of them has the same recording: the file does not tell whose words these are."""
    ledger.records[7]["files"] = ledger.records[1]["files"] = ["audio"]
    ledger.add(8, PHONE, voice.MEMO, "m2", at(20), files=["audio"])
    ledger.transcripts += [{"source_id": PHONE, "ext_id": x, "record_seq": n, "audio_sha256": "audio", "model": "asr", "names_dict": "d"} for x, n in (("m1", seq), ("m2", 8))]
    doc, other = (PHONE, voice.TRANSCRIPT, "m1"), (PHONE, voice.TRANSCRIPT, "m2")
    got = trace(ledger, [doc, other])
    assert got[other].within({PHONE}) and got[doc].within({PHONE}) is right and numbers(got[doc]) == ([5] if right else [])
    assert right or got[doc].gaps == (Gap(lineage.NOT_RECORDED, (voice.MEMO,), PHONE, "m1"),)
    assert affected(ledger, [5]) == lineage.Affected((doc,) if right else (), {} if right else {doc: got[doc].gaps})
    assert affected(ledger, [1, 7]) == lineage.Affected() and affected(ledger, [8]) == lineage.Affected((other,))


def test_a_transcript_comes_from_one_version_and_its_recording(ledger):
    ledger.transcripts.append({"source_id": PHONE, "ext_id": "m1", "record_seq": 5, "audio_sha256": "audio", "model": "asr", "names_dict": "d"})
    doc = PHONE, voice.TRANSCRIPT, "m1"
    x = trace(ledger, [doc])[doc]
    assert x.complete and [(i.seq, i.files) for i in x.inputs] == [(5, ("audio",))] and x.process == {"model": "asr", "names": "d"}
    assert affected(ledger, [4]) == lineage.Affected() and affected(ledger, [5]).made_from == (doc,)


# ───────────── Fragments, vectors, events ─────────────

def test_pieces_say_which_characters_they_hold(ledger):
    doc = MAIL, "mail.message", "<a@example.com>"
    text = "".join(chr(0x4E00 + i % 5000) for i in range(9000))
    for i, x in enumerate(cjk.segments(text)):
        ledger.index(doc, 7, part=i, text=x)
    for i, x in enumerate(vectors.split_chunks(text, 800, 100)):
        ledger.index(doc, 7, "chunks", i, x, "space-1")
    ledger.index(doc, 7, "events", 31, None, "jsonld@2")
    ledger.projections = [{"name": "vectors", "version": 9, "fingerprint": "space-1|chunks=800/100/v2|screen=v1"}]
    got = pieces(ledger, [doc])
    assert [p.table for p in got].count("search_docs") == 3 and all(p.lineage.complete and [i.seq for i in p.lineage.inputs] == [7] for p in got)
    for p, r in zip(got, ledger.rows):
        assert r["text"] is None or text[slice(*p.span)] == r["text"]
    vector, event = got[3], got[-1]
    assert vector.text_sha256 == sha256(text[:800].encode()).hexdigest() and vector.made_by == "space-1" and vector.lineage.inputs[0].files == ("pdf",)
    assert (event.table, event.part, event.span, event.made_by) == ("events", 31, None, "jsonld@2")
    assert affected(ledger, [7]).made_from == (doc,)

    ledger.projections[0]["fingerprint"] = "space-1"                  # the size of the pieces is not known: the source is, the characters are not
    assert [p.span for p in pieces(ledger, [doc]) if p.table == "chunks"] == [None] * vectors.split_chunks(text, 800, 100).__len__()


@pytest.mark.parametrize("text", ["\n  abc", "abc \n", " \n" + "".join(chr(0x4E00 + i) for i in range(1700)) + "\n\n"], ids=["before it", "after it", "around several pieces"])
def test_the_characters_of_a_vector_are_counted_without_the_white_space_around_the_text(ledger, text):
    """split_chunks strips the text before it cuts. The span is a position in what is left, not in the text as it came. Full text keeps it as it is."""
    doc = MAIL, "mail.message", "<a@example.com>"
    ledger.projections = [{"name": "vectors", "version": 9, "fingerprint": "space-1|chunks=800/100/v2|screen=v1"}]
    for tab, parts in (("search_docs", cjk.segments(text)), ("chunks", vectors.split_chunks(text, 800, 100))):
        for i, x in enumerate(parts):
            ledger.index(doc, 7, tab, i, x)
    of = {"search_docs": text, "chunks": text.strip()}
    got = pieces(ledger, [doc])
    assert [of[p.table][slice(*p.span)] for p in got] == [r["text"] for r in ledger.rows] and {p.table for p in got} == {*of}
    assert next(p.span for p in got if p.table == "chunks") == (0, min(800, len(text.strip()))) and max(p.span[1] for p in got if p.table == "chunks") == len(text.strip())


@pytest.mark.parametrize("tab", ["search_docs", "chunks", "events"])
@pytest.mark.parametrize("wrong", [1, 5, 8, 999], ids=["a frame", "a memo", "another mail", "no record"])
def test_a_row_of_a_mail_names_that_mail(ledger, wrong, tab):
    """The name of the row still says which record it holds, and the number no longer says which version."""
    ledger.add(8, MAIL, "mail.message", "<b@example.com>", at(30))
    doc, other = (MAIL, "mail.message", "<a@example.com>"), (MAIL, "mail.message", "<b@example.com>")
    ledger.index(doc, wrong, tab)
    ledger.index(other, 8, tab)
    gap = Gap(lineage.NOT_RECORDED, ("mail.message",), *doc[::2])
    x = trace(ledger, [doc, other])
    assert x[doc].inputs == () and x[doc].gaps == (gap,) and not x[doc].within({MAIL, SCREEN, PHONE}) and x[other].within({MAIL})
    assert [(p.lineage.inputs, p.lineage.gaps) for p in pieces(ledger, [doc])] == [((), (gap,))] and pieces(ledger, [other])[0].lineage.within({MAIL})
    assert affected(ledger, [7]) == lineage.Affected(unresolved={doc: (gap,)}) and affected(ledger, [1, 5]) == lineage.Affected() and affected(ledger, [8]).made_from == (other,)
    ledger.rows[0]["record_seq"] = 7
    assert trace(ledger, [doc])[doc].within({MAIL}) and affected(ledger, [7]).made_from == (doc,)


def test_a_message_of_the_screen_is_named_by_what_it_says(ledger):
    """The control: here the name of the row is not that of the record, and still one record is all of it."""
    ledger.add(8, SCREEN, screen.MESSAGE, "item-1", at(5))
    doc = SCREEN, screen.MESSAGE, "the fingerprint of its words"
    ledger.index(doc, 8)
    assert trace(ledger, [doc])[doc].within({SCREEN}) and pieces(ledger, [doc])[0].lineage.complete and affected(ledger, [8]) == lineage.Affected((doc,))
    ledger.rows[0]["record_seq"] = 1
    assert trace(ledger, [doc])[doc].gaps == (Gap(lineage.NOT_RECORDED, (screen.MESSAGE,), SCREEN),) and affected(ledger, [1]) == lineage.Affected()


@pytest.mark.parametrize("kind", [screen.SEGMENT, voice.TRANSCRIPT, errand.DOC, summary.HOUR])
def test_an_old_row_brings_only_a_record_it_can_have_been_made_from(ledger, monkeypatch, kind):
    """The text of the row is not that of the document now. What is left is the record it names, if that can be one of its own."""
    monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {})
    ledger.add(11, errand.SOURCE, errand.SAID, "e1/1", at(20), payload={"said": "订票"})
    source_, ext_id, right = {screen.SEGMENT: (SCREEN, "f1", 1), voice.TRANSCRIPT: (PHONE, "m1", 4), errand.DOC: (errand.SOURCE, "e1", 11), summary.HOUR: (SCREEN, summary.ext_id(T), 1)}[kind]
    doc = source_, kind, ext_id
    for n in (right, 7, 6, 999):
        ledger.rows = []
        ledger.index(doc, n)
        [p] = pieces(ledger, [doc])
        assert numbers(p.lineage) == ([n] if n == right else []) and p.lineage.gaps == (Gap(lineage.STALE),) and (doc in affected(ledger, [n]).made_from) is (n == right)


def test_a_row_that_was_not_written_again_yet_names_its_own_version(ledger):
    doc = PHONE, voice.MEMO, "m1"
    ledger.index(doc, 4)
    ledger.index(doc, 5, "chunks", text="y")
    ledger.behind = [{"name": "search"}]
    assert [[i.seq for i in p.lineage.inputs] for p in pieces(ledger, [doc])] == [[4], [5]]
    got = affected(ledger, [4])
    assert got.made_from == (doc,) and got.behind == ("search",) and not got.settled


def test_a_piece_of_an_hour_comes_from_all_of_it_or_says_it_is_old(ledger, monkeypatch):
    doc = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    ledger.index(doc, 1, text="2026-12-08\n写代码")
    ledger.index(doc, 1, "chunks", text="2026-12-08\n别的")
    ledger.projections = [{"name": "vectors", "version": 9, "fingerprint": "s|chunks=800/100/v2"}]
    monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {(t, doc): (1, "2026-12-08\n写代码", None) for t in ("search_docs", "chunks")})
    fresh, old = pieces(ledger, [doc])
    assert fresh.lineage.complete and fresh.span == (0, 14) and fresh.lineage.sources == {SCREEN, PHONE}
    assert [g.why for g in old.lineage.gaps] == [lineage.STALE] and old.span is None and not old.lineage.within({SCREEN, PHONE})
    assert [i.seq for i in old.lineage.inputs] == [1] and old.lineage.process == {}          # the record the row names, not the sources of the new text
    ledger.summaries[0]["inputs"]["cut"] = NO_PARTS["a part and nothing"]                    # what cannot be read for the hour is not known for its rows
    assert [(p.lineage.inputs == (), [g.why for g in p.lineage.gaps]) for p in pieces(ledger, [doc])] == [(True, [lineage.NOT_RECORDED] * 2), (False, [lineage.STALE])]


def test_the_same_text_in_an_index_that_is_behind_is_not_the_same_source(ledger, monkeypatch):
    """The hour was written again from a new version of the memo, word for word the same. The index has not read that yet: its row is from the old one."""
    doc = ledger.summarize(hour([seg([1, 2], 5, GIVEN)], [said(5, 20)]))
    ledger.index(doc, 1, text="写代码")
    ledger.index(doc, 1, "chunks", text="写代码")
    ledger.projections = [{"name": "vectors", "version": 9, "fingerprint": "s|chunks=800/100/v2"}]
    monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {(t, doc): (1, "写代码", None) for t in ("search_docs", "chunks")})
    ledger.unread = {("search", SCREEN, T), ("vectors", SCREEN, at(10)), ("vectors", PHONE, T)}          # the vectors are behind too, elsewhere
    behind, fresh = pieces(ledger, [doc])
    assert behind.lineage.gaps == (Gap(lineage.STALE),) and [i.seq for i in behind.lineage.inputs] == [1] and PHONE not in repr(behind)
    assert fresh.lineage.complete and fresh.lineage.sources == {SCREEN, PHONE}


def test_the_record_a_day_is_found_by_is_not_what_it_was_made_from(ledger, monkeypatch):
    """The first hour had a memo and failed, the second was written from frame 6. The row of the day names the memo, because its first hour begins there."""
    ledger.summarize(hour([], [said(5, 20)]), summary=None)
    second = ledger.summarize(hour([seg([6], 65, describe.inputs([6]))], start=at(60)))
    day = ledger.summarize(day_of(ledger, PHONE))
    assert ledger.summaries[-1]["seq"] == 5 and numbers(trace(ledger, [day])[day]) == [6]
    before = affected(ledger, [5]), affected(ledger, [6])
    assert before == (lineage.Affected(), lineage.Affected(made_from=tuple(sorted([day, second]))))

    ledger.index(day, 5, text="2026-12-08\n写代码")
    ledger.index(day, 5, "chunks", text="2026-12-08\n写代码")
    ledger.projections = [{"name": "vectors", "version": 9, "fingerprint": "s|chunks=800/100/v2"}]
    monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {(t, day): (5, "2026-12-08\n写代码", None) for t in ("search_docs", "chunks")})
    assert all(p.lineage.complete and numbers(p.lineage) == [6] for p in pieces(ledger, [day])) and (affected(ledger, [5]), affected(ledger, [6])) == before
    ledger.add(8, PHONE, voice.MEMO, "m1", at(20))                    # the memo came again
    assert affected(ledger, earlier(ledger, [8])) == lineage.Affected()

    ledger.unread = {("search", PHONE, T)}                            # an older text of this day can be in the index, from when the first hour had not failed
    old, fresh = sorted(pieces(ledger, [day]), key=lambda p: p.lineage.complete)
    assert fresh.lineage.complete and old.lineage.inputs == () and old.lineage.gaps == (Gap(lineage.STALE),) and not old.lineage.within({PHONE, SCREEN})
    assert affected(ledger, [5]) == lineage.Affected(unresolved={day: (Gap(lineage.STALE),)}) and affected(ledger, [6]).made_from == tuple(sorted([day, second]))
    ledger.unread, ledger.rows[1]["text"] = set(), "2026-12-08\n别的"
    assert affected(ledger, [5]).unresolved == {day: (Gap(lineage.STALE),)}

    ledger.summaries[-1]["inputs"] = None                             # a day that does not say what it was made from: possible, still not certain
    ledger.rows[1]["text"] = ledger.rows[0]["text"]
    got = affected(ledger, [5])
    assert got.made_from == () and {g.why for g in got.unresolved[day]} == {lineage.NOT_RECORDED}


def test_the_record_an_hour_is_found_by_is_always_one_it_was_made_from(ledger):
    """The control: every other row names a record its text came from, also when the row is an old one."""
    first = ledger.summarize(hour([seg([1, 2], 5, GIVEN)]))
    ledger.index(first, 4, text="the text before this one, from the memo alone")
    assert affected(ledger, [4]).made_from == (first,) and affected(ledger, [5]) == lineage.Affected()


def test_a_piece_of_a_segment_has_the_frames_the_ledger_has_now(ledger, monkeypatch):
    doc = ledger.segment("f1", [1, 2])
    ledger.index(doc, 1, text="甲")
    for frames, complete in (([1, 2], True), ([1, 8], False)):       # the second frame has a new version with the same text, and the table of segments is behind
        monkeypatch.setattr(lineage, "_texts", lambda conn, rows: {("search_docs", doc): (1, "甲", frames)})
        [p] = pieces(ledger, [doc])
        assert p.lineage.complete is complete and [i.seq for i in p.lineage.inputs] == ([1, 2] if complete else [1])


def test_the_document_of_an_errand_names_every_record_written_into_it(ledger):
    for seq, id, text in ((11, "e1/1", "订票"), (12, "e1/2", "要靠窗的"), (13, "e2/1", "退票")):
        ledger.add(seq, errand.SOURCE, errand.SAID, id, at(50), payload={"said": text})
    doc, other = ((errand.SOURCE, errand.DOC, i) for i in ("e1", "e2"))
    [(head, title, body)] = errand.docs(ledger, ["e1"])
    ledger.index(doc, head["seq"], text=f"{title}\n{body}")
    assert head["seq"] == 12 and [i.seq for i in trace(ledger, [doc])[doc].inputs] == [11, 12]         # its row names the last one only
    assert affected(ledger, [11]).made_from == (doc,) and affected(ledger, [13]).made_from == (other,)
    [p] = pieces(ledger, [doc])
    assert p.lineage.complete and p.span == (0, len(title) + 1 + len(body))
    ledger.records[11]["payload"] = {"said": "改成退票"}
    assert [g.why for g in pieces(ledger, [doc])[0].lineage.gaps] == [lineage.STALE]


# ───────────── What an errand quotes ─────────────

E1, E2, E3 = ((errand.SOURCE, errand.DOC, i) for i in ("e1", "e2", "e3"))
BOTH = {errand.SOURCE, SECRETARY}


def line(ledger: Ledger, seq: int, text: str, *sources, id: str = "f1", t: datetime | None = None, kind: str = FACT) -> list:
    """One version of a remembered line, written at the minute of its number. Returns what the host notes when it gives this version to a model."""
    t = t or at(seq)
    ledger.add(seq, SECRETARY, kind, id, t, payload={"line": text, "created_ms": ms(at(30)), "origin": {"by": "written"}, "status": "active", "seen": consent.pack(set(sources))})
    return [id, ms(at(30)), ms(t)]


def quote(text: str, id: str = "f1", **more) -> dict:
    return {"id": id, "line": text, **more}


def step(ledger: Ledger, seq: int, ext_id: str, *quotes, reads=(), **changed) -> tuple:
    """A box that was filled in, as errand/gate.py records it. A field given as ... is left out."""
    p = {"state": "done", "do": "fill", "cell": "基本信息|姓", "on": "姓", "value": "ZHANG", "basis": "about_me", "exact": True, "source": "f1", "why": None,
         "cites": list(quotes), "memory_reads": list(reads), **changed}
    ledger.add(seq, errand.SOURCE, errand.STEP, ext_id, at(seq), payload={k: v for k, v in p.items() if v is not ...})
    return errand.SOURCE, errand.DOC, errand.id_of(ext_id)


def numbers(x: lineage.Lineage) -> list[int]:
    return [i.seq for i in x.inputs]


def test_an_errand_that_quotes_a_remembered_line_comes_from_that_line_too(ledger):
    read = line(ledger, 30, "ZHANG")
    line(ledger, 31, "LI", id="f2")
    step(ledger, 40, "e1/t1", quote("ZHANG"), reads=[read])
    step(ledger, 41, "e2/t1", {"line": "姓"}, basis="page")           # the control quotes a page, and nothing was read to it
    for doc in (E1, E2):
        [(head, title, body)] = errand.docs(ledger, [doc[2]])
        ledger.index(doc, head["seq"], text=f"{title}\n{body}")
    assert "f1「ZHANG」" in ledger.rows[0]["text"] and 30 in {s.seq for s in consent.errand_sources(ledger, "e1") if isinstance(s, consent.Used)}

    x = trace(ledger, [E1, E2])
    assert x[E1].complete and numbers(x[E1]) == [30, 40] and x[E1].within(BOTH) and not x[E1].within({errand.SOURCE}) and not x[E1].within({SECRETARY})
    assert x[E2].complete and numbers(x[E2]) == [41] and x[E2].within({errand.SOURCE})
    assert {p.lineage.doc: p.lineage for p in pieces(ledger, [E1, E2])} == x and all(p.span for p in pieces(ledger, [E1, E2]))
    got = affected(ledger, [30])
    assert got.made_from == (E1,) and got.settled and affected(ledger, [31]) == lineage.Affected()

    ledger.visible = {errand.SOURCE}                                  # who sees only errands learns that something is missing, not what
    x = trace(ledger, [E1, E2])
    assert x[E1].gaps == (Gap(lineage.HIDDEN),) and numbers(x[E1]) == [40] and not x[E1].within(BOTH) and SECRETARY not in repr(x[E1]) and "f1" not in repr(x[E1])
    assert {p.lineage.doc: p.lineage for p in pieces(ledger, [E1, E2])} == x and x[E2].within({errand.SOURCE})
    assert affected(ledger, [30]) == affected(ledger, [999]) == lineage.Affected()


def test_a_quoted_line_brings_what_it_came_from(ledger):
    """The line was taken from a mail. Who may see the mail and not the line is not told about it, and the mail is not ruled out either."""
    read = line(ledger, 30, "ZHANG", source("mail.message", 7, at(30)))
    step(ledger, 40, "e1/t1", quote("ZHANG"), reads=[read])
    x = trace(ledger, [E1])[E1]
    assert x.complete and numbers(x) == [7, 30, 40] and x.sources == {*BOTH, MAIL} and not x.within(BOTH)
    assert affected(ledger, [7]).made_from == (E1, (SECRETARY, FACT, "f1")) and affected(ledger, [6]) == lineage.Affected()
    ledger.visible = {errand.SOURCE, MAIL}
    assert affected(ledger, [7]) == lineage.Affected(unresolved={E1: (Gap(lineage.HIDDEN),)})
    ledger.visible = BOTH                                             # the line is in sight, the mail is not
    x = trace(ledger, [E1])[E1]
    assert numbers(x) == [30, 40] and x.gaps == (Gap(lineage.HIDDEN, known=True),) and MAIL not in repr(x) and affected(ledger, [7]) == lineage.Affected()


def test_a_line_that_several_versions_have_is_the_one_that_was_given(ledger):
    """The first and the third version read the same. Only what the host noted tells them apart. Without it neither is named, and neither is ruled out."""
    first, second, third = (line(ledger, n, x, *s) for n, x, s in ((30, "ZHANG", [source("mail.message", 7, at(30))]), (31, "LI", ()),
                                                                 (32, "ZHANG", [source("mail.message", 7, at(30)), source(screen.FRAME, 6, at(65))])))
    step(ledger, 40, "e1/t1", quote("ZHANG"), reads=[first])
    line(ledger, 50, "ZHANG")                                         # written after the step
    x = trace(ledger, [E1])[E1]
    assert x.complete and [(i.seq, i.superseded) for i in x.inputs] == [(7, False), (30, True), (40, False)]
    assert affected(ledger, [30]).made_from == (E1,) and all(E1 not in {*(a := affected(ledger, [n])).made_from, *a.unresolved} for n in (31, 32, 50, 6))

    p = ledger.records[40]["payload"]
    p["memory_reads"] = []                                            # the citation can say it itself: errand/gate.py writes the times next to the line
    p["cites"] = [quote("ZHANG", created_ms=third[1], changed_ms=third[2])]
    x = trace(ledger, [E1])[E1]
    assert x.complete and numbers(x) == [6, 7, 32, 40]
    p["cites"] = [quote("ZHANG")]                                     # now nothing does
    x = trace(ledger, [E1])[E1]
    assert not x.complete and numbers(x) == [7, 40] and not x.within({*BOTH, MAIL, SCREEN})        # the mail was used either way
    assert set(x.gaps) == {Gap(lineage.VERSION, (FACT,), SECRETARY, "f1"), Gap(lineage.VERSION, (screen.FRAME,), SCREEN, "f6")}
    assert affected(ledger, [7]).made_from == (E1,)
    for n in (30, 32, 6):
        got = affected(ledger, [n])
        assert E1 not in got.made_from and [g.why for g in got.unresolved[E1]] == [lineage.VERSION] and not got.settled
    assert affected(ledger, [50]) == affected(ledger, [1]) == affected(ledger, [1, 50]) == lineage.Affected()          # too late, and another frame

    p["cites"], p["memory_reads"] = [quote("LI")], [second, third]    # read twice, once each: both were given
    assert numbers(trace(ledger, [E1])[E1]) == [6, 7, 31, 32, 40]


FIRST_AT, SECOND_AT = ms(at(30)), ms(at(31))
CONTRADICTED = {                                                      # the times next to a quoted line, where no version has this line and these times
    "the times of another version": ({"created_ms": FIRST_AT, "changed_ms": SECOND_AT}, lineage.LOST),
    "times nobody wrote": ({"created_ms": FIRST_AT, "changed_ms": FIRST_AT + 1}, lineage.LOST),
    "made at another time": ({"created_ms": FIRST_AT + 1, "changed_ms": FIRST_AT}, lineage.LOST),
    "one time only": ({"changed_ms": FIRST_AT}, lineage.UNCLEAR),
    "the other one only": ({"created_ms": FIRST_AT}, lineage.UNCLEAR),
    "times that are none": ({"created_ms": None, "changed_ms": None}, lineage.UNCLEAR),
    "a time as text": ({"created_ms": FIRST_AT, "changed_ms": str(FIRST_AT)}, lineage.UNCLEAR),
}


@pytest.mark.parametrize("given", [False, True], ids=["nothing else read", "one version given"])
@pytest.mark.parametrize("name", CONTRADICTED)
def test_a_quote_whose_line_and_times_do_not_fit_names_no_version(ledger, name, given):
    """The gate writes the line and both times together. If they do not fit, any of them can be wrong: the same line in another version proves nothing.
    What the host noted next to it still counts, and so does an errand whose quote fits."""
    times, why = CONTRADICTED[name]
    read = line(ledger, 30, "ZHANG", source("mail.message", 7, at(30)))
    line(ledger, 31, "LI")
    step(ledger, 40, "e1/t1", quote("ZHANG", **times), reads=[read] if given else [])
    step(ledger, 41, "e2/t1", quote("ZHANG", created_ms=FIRST_AT, changed_ms=FIRST_AT))
    line(ledger, 50, "ZHANG")
    x = trace(ledger, [E1, E2])
    assert numbers(x[E1]) == ([7, 30, 40] if given else [40]) and x[E1].gaps == (Gap(why),) and not x[E1].within({*BOTH, MAIL})
    assert numbers(x[E2]) == [7, 30, 41] and x[E2].within({*BOTH, MAIL})
    for n in (7, 30):                                                 # the first version, and the mail it was taken from
        got = affected(ledger, [n])
        assert E2 in got.made_from and (E1 in got.made_from) is given and got.unresolved == ({} if given else {E1: (Gap(why),)})
    assert affected(ledger, [31]) == lineage.Affected(unresolved={E1: (Gap(why),)}) and affected(ledger, [50]) == lineage.Affected()


def test_a_quote_that_does_not_fit_tells_nothing_to_who_may_not_see_the_line(ledger):
    line(ledger, 30, "ZHANG")
    step(ledger, 40, "e1/t1", quote("ZHANG", created_ms=FIRST_AT, changed_ms=SECOND_AT))
    step(ledger, 41, "e2/t1", quote("ZHANG", created_ms=FIRST_AT, changed_ms=FIRST_AT))
    ledger.visible = {errand.SOURCE}
    assert [x.gaps for x in trace(ledger, [E1, E2]).values()] == [(Gap(lineage.HIDDEN),)] * 2


def test_two_versions_of_one_moment_are_not_told_apart_by_a_guess(ledger):
    read = line(ledger, 30, "ZHANG", t=at(30))
    line(ledger, 31, "LI", t=at(30))
    step(ledger, 40, "e1/t1", reads=[read], basis="guess")
    x = trace(ledger, [E1])[E1]
    assert numbers(x) == [40] and x.gaps == (Gap(lineage.VERSION, (FACT,), SECRETARY, "f1"),) and list(affected(ledger, [31]).unresolved) == [E1]
    ledger.records[40]["payload"] |= {"basis": "about_me", "cites": [quote("LI")]}          # one of the two is quoted, the other may have been read as well
    assert affected(ledger, [31]).made_from == (E1,) and list(affected(ledger, [30]).unresolved) == [E1]


def test_only_the_records_in_the_document_count(ledger):
    """The step was done again with another line. The document has the second one only."""
    step_reads = [line(ledger, 30, "ZHANG"), line(ledger, 31, "LI", id="f2")]
    step(ledger, 40, "e1/t1", quote("ZHANG"), reads=step_reads[:1])
    step(ledger, 41, "e1/t1", quote("LI", "f2"), reads=step_reads[1:], value="LI", source="f2")
    x = trace(ledger, [E1])[E1]
    assert x.complete and numbers(x) == [31, 41] and affected(ledger, [30]) == affected(ledger, [40]) == lineage.Affected()


def test_an_errand_that_quotes_a_record_by_its_number(ledger):
    """As steps did before memory_reads. That one record is certain, what else was read is not known."""
    step(ledger, 40, "e1/t1", {"found": "mcp__local-helper__search", "seq": 7, "line": "ZHANG"}, basis="found", memory_reads=...)
    x = trace(ledger, [E1])[E1]
    assert numbers(x) == [7, 40] and x.sources == {errand.SOURCE, MAIL} and x.gaps == (Gap(lineage.UNCLEAR),)
    assert affected(ledger, [7]).made_from == (E1,) and list(affected(ledger, [6]).unresolved) == [E1]


def found(seq, **more) -> dict:
    """What a search of the ledger gave, as steps quoted it before memory_reads."""
    return {"found": "mcp__local-helper__search", "seq": seq, "line": "ZHANG", **more}


NEVER_FOUND = {                                                       # what step 40 cannot have quoted: the ledger had no such record yet, or it is no number
    "a later record": found(50), "itself": found(40), "a number before the first": found(0), "a negative one": found(-7), "one too large": found(2**63), "true": found(True),
    "text": found("7"), "a list": found([7]), "none": found(None), "no number": {"found": "run", "line": "ZHANG"}, "text, and not from a search": {"seq": "7", "line": "ZHANG"},
}


@pytest.mark.parametrize("reads", [[], ...], ids=["noted what was read", "before that was noted"])
@pytest.mark.parametrize("cite", NEVER_FOUND.values(), ids=NEVER_FOUND)
def test_a_step_quotes_only_what_the_ledger_had_before_it(ledger, cite, reads):
    """The number has to be older than the step that quotes it, not only older than the errand: another step can be later, and does not make it possible."""
    step(ledger, 40, "e1/t1", cite, basis="found", memory_reads=reads)
    step(ledger, 41, "e2/t1", found(7), basis="found")                # an errand next to it, whose quote is possible
    ledger.add(50, MAIL, "mail.message", "<late@example.com>", at(50))
    for steps in ([40], [40, 60]):
        if 60 in steps:
            step(ledger, 60, "e1/t2", {"line": "姓"}, basis="page")
        ledger.rows.clear()
        for doc in (E1, E2):
            [(head, title, body)] = errand.docs(ledger, [doc[2]])
            ledger.index(doc, head["seq"], text=f"{title}\n{body}")
        x = trace(ledger, [E1, E2])
        assert numbers(x[E1]) == steps and x[E1].gaps == (Gap(lineage.UNCLEAR),) and not x[E1].within({*BOTH, MAIL})
        assert numbers(x[E2]) == [7, 41] and x[E2].within({errand.SOURCE, MAIL})
        assert {p.lineage.doc: p.lineage for p in pieces(ledger, [E1, E2])} == x
        assert affected(ledger, [7]) == lineage.Affected((E2,), {E1: (Gap(lineage.UNCLEAR),)})                  # what it did quote can be any earlier record
        assert E1 not in affected(ledger, [50]).made_from and list(affected(ledger, [50]).unresolved) == ([E1] if 60 in steps else [])


def test_each_step_is_asked_about_its_own_past(ledger):
    """The control: the record just before a step counts, and a later step can quote what an earlier one could not."""
    ledger.add(39, MAIL, "mail.message", "<b@example.com>", at(39))
    step(ledger, 40, "e1/t1", found(39), found(7), basis="found")
    ledger.add(50, MAIL, "mail.message", "<late@example.com>", at(50))
    step(ledger, 60, "e1/t2", found(50), basis="found")
    x = trace(ledger, [E1])[E1]
    assert numbers(x) == [7, 39, 40, 50, 60] and x.within({errand.SOURCE, MAIL})
    assert affected(ledger, [50]) == affected(ledger, [39]) == affected(ledger, [7]) == lineage.Affected((E1,))
    ledger.records[40]["payload"]["cites"].append(found(50))          # it is an input all the same: the later step quotes it
    x = trace(ledger, [E1])[E1]
    assert numbers(x) == [7, 39, 40, 50, 60] and x.gaps == (Gap(lineage.UNCLEAR),) and affected(ledger, [50]).made_from == (E1,)


def test_a_quoted_number_that_cannot_be_looked_up_is_a_gap(ledger):
    """Out of sight, or not in the ledger: with a scope the answer is the same, and no number is told. Nor is it known what that record came from, so any earlier one is possible."""
    step(ledger, 40, "e1/t1", found(7), basis="found")
    step(ledger, 41, "e2/t1", found(39), basis="found")
    step(ledger, 42, "e3/t1", {"line": "姓"}, basis="page")
    missing = trace(ledger, [E2])[E2]
    ledger.visible = {errand.SOURCE}
    x = trace(ledger, [E1, E2, E3])
    assert x[E2] == missing and all(numbers(x[d]) == [n] and x[d].gaps == (Gap(lineage.HIDDEN),) and not x[d].within({*BOTH, MAIL}) for d, n in ((E1, 40), (E2, 41)))
    assert x[E3].within({errand.SOURCE}) and affected(ledger, [7]) == affected(ledger, [39]) == lineage.Affected()


def indexed(ledger: Ledger, *docs: tuple) -> None:
    """The rows that full text and vectors hold of these errands."""
    ledger.projections = [{"name": "vectors", "version": 9, "fingerprint": "space-1|chunks=800/100/v2|screen=v1"}]
    for doc in docs:
        [(head, title, body)] = errand.docs(ledger, [doc[2]])
        ledger.index(doc, head["seq"], text=f"{title}\n{body}")
        ledger.index(doc, head["seq"], "chunks", 0, f"{title}\n{body}".strip())


@pytest.mark.parametrize("kind", [FACT, HABIT, REMINDER, PROACTIVE])
@pytest.mark.parametrize("reads", [[], ...], ids=["noted what was read", "before that was noted"])
def test_a_quoted_number_brings_what_that_record_came_from(ledger, kind, reads):
    """The assistant remembered it from a mail. By its number it was an input without the mail, and by its line it brought the mail along. The control quotes the mail itself."""
    ledger.remember(30, kind, "m", consent.pack({source("mail.message", 7, at(30))}), **LINE)
    step(ledger, 40, "e1/t1", found(30), basis="found", memory_reads=reads)
    step(ledger, 41, "e2/t1", found(7), basis="found")
    indexed(ledger, E1, E2)
    noted, all_ = reads == [], {*BOTH, MAIL}
    for scope in (None, all_):
        ledger.visible = scope
        x = trace(ledger, [E1, E2])
        assert numbers(x[E1]) == [7, 30, 40] and x[E1].within(all_) is noted and not x[E1].within(BOTH) and numbers(x[E2]) == [7, 41] and x[E2].within({errand.SOURCE, MAIL})
        assert [p.lineage for p in pieces(ledger, [E1, E2])] == [x[E1], x[E1], x[E2], x[E2]]
        assert {E1, E2} < set(affected(ledger, [7]).made_from) and affected(ledger, [30]).made_from == (E1,) and affected(ledger, [7]).settled
    ledger.visible = BOTH                                             # the mail is out of sight: something is missing, not what
    x = trace(ledger, [E1])[E1]
    assert numbers(x) == [30, 40] and lineage.HIDDEN in {g.why for g in x.gaps} and not x.within(BOTH) and MAIL not in repr((x, pieces(ledger, [E1])))
    ledger.visible = {errand.SOURCE, MAIL}                            # the memory is: the mail is not ruled out, and nothing tells that there is a memory
    x, never = trace(ledger, [E1])[E1], step(ledger, 42, "e3/t1", found(39), basis="found", memory_reads=reads)
    assert numbers(x) == [40] and x.gaps == trace(ledger, [never])[never].gaps and SECRETARY not in repr(x) and "30" not in repr(x.gaps)
    hit = affected(ledger, [7])
    assert {E1, never} <= set(hit.unresolved) and hit.made_from == (E2,) and not hit.settled


@pytest.mark.parametrize(("sources", "gaps"), [
    ({consent.UNCLEAR}, {lineage.UNCLEAR}), ({consent.LOST}, {lineage.LOST}), ({consent.Memo(PHONE, "m9")}, {lineage.VERSION}), ({consent.Errand("e9")}, {lineage.USED}),
    ({consent.Used(FACT, 29, str(ms(at(200))), 50)}, {lineage.UNCLEAR}), ({consent.Used("mail.message", 7, at(5).isoformat(), 50)}, {lineage.UNCLEAR}), (None, {lineage.UNCLEAR}),
], ids=["it could not tell", "one was erased", "a memo that is not there", "an errand", "the mail behind another memory is left out", "a contradiction", "nothing it can say"])
def test_a_quoted_number_is_as_uncertain_as_that_record(ledger, sources, gaps):
    ledger.remember(29, FACT, "a", consent.pack({source("mail.message", 7, at(30))}), **LINE)
    ledger.remember(30, REMINDER, "m", None if sources is None else consent.pack(sources))
    step(ledger, 40, "e1/t1", found(30), basis="found")
    step(ledger, 41, "e2/t1", found(7), found(29), basis="found")
    x = trace(ledger, [E1, E2])
    assert {30, 40} <= set(numbers(x[E1])) and {g.why for g in x[E1].gaps} == gaps and numbers(x[E2]) == [7, 29, 41] and x[E2].complete
    assert gaps & {lineage.VERSION, lineage.USED} or E1 in affected(ledger, [7]).unresolved


def test_a_record_that_does_not_say_what_was_read_leaves_that_open(ledger):
    """The number of a frame or a memo is also that of every text found by it, that of an errand stands for its document. Some records of the assistant do not say what
    they came from. One that was erased took that with it. A mail, and what he said himself, are only what they are."""
    ledger.add(20, SECRETARY, MESSAGE, "msg", at(100))
    ledger.add(21, SECRETARY, LEARN, "l", at(100), payload={"seen": consent.pack({source("mail.message", 7, at(30))})})
    ledger.add(22, consent.GW_SOURCE, consent.TURN, "c/1", at(100))
    ledger.add(23, errand.SOURCE, errand.SAID, "e0/1", at(100), payload={"said": "订票"})
    ledger.remember(24, FACT, "gone", consent.pack({source("mail.message", 7, at(30))}))
    ledger.records[24]["erased"] = True
    ledger.add(25, SCREEN, screen.FRAME, "far", at(3 * 24 * 60))
    any_, near = {7}, {5, 6, 3}
    for i, (n, why, open_, shut) in enumerate(((7, None, set(), {1, 5, 20}), (20, None, set(), {1, 5, 7}), (21, lineage.UNCLEAR, any_, set()), (22, lineage.UNCLEAR, any_, set()),
                                               (23, lineage.USED, any_, set()), (24, lineage.ERASED, any_, set()), (1, lineage.USED, near, {7, 20, 25}), (5, lineage.USED, {1, 4, 6}, {7, 20, 25}))):
        doc = step(ledger, 40 + i, f"q{n}/t1", found(n), basis="found")
        x = trace(ledger, [doc])[doc]
        assert numbers(x) == sorted([n, 40 + i]) and {g.why for g in x.gaps} == ({why} if why else set()) and x.complete is (why is None), n
        assert doc in affected(ledger, [n]).made_from, n
        assert all(doc in affected(ledger, [m]).unresolved for m in open_) and all(doc not in {*(a := affected(ledger, [m])).made_from, *a.unresolved} for m in shut), n


@pytest.mark.parametrize(("cite", "inputs", "why"), [
    (quote("ZHANG", seq=30), [7, 30], None), (quote("ZHANG", seq=32), [32], None), (quote("ZHANG", seq=30, created_ms=ms(at(30)), changed_ms=ms(at(30))), [7, 30], None),
    (quote("ZHANG", seq=31), [], lineage.LOST), (quote("ZHANG", seq=7), [], lineage.LOST), (quote("ZHANG", seq=39), [], lineage.LOST), (quote("LI", seq=30), [], lineage.LOST),
    (quote("ZHANG", seq=32, created_ms=ms(at(30)), changed_ms=ms(at(30))), [], lineage.LOST),
    (quote("ZHANG", seq=50), [], lineage.UNCLEAR), (quote("ZHANG", seq="30"), [], lineage.UNCLEAR), (quote("ZHANG", found="mcp__local-helper__search"), [], lineage.UNCLEAR),
], ids=["the first version", "the last", "with its times", "a version that reads otherwise", "a mail", "no record", "another line", "the times of another version",
        "a later record", "a number as text", "no number"])
def test_a_line_with_a_number_is_that_version_or_none(ledger, cite, inputs, why):
    """Two names for one thing in one citation. Where they do not agree, nobody can tell which is wrong, and neither counts."""
    line(ledger, 30, "ZHANG", source("mail.message", 7, at(30)))
    line(ledger, 31, "LI")
    line(ledger, 32, "ZHANG")
    step(ledger, 40, "e1/t1", cite, basis="found")
    line(ledger, 50, "ZHANG")
    x = trace(ledger, [E1])[E1]
    assert numbers(x) == [*inputs, 40] and x.gaps == ((Gap(why),) if why else ()) and (why is None or E1 in affected(ledger, [7]).unresolved)
    ledger.visible = {errand.SOURCE}
    assert trace(ledger, [E1])[E1].gaps == (Gap(why if why == lineage.UNCLEAR else lineage.HIDDEN),)


def test_a_line_and_its_number_in_two_citations_are_one_input(ledger):
    read = line(ledger, 30, "ZHANG", source("mail.message", 7, at(30)))
    step(ledger, 40, "e1/t1", quote("ZHANG"), found(30), found(7), reads=[read])
    x = trace(ledger, [E1])[E1]
    assert x.within({*BOTH, MAIL}) and numbers(x) == [7, 30, 40]


# ───────────── What a box was filled from, as the gate itself records it ─────────────

def delivered(run: Path, **lines: list) -> None:
    """The host gave these remembered lines to the model: what errand/gate.py keeps of the answer of about_me and my_habits."""
    page = {i: {"line": "ZHANG", "created_ms": created, "changed_ms": changed} for i, (_, created, changed) in lines.items()}
    for name, row in (("gate", {"id": "r1", "tool": "about_me", "decision": "allow"}), ("after", {"id": "r1", "memory_read": True}), ("facts", page)):
        (run / f"{name}.jsonl").write_text(json.dumps(row) + "\n")


def gated(ledger: Ledger, run: Path, seq: int, ext_id: str, state: str = "done", tool: str = "fill", **given) -> dict:
    """One step, written by the gate: its citations (gate.basis), its record (gate.step), what was read to the model (gate.memory_reads). Returns what the record holds."""
    g = {"id": "t", "t_ms": ms(at(seq)), "session": "s", "turn": "s/1", "tool": tool, "name": "姓", "why": None, "model": "synthetic", "prompt": "host-v1", "input": given,
         "at": {"url": "https://form.example", "title": "表", "page": "登记", "site": "form.example", "group": None}}
    with gate.host(run, lambda _: None):
        if "basis" in given and state != "denied":
            g |= {"basis": given["basis"], "cites": gate.basis(given, "姓 ZHANG"), "exact": True, "how": None, "gemini": None}
        gate.step(g, state, **({"cell": "基本信息|姓"} if tool == "fill" and state == "done" else {}))
        p = gate.rows("ledger.jsonl")[-1]["payload"]
    ledger.add(seq, errand.SOURCE, errand.STEP, ext_id, at(seq), payload=p)
    return p


@pytest.mark.parametrize("state", ["doing", "asking", "done", "failed", "refused"])
@pytest.mark.parametrize(("basis", "listed", "inputs"), [
    ("about_me", "f1", [7, 30]), ("about_me", "f1 f2", [7, 30, 31]), ("about_me", "f2,f1", [7, 30, 31]), ("about_me", "f1、f2、f1", [7, 30, 31]), ("habit", "h1", [6, 32]), ("habit", "f1 h1", [6, 7, 30, 32]),
])
def test_a_box_filled_from_remembered_lines_quotes_each_line_it_lists(ledger, tmp_path, basis, listed, inputs, state):
    """The control. For these two the gate takes source for a list of ids, and writes one citation for each. That is enough where what was read did not arrive."""
    mail, frame = source("mail.message", 7, at(30)), consent.Used(screen.FRAME, 6, at(65).isoformat(), 50)
    delivered(tmp_path, f1=line(ledger, 30, "ZHANG", mail), f2=line(ledger, 31, "ZHANG", id="f2"), h1=line(ledger, 32, "ZHANG", frame, id="h1", kind=HABIT))
    p = gated(ledger, tmp_path, 40, "e1/t1", state, value="ZHANG", basis=basis, source=listed)
    assert [k[0] for k in p["memory_reads"]] == ["f1", "f2", "h1"] and p["source"] == listed
    p["memory_reads"] = []
    x = trace(ledger, [E1])[E1]
    assert x.complete and numbers(x) == [*inputs, 40] and x.within({*BOTH, MAIL, SCREEN}) and not x.within({errand.SOURCE})
    assert (E1 in affected(ledger, [7]).made_from) is (7 in inputs) and affected(ledger, [7]).settled


@pytest.mark.parametrize(("state", "tool", "given"), [
    ("done", "fill", {"value": "ZHANG", "basis": "page", "source": "姓"}), ("done", "fill", {"value": "ZHANG", "basis": "said", "source": "姓填 ZHANG"}),
    ("done", "fill", {"value": "ZHANG", "basis": "guess", "source": "f1 多半是这个姓"}), ("denied", "fill", {"value": "ZHANG", "basis": "about_me", "source": "f1"}),
    ("done", "open", {"url": "https://form.example"}), ("done", "click", {"ref": "e1"}),
], ids=["a page", "what he said", "a guess that mentions one", "a box that was refused", "a page that was opened", "a button"])
def test_a_step_that_rests_on_no_remembered_line_is_whole_without_one(ledger, tmp_path, state, tool, given):
    """Nothing was read to the model. A guess is not searched for ids, and the gate keeps nothing of a proposal that it denied."""
    line(ledger, 30, "ZHANG", source("mail.message", 7, at(30)))
    (tmp_path / "said.jsonl").write_text(json.dumps({"t_ms": ms(at(39)), "turn": "s/1", "text": "姓填 ZHANG", "typed": "姓填 ZHANG"}) + "\n")
    p = gated(ledger, tmp_path, 40, "e1/t1", state, tool, **given)
    assert p["memory_reads"] == [] and ("basis" in p) is (tool == "fill" and state != "denied")
    x = trace(ledger, [E1])[E1]
    assert x.complete and numbers(x) == [40] and x.within({errand.SOURCE}) and E1 not in affected(ledger, [7]).made_from and affected(ledger, [7]).settled


def without_id(c: dict) -> dict:
    return {k: v for k, v in c.items() if k != "id"}


SHORT = {                                                             # source, what became of the record, and whether it still names the first line
    "the id of the citation": ("f1", lambda c: {"cites": [without_id(c[0])]}, False),
    "every citation": ("f1", lambda c: {"cites": []}, False),
    "an object in place of the list": ("f1", lambda c: {"cites": {}}, False),
    "null in place of the list": ("f1", lambda c: {"cites": None}, False),
    "one of two": ("f1 f2", lambda c: {"cites": c[1:]}, False),
    "the id of one of two": ("f1 f2", lambda c: {"cites": [without_id(c[0]), c[1]]}, False),
    "both of two": ("f1 f2", lambda c: {"cites": []}, False),
    "the line it lists, not another": ("f1 f2", lambda c: {"source": "f1", "cites": c[1:]}, False),
    "one that source lists": ("f1 f2", lambda c: {"source": "f2"}, True),
    "the id of one that source does not list either": ("f1 f2", lambda c: {"source": "f1", "cites": [c[0], without_id(c[1])]}, True),
    "the list in source": ("f1", lambda c: {"source": None}, True),
    "the list, for a sentence": ("f1", lambda c: {"source": "取自 f1"}, True),
    "the list and every citation": ("f1", lambda c: {"source": "", "cites": []}, False),
}


@pytest.mark.parametrize("noted", [False, True], ids=["its reading did not arrive", "its reading is noted"])
@pytest.mark.parametrize("name", SHORT)
def test_a_box_that_does_not_quote_the_lines_it_lists_is_not_whole(ledger, tmp_path, name, noted):
    """The first line was taken from a mail. The record says that it rests on a remembered line, and what names that line is gone. It used to look like a box without one.
    What is still named counts, and the rest stays open both ways. The errand next to it is as the gate wrote it."""
    listed, damage, named = SHORT[name]
    f1, f2 = line(ledger, 30, "ZHANG", source("mail.message", 7, at(30))), line(ledger, 31, "ZHANG", id="f2")
    ledger.add(39, MAIL, "mail.message", "<other@example.com>", at(39))
    delivered(tmp_path, f1=f1, f2=f2)
    state = "asking" if name.startswith("null") else "done"           # a finished box without its list cannot be written, and is not in the document (errand.docs)
    p, _ = (gated(ledger, tmp_path, n, f"{e}/t1", state, value="ZHANG", basis="about_me", source=listed) for n, e in ((40, "e1"), (41, "e2")))
    p.update(damage(p["cites"]), memory_reads=[f1, f2] if noted else [f2])
    indexed(ledger, E1, E2)
    known, open_, all_ = [7, 30, 31, 40] if named or noted else [31, 40], (Gap(lineage.UNCLEAR),), {*BOTH, MAIL}
    for scope in (None, all_):
        ledger.visible = scope
        x, hit = trace(ledger, [E1, E2]), affected(ledger, [7])
        assert numbers(x[E1]) == known and x[E1].gaps == open_ and not x[E1].within(all_) and x[E2].within(all_) and numbers(x[E2]) == [7, 30, 31, 41]
        assert [p.lineage for p in pieces(ledger, [E1, E2])] == [x[E1], x[E1], x[E2], x[E2]]
        assert E2 in hit.made_from and (E1 in hit.made_from) is (7 in known) and hit.unresolved == ({} if 7 in known else {E1: open_})
        assert affected(ledger, [39]) == lineage.Affected(unresolved={E1: open_})       # what is missing can be anything from before it
    ledger.visible = BOTH                                             # the mail is out of sight
    x = trace(ledger, [E1, E2])
    assert not any(y.within(BOTH) for y in x.values()) and x[E1].gaps[0] == open_[0] and x[E2].gaps == (Gap(lineage.HIDDEN, known=True),)
    assert [p.lineage for p in pieces(ledger, [E1])] == [x[E1]] * 2 and MAIL not in repr(x)
    ledger.visible = {errand.SOURCE}                                  # and so is what he told the assistant: the gap tells what the record itself shows
    x = trace(ledger, [E1])[E1]
    assert open_[0] in x.gaps and SECRETARY not in repr(x) and "f1" not in repr(x)


@pytest.mark.parametrize(("basis", "cites"), [
    *((basis, cites) for basis in ("about_me", "habit", "found") for cites in ([], [{"line": "ZHANG"}])), *((basis, cites) for basis in ("page", "guess", ...) for cites in ({}, None, "")),
])
def test_what_a_step_rests_on_is_named_and_its_citations_are_a_list(ledger, basis, cites):
    """An older step that quotes a record by its number (found) rests on a record as well. Where none has to be named, citations that are no list still say that something is wrong."""
    step(ledger, 40, "e1/t1", basis=basis, source="h1", cites=cites, state="doing")
    step(ledger, 41, "e2/t1", {"line": "姓"}, basis="page", state="doing")
    x = trace(ledger, [E1, E2])
    assert x[E1].gaps == (Gap(lineage.UNCLEAR),) and x[E2].within({errand.SOURCE}) and affected(ledger, [7]).unresolved == {E1: x[E1].gaps}


@pytest.mark.parametrize("listed", ["", " ", "、, "], ids=["empty", "a space", "only what stands between ids"])
@pytest.mark.parametrize("basis", errand.LISTED)
def test_a_box_that_lists_no_line_is_not_borne_out_by_a_number(ledger, basis, listed):
    """It says that it rests on remembered lines and names none, which the gate refuses. The record it quotes by its number still counts. As something found it is enough."""
    with pytest.raises(gate.Stop):
        gate.numbered(listed)
    step(ledger, 40, "e1/t1", found(7), basis=basis, source=listed)
    step(ledger, 41, "e2/t1", found(7), basis="found", source=listed)
    indexed(ledger, E1, E2)
    x = trace(ledger, [E1, E2])
    assert numbers(x[E1]) == [7, 40] and x[E1].gaps == (Gap(lineage.UNCLEAR),) and numbers(x[E2]) == [7, 41] and x[E2].within({errand.SOURCE, MAIL})
    assert [p.lineage for p in pieces(ledger, [E1, E2])] == [x[E1], x[E1], x[E2], x[E2]]
    assert affected(ledger, [7]).made_from == (E1, E2) and affected(ledger, [6]) == lineage.Affected(unresolved={E1: x[E1].gaps})


READ = ["f1", ms(at(30)), ms(at(30))]
OPEN = {                                                              # what a step keeps, and whether something is missing without a name
    "read": ({"memory_reads": [READ]}, None),
    "nothing": ({"memory_reads": [], "cites": [], "basis": "guess"}, None),
    "a page": ({"memory_reads": [], "cites": [{"line": "姓"}], "basis": "page"}, None),
    "not noted": ({"memory_reads": None}, lineage.UNCLEAR),
    "before it was noted": ({"memory_reads": ...}, lineage.UNCLEAR),
    "no list": ({"memory_reads": {"f1": 1}}, lineage.UNCLEAR),
    "an entry that is none": ({"memory_reads": [None, READ]}, lineage.UNCLEAR),
    "an entry without its times": ({"memory_reads": [["f1"]]}, lineage.UNCLEAR),
    "a time that is true": ({"memory_reads": [["f1", True, 1]]}, lineage.UNCLEAR),
    "a quote without its line": ({"memory_reads": [READ], "cites": [{"id": "f1", "line": None}]}, lineage.UNCLEAR),
    "tools without limits": ({"memory_reads": [READ], "kind": None}, lineage.UNCLEAR),
    "a version that is gone": ({"memory_reads": [["f1", 1, 1]]}, lineage.LOST),
    "a line nobody wrote": ({"memory_reads": [READ], "cites": [{"id": "f1", "line": "WANG"}]}, lineage.LOST),
}


@pytest.mark.parametrize("name", OPEN)
def test_an_errand_is_as_complete_as_its_steps_say(ledger, name):
    """The same verdict as consent.errand_sources, which decides what may be sent out, and an errand next to it is not affected."""
    changed, why = OPEN[name]
    line(ledger, 30, "ZHANG")
    step(ledger, 40, "e1/t1", quote("ZHANG"), **changed)
    step(ledger, 41, "e2/t1", quote("ZHANG"), reads=[READ])
    got, sources = trace(ledger, [E1, E2]), consent.errand_sources(ledger, "e1")
    marks = {consent.UNCLEAR: lineage.UNCLEAR, consent.LOST: lineage.LOST}
    assert [g.why for g in got[E1].gaps] == [marks[s] for s in sources if s in marks] == ([why] if why else [])
    assert {i.seq for i in got[E1].inputs} - {40} == {s.seq for s in sources if isinstance(s, consent.Used)}
    assert got[E2].within(BOTH) and got[E1].within(BOTH) is (why is None)
    ledger.add(60, MAIL, "mail.message", "<late@example.com>", at(60))
    assert list(affected(ledger, [7]).unresolved) == ([E1] if why else []) and affected(ledger, [60]) == lineage.Affected()        # nothing later than the errand


CONSULTED = {"state": "done", "question": "怎么填", "answer": "照护照填"}
JUDGED = {"verdict": "办完了", "missing": [], "why": [], "upto": {"steps": 1}, "requirements": []}


@pytest.mark.parametrize(("kind", "payload", "whole"), [
    (errand.CONSULT, {**CONSULTED, "memory_reads": [READ]}, True), (errand.CONSULT, CONSULTED, False),
    (errand.VERDICT, {**JUDGED, "memory_reads": [READ]}, True), (errand.VERDICT, JUDGED, False),
    (errand.SAID, {"said": "帮我填表"}, True), (errand.SAID, {"said": "填", "asked": "填吗"}, False),
    (errand.REPLY, {"reply": "填好了", "unfounded": []}, False),
], ids=["a question that notes what was read", "one that does not", "a verdict that does", "one that does not", "what he said", "his answer to a question", "what the model said"])
def test_every_record_of_an_errand_is_asked_what_it_was_written_from(ledger, kind, payload, whole):
    line(ledger, 30, "ZHANG")
    ledger.add(40, errand.SOURCE, kind, "e1/x", at(40), payload=payload)
    x, sources = trace(ledger, [E1])[E1], consent.errand_sources(ledger, "e1")
    assert x.complete is whole is (consent.UNCLEAR not in sources) and set(numbers(x)) == {40, *(s.seq for s in sources if isinstance(s, consent.Used))}


def test_a_step_that_cannot_be_written_costs_only_itself(ledger):
    """It is not in the document (errand.docs), and what it holds in place of its citations stops nobody."""
    read = line(ledger, 30, "ZHANG")
    step(ledger, 40, "e1/t1", quote("ZHANG"), reads=[read])
    step(ledger, 41, "e1/t2", cites=[None], reads=[read])
    step(ledger, 42, "e2/t1", cites=[None], state="doing", reads=[read])         # one that is written without them
    got = trace(ledger, [E1, E2])
    assert got[E1].complete and numbers(got[E1]) == [30, 40] and [g.why for g in got[E2].gaps] == [lineage.UNCLEAR]
    assert affected(ledger, [30]).made_from == (E1, E2)


# ───────────── What the assistant remembers ─────────────

def source(kind: str, seq: int | None, t: datetime) -> consent.Used:
    return consent.Used(kind, seq, t.isoformat(), 50)


def test_a_fact_names_what_was_said_and_what_was_used(ledger):
    ledger.add(20, SECRETARY, MESSAGE, "msg-1", at(100))
    ledger.turns = [{"conversation_id": "c", "turn": 1, "message_id": "msg-1"}]
    ledger.add(21, SECRETARY, AUDIT_TYPED, f"{CHECKLIST}/line", at(100))
    fact = ledger.remember(30, FACT, "fact-1", consent.pack({("c", 1), source("mail.message", 7, at(30)), consent.Typed(CHECKLIST, "line")}))
    x = trace(ledger, [fact])[fact]
    assert x.complete and [i.seq for i in x.inputs] == [7, 20, 21] and x.sources == {SECRETARY, MAIL} and not x.within({SECRETARY})
    assert affected(ledger, [7]).made_from == (fact,) and affected(ledger, [1]) == lineage.Affected()


def test_a_fact_he_wrote_himself_has_no_inputs(ledger):
    fact = ledger.remember(30, FACT, "fact-1", None, origin={"by": "written"})
    assert trace(ledger, [fact])[fact].within({SECRETARY}) and affected(ledger, [7]) == lineage.Affected()


@pytest.mark.parametrize(("what", "why", "can", "cannot"), [
    (source(screen.SEGMENT, 1, at(5)), lineage.USED, 2, 6),
    (source(describe.DESCRIPTION, 1, at(5)), lineage.USED, 3, 5),
    (source(summary.HOUR, 1, T), lineage.USED, 5, 7),
    (source(summary.DAY, 1, datetime(2026, 12, 8, tzinfo=UTC)), lineage.USED, 6, 7),
    (consent.Memo(PHONE, "m1"), lineage.VERSION, 4, 1),
    (consent.Errand("e1"), lineage.USED, 11, 12),
    (consent.UNCLEAR, lineage.UNCLEAR, 7, None),
    (consent.LOST, lineage.LOST, 7, None),
], ids=["segment", "description", "hour", "day", "memo with two versions", "errand", "unclear", "lost"])
def test_what_a_memory_does_not_say_stays_open(ledger, what, why, can, cannot):
    """A segment or a summary is remembered by one number, its first frame. That is not the whole answer, and says so."""
    ledger.add(11, errand.SOURCE, errand.SAID, "e1/1", at(50), payload={"said": "订票"})
    ledger.add(12, errand.SOURCE, errand.SAID, "e10/1", at(50), payload={"said": "退票"})
    ledger.remember(30, HABIT, "h", consent.pack({what}))
    doc = SECRETARY, HABIT, "h"
    x = trace(ledger, [doc])[doc]
    assert why in {g.why for g in x.gaps} and not x.within({SCREEN, PHONE, MAIL, SECRETARY, errand.SOURCE})
    assert list(affected(ledger, [can]).unresolved) == [doc]
    assert cannot is None or not affected(ledger, [cannot]).unresolved


def test_a_record_cannot_come_from_a_later_one(ledger):
    ledger.remember(6 + 24, PROACTIVE, "p", None)                     # nothing was kept: everything before it is possible
    ledger.add(40, MAIL, "mail.message", "<b@example.com>", at(300))
    assert list(affected(ledger, [7]).unresolved) == [(SECRETARY, PROACTIVE, "p")]
    assert affected(ledger, [40]) == lineage.Affected()
    ledger.remember(41, HABIT, "h", consent.pack({consent.Memo(PHONE, "m1")}))                     # one of the versions 4 and 5
    ledger.add(42, PHONE, voice.MEMO, "m1", at(20))
    assert (SECRETARY, HABIT, "h") in affected(ledger, [5]).unresolved and (SECRETARY, HABIT, "h") not in affected(ledger, [1, 42]).unresolved
    ledger.add(50, PHONE, voice.MEMO, "m2", at(400))
    late = ledger.remember(60, REMINDER, "r", consent.pack({consent.Memo(PHONE, "m2")}))
    ledger.add(61, PHONE, voice.MEMO, "m2", at(400))                  # a version after the reminder is not a second candidate
    x = trace(ledger, [late])[late]
    assert x.complete and [(i.seq, i.superseded) for i in x.inputs] == [(50, True)]


def test_the_row_of_a_fact_holds_the_fact_and_what_it_came_from(ledger):
    fact = ledger.remember(30, FACT, "fact-1", consent.pack({source("mail.message", 7, at(30))}))
    ledger.index(fact, 30)
    [p] = pieces(ledger, [fact])
    assert [i.seq for i in p.lineage.inputs] == [7, 30] and p.lineage.sources == {SECRETARY, MAIL}
    x = trace(ledger, [fact])[fact]
    assert [i.seq for i in x.inputs] == [7] and not x.within({MAIL})  # made from the mail alone, and still the assistant's own record


@pytest.mark.parametrize("visible", [None, {SECRETARY, MAIL}, {SECRETARY}])
def test_the_row_of_an_older_fact_has_the_sources_of_that_version(ledger, visible):
    """The fact came from a mail, then he wrote it himself. The index still holds the first text."""
    fact = ledger.remember(30, FACT, "fact-1", consent.pack({source("mail.message", 7, at(30))}))
    ledger.index(fact, 30)
    ledger.remember(31, FACT, "fact-1", None, origin={"by": "written"})
    other = ledger.remember(32, FACT, "fact-2", None, origin={"by": "written"})
    ledger.index(other, 32)
    ledger.visible = visible
    [old, new] = pieces(ledger, [fact, other])
    assert new.lineage.within({SECRETARY}) and trace(ledger, [fact])[fact].within({SECRETARY}) and not old.lineage.within({SECRETARY})
    if visible == {SECRETARY}:
        assert [i.seq for i in old.lineage.inputs] == [30] and old.lineage.gaps == (Gap(lineage.HIDDEN, known=True),) and MAIL not in repr(old)
        assert affected(ledger, [7]) == affected(ledger, [999]) == lineage.Affected()
    else:
        assert old.lineage.complete and [(i.seq, i.superseded) for i in old.lineage.inputs] == [(7, False), (30, True)] and old.lineage.within({SECRETARY, MAIL})
        assert affected(ledger, [7]).made_from == (fact,)
    ledger.rows[0]["record_seq"] = 31                                 # the index caught up
    assert pieces(ledger, [fact])[0].lineage.within({SECRETARY}) and affected(ledger, [7]) == lineage.Affected()


def test_an_older_fact_that_is_unclear_stays_unresolved(ledger):
    fact = ledger.remember(30, FACT, "fact-1", consent.pack({consent.UNCLEAR}))
    ledger.index(fact, 30, "chunks")
    ledger.remember(31, FACT, "fact-1", None, origin={"by": "written"})
    assert affected(ledger, [7]).unresolved == {fact: (Gap(lineage.UNCLEAR),)}
    ledger.records[30]["erased"] = True                               # nobody can tell any more what the text in the row came from
    assert list(affected(ledger, [7]).unresolved) == [fact] and not pieces(ledger, [fact])[0].lineage.complete


@pytest.mark.parametrize("wrong", [7, 40, 999], ids=["a mail", "another fact", "no record"])
def test_the_row_of_a_fact_that_names_another_record_is_unknown(ledger, wrong):
    """It has the text of one version of this fact, and nothing says which, so not what that version came from either. The row of the other fact stays as it was."""
    fact = ledger.remember(30, FACT, "fact-1", None, origin={"by": "written"})
    other = ledger.remember(40, FACT, "fact-2", consent.pack({source("mail.message", 7, at(30))}))
    ledger.index(fact, wrong)
    ledger.index(other, 40)
    got = {p.lineage.doc: p.lineage for p in pieces(ledger, [fact, other])}
    assert got[fact].inputs == () and got[fact].gaps == (Gap(lineage.NOT_RECORDED),) and numbers(got[other]) == [7, 40] and got[other].complete
    assert trace(ledger, [fact])[fact].within({SECRETARY}) and affected(ledger, [7]) == lineage.Affected((other,), {fact: (Gap(lineage.NOT_RECORDED),)})


INHERITED = {"a mail": source("mail.message", 7, at(30)), "a memo by its name": consent.Memo(PHONE, "m9"), "an errand": consent.Errand("e1"), "a turn": ("c", 1), "unclear": consent.UNCLEAR, "lost": consent.LOST}


def recalling(ledger: Ledger, *seqs: int) -> set:
    """What the assistant writes down after it was given these remembered lines: them, and what they came from."""
    return consent.recalled([memory_entry(ledger.records[n]) for n in seqs], 50)


def alone(sources: set, n: int) -> set:
    """The same, with everything left out but this one line."""
    return {s for s in sources if isinstance(s, consent.Used) and s.seq == n}


LINE = {"line": "周五交报告", "created_ms": 1, "status": "active", "origin": {"by": "written"}}


@pytest.mark.parametrize("name", INHERITED)
@pytest.mark.parametrize("kind", [FACT, HABIT, PROACTIVE, REMINDER])
def test_a_memory_that_used_another_has_what_that_one_came_from(ledger, kind, name):
    """The assistant writes both down (consent.recalled, consent.given). With the second left out it looked like something made from its own words alone."""
    ledger.remember(30, kind, "m", consent.pack({INHERITED[name]}), **LINE)
    both = recalling(ledger, 30) if kind in (FACT, HABIT) else {source(kind, 30, at(200)), INHERITED[name]}
    whole, short = ledger.remember(31, PROACTIVE, "whole", consent.pack(both)), ledger.remember(32, PROACTIVE, "short", consent.pack(alone(both, 30)))
    ledger.index(whole, 31)
    ledger.index(short, 32)
    for scope in (None, {SECRETARY}):
        ledger.visible = scope
        x = trace(ledger, [whole, short])
        rows = {p.lineage.doc: p.lineage for p in pieces(ledger, [whole, short])}
        assert numbers(x[short]) == [30] and x[short].gaps == rows[short].gaps == (Gap(lineage.UNCLEAR),)        # what it names is still what it used
        assert not any(y.within({SECRETARY}) or y.within({SECRETARY, MAIL, PHONE, errand.SOURCE}) for y in (x[short], rows[short])) and MAIL not in repr(x[short])
        assert set(affected(ledger, [30]).made_from) == {whole, short} and (lineage.UNCLEAR in {g.why for g in x[whole].gaps}) is (name == "unclear")
    ledger.visible = None
    hit = affected(ledger, [7])
    assert short in hit.unresolved and not hit.settled and (whole in hit.made_from) is (name == "a mail")
    assert (trace(ledger, [whole])[whole].within({SECRETARY, MAIL})) is (name == "a mail")


@pytest.mark.parametrize("left_out", [(), (7,), (30,), (7, 30)], ids=["nothing", "the mail", "the first line", "both"])
def test_a_chain_of_memories_is_as_whole_as_every_step_says(ledger, left_out):
    """The third used the second, which used the first, which came from a mail. Each names all that came before, so every one is compared with those it names, and that is enough."""
    docs = [ledger.remember(30, FACT, "a", consent.pack({INHERITED["a mail"]}), **LINE)]
    docs.append(ledger.remember(31, HABIT, "b", consent.pack(recalling(ledger, 30)), **LINE))
    docs.append(ledger.remember(32, FACT, "c", consent.pack({s for s in recalling(ledger, 31) if s.seq not in left_out}), **LINE))
    docs.append(ledger.remember(33, PROACTIVE, "d", consent.pack(recalling(ledger, 32)), **LINE))                  # written faithfully, from whatever the third says
    got = trace(ledger, docs)
    assert [got[d].complete for d in docs] == [True, True, not left_out, not left_out] and numbers(got[docs[1]]) == [7, 30]
    hit = affected(ledger, [7])
    assert {*hit.made_from, *hit.unresolved} == set(docs) and set(docs[:2]) <= set(hit.made_from) and hit.settled is (7 not in left_out)


def test_a_memory_can_say_more_than_the_one_it_used(ledger):
    """The controls: it saw the mail itself as well, and earlier. It says that it cannot tell all. And an errand that was given a line with something missing passes that on."""
    ledger.remember(30, FACT, "a", consent.pack({INHERITED["a mail"]}), **LINE)
    early = ledger.remember(31, PROACTIVE, "p", consent.pack({*recalling(ledger, 30), consent.Used("mail.message", 7, at(30).isoformat(), 8), consent.Memo(PHONE, "m9")}))
    x = trace(ledger, [early])[early]
    assert numbers(x) == [7, 30] and x.gaps == (Gap(lineage.VERSION, (voice.MEMO,)),)
    found = ledger.remember(32, PROACTIVE, "q", consent.pack({source(FACT, 30, at(200)), consent.UNCLEAR}))        # found in an index, not recalled (consent.found_in)
    assert numbers(trace(ledger, [found])[found]) == [30] and trace(ledger, [found])[found].gaps == (Gap(lineage.UNCLEAR),)
    short = line(ledger, 33, "ZHANG", id="f2")
    ledger.records[33]["payload"]["seen"] = consent.pack(alone(recalling(ledger, 30), 30))
    step(ledger, 40, "e1/t1", reads=[short])
    assert numbers(trace(ledger, [E1])[E1]) == [30, 33, 40] and trace(ledger, [E1])[E1].gaps == (Gap(lineage.UNCLEAR),) and E1 in affected(ledger, [7]).unresolved


def test_a_memory_that_names_a_reminder_has_what_that_one_came_from(ledger):
    """A reminder he typed is named by its name, not by a number (consent.Typed). It names itself, and one that came from elsewhere as well says so."""
    typed = consent.Typed(REMINDER, "typed"), consent.Typed(REMINDER, "both")
    ledger.remember(30, REMINDER, "typed", consent.pack({typed[0]}))
    ledger.remember(31, REMINDER, "both", consent.pack({typed[1], source("mail.message", 7, at(30))}))
    whole, short = (ledger.remember(32 + i, PROACTIVE, i_, consent.pack({t})) for i, (i_, t) in enumerate(zip(("whole", "short"), typed)))
    x = trace(ledger, [whole, short])
    assert x[whole].within({SECRETARY}) and numbers(x[whole]) == [30] and numbers(x[short]) == [31] and x[short].gaps == (Gap(lineage.UNCLEAR),)
    hit = affected(ledger, [7])
    assert short in hit.unresolved and whole not in hit.unresolved and not hit.settled


@pytest.mark.parametrize(("kind", "where", "why"), [(LEARN, SECRETARY, lineage.UNCLEAR), (consent.TURN, consent.GW_SOURCE, lineage.UNCLEAR), (errand.STEP, errand.SOURCE, lineage.USED), (MESSAGE, SECRETARY, None)])
def test_a_memory_that_used_a_record_that_does_not_say_what_it_came_from(ledger, kind, where, why):
    """consent.found_in calls the first two unclear, and the third stands for its errand. What he said himself is the control."""
    ledger.add(20, where, kind, "e1/t1", at(100))
    doc = ledger.remember(30, PROACTIVE, "p", consent.pack({source(kind, 20, at(100))}))
    x = trace(ledger, [doc])[doc]
    assert numbers(x) == [20] and {g.why for g in x.gaps} == ({why} if why else set()) and x.complete is (why is None)


PACKED = consent.pack({("c", 1), source("mail.message", 7, at(30)), source(screen.SEGMENT, 1, at(5))})
USED = PACKED["used"][0]
NO_SOURCES = {                                                        # seen as it is stored, and not as consent.pack writes it
    "the shape before": [], "empty": {}, "a word": "mail", "a field is missing": {k: v for k, v in PACKED.items() if k != "marks"}, "no list": {**PACKED, "errands": None},
    "a turn without its number": {**PACKED, "turns": [["c"]]}, "a number as text": {**PACKED, "used": [{**USED, "seq": "7"}]}, "a memo that is none": {**PACKED, "memos": [None]},
    "used without its kind": {**PACKED, "used": [{k: v for k, v in USED.items() if k != "kind"}]}, "a mark nobody knows": {**PACKED, "marks": ["maybe"]},
    "a segment at no time": {**PACKED, "used": [{**USED, "kind": screen.SEGMENT, "t": "then"}]}, "a segment without a zone": {**PACKED, "used": [{**USED, "kind": screen.SEGMENT, "t": "2026-12-08T12:05:00"}]},
    "a later field": {**PACKED, "places": ["home"]},
}


@pytest.mark.parametrize("kind", [PROACTIVE, FACT])
@pytest.mark.parametrize("seen", NO_SOURCES.values(), ids=NO_SOURCES)
def test_a_memory_whose_sources_cannot_be_read_is_unclear_and_the_others_are_not(ledger, kind, seen):
    good = ledger.remember(30, REMINDER, "r", consent.pack({source("mail.message", 7, at(30))}))
    bad = ledger.remember(31, kind, "p9", seen, line="p9")
    ledger.index(good, 30)
    ledger.index(bad, 31)
    got = trace(ledger, [good, bad])
    assert got[good].complete and numbers(got[good]) == [7] and got[bad].inputs == () and got[bad].gaps == (Gap(lineage.UNCLEAR),)
    assert not got[bad].within({SECRETARY, MAIL, SCREEN}) and {p.lineage.doc: p.lineage.complete for p in pieces(ledger, [good, bad])} == {good: True, bad: False}
    hit = affected(ledger, [7])
    assert hit.made_from == (good,) and hit.unresolved == {bad: (Gap(lineage.UNCLEAR),)} and not hit.settled


@pytest.mark.parametrize("origin", [None, [], {}, {"by": "said"}, {"by": "said", "conversation_id": "c", "turn": "1"}, {"by": "said", "errand": "e1"}, {"by": "said", "errand": {"id": 5}}])
def test_a_fact_from_before_seen_with_an_origin_that_cannot_be_read(ledger, origin):
    good, bad = ledger.remember(30, FACT, "good", None, origin={"by": "written"}), ledger.remember(31, FACT, "bad", None, origin=origin)
    got = trace(ledger, [good, bad])
    assert got[good].within({SECRETARY}) and got[bad].gaps == (Gap(lineage.UNCLEAR),) and affected(ledger, [7]) == lineage.Affected(unresolved={bad: (Gap(lineage.UNCLEAR),)})


def test_an_empty_field_nobody_knows_says_nothing(ledger):
    """The control for "a later field": consent.unpack only minds one that holds something."""
    doc = ledger.remember(30, REMINDER, "r", {**consent.pack({source("mail.message", 7, at(30))}), "places": []})
    assert trace(ledger, [doc])[doc].complete and affected(ledger, [7]).made_from == (doc,)


def test_an_errand_that_quotes_a_line_whose_sources_cannot_be_read(ledger):
    read = line(ledger, 30, "ZHANG")
    ledger.records[30]["payload"]["seen"] = []
    step(ledger, 40, "e1/t1", quote("ZHANG"), reads=[read])
    step(ledger, 41, "e2/t1", basis="page")
    got = trace(ledger, [E1, E2])
    assert numbers(got[E1]) == [30, 40] and got[E1].gaps == (Gap(lineage.UNCLEAR),) and got[E2].complete
    assert affected(ledger, [30]).made_from == (E1,) and E1 in affected(ledger, [7]).unresolved and E2 not in affected(ledger, [7]).unresolved


def seen_using(kind: str, seq: int | None, t: datetime | str, **changed) -> dict:
    """seen with one thing that was used, as it is stored."""
    return {**consent.pack(set()), "used": [{"kind": kind, "seq": seq, "t": t if isinstance(t, str) else t.isoformat(), "since": 50, **changed}]}


DAY_START = datetime(2026, 12, 8, tzinfo=UTC)
NOTHING = consent.pack(set())
CONTRADICTORY = {                                                     # everything is of the right type, and does not fit the record of this number, or the ledger
    "another kind": seen_using("mail.message", 20, at(200)), "a kind nobody knows": seen_using("mystery", 20, at(200)), "a derived kind of a plain record": seen_using(voice.TRANSCRIPT, 7, at(30)),
    "a plain kind of a frame": seen_using("mail.message", 1, at(5)), "a segment named by a memo": seen_using(screen.SEGMENT, 5, at(20)), "a transcript of a frame": seen_using(voice.TRANSCRIPT, 1, at(5)),
    "a segment named by its video": seen_using(screen.SEGMENT, 3, at(5)), "an hour named by a mail": seen_using(summary.HOUR, 7, T), "an errand named by a mail": seen_using(errand.DOC, 7, at(30)),
    "a mail of another time": seen_using("mail.message", 7, at(5)), "a segment of another time": seen_using(screen.SEGMENT, 1, at(-9999)), "a description of another time": seen_using(describe.DESCRIPTION, 1, at(6)),
    "an hour of another time": seen_using(summary.HOUR, 1, at(60)), "a day of another time": seen_using(summary.DAY, 1, at(-9999)), "a line of another time": seen_using(FACT, 20, str(ms(at(5)))),
    "a mail with the time of a line": seen_using("mail.message", 7, str(ms(at(30)))), "a number the ledger never gave out": seen_using("mail.message", 999, at(30)), "an hour with such a number": seen_using(summary.HOUR, 999, T),
    "later than the memory": seen_using("mail.message", 40, at(300)), "the memory itself": seen_using(PROACTIVE, 31, at(200)),
}
OUT_OF_RANGE = {                                                      # JSON can hold it. Python cannot count from it, or PostgreSQL cannot look for it
    **{f"a {k} at {t}": seen_using(k, 1, t) for k in (summary.DAY, summary.HOUR, screen.SEGMENT, describe.DESCRIPTION, "mail.message")
       for t in ("0001-01-01T00:00:00+00:00", "9999-12-31T23:59:59+00:00", "0001-01-01T00:00:00+14:00", "9999-12-31T23:59:59-12:00")},
    "a day without a number": seen_using(summary.DAY, None, "9999-12-31T00:00:00+00:00"),
    **{f"turn {n}": {**NOTHING, "turns": [["main", n]]} for n in (3333333333333333, 2**31, 2**70, 0, -1)},
    **{f"number {n}": seen_using("mail.message", n, at(30)) for n in (2**63, 2**70, 0, -7)}, "since": seen_using("mail.message", 7, at(30), since=2**70),
    "a name that is empty": {**NOTHING, "errands": [""]}, "typed somewhere nobody knows": {**NOTHING, "typed": [["mystery", "x"]]},
}


@pytest.mark.parametrize("seen", [*CONTRADICTORY.values(), *OUT_OF_RANGE.values()], ids=[*CONTRADICTORY, *OUT_OF_RANGE])
@pytest.mark.parametrize("beside", [False, True], ids=["alone", "beside a source that fits"])
def test_a_memory_that_contradicts_the_ledger_proves_nothing(ledger, seen, beside):
    """It looked like a message made from one line alone, or it stopped the whole answer. Whatever does not fit, nobody can tell what else is wrong: every record before
    the memory is possible, and none is certain."""
    alone, good = ledger.remember(20, FACT, "alone", NOTHING), ledger.remember(30, REMINDER, "r", seen_using("mail.message", 7, at(30)))
    bad = ledger.remember(31, PROACTIVE, "p9", {**seen, "used": [*seen["used"], *(seen_using(screen.FRAME, 6, at(65))["used"] if beside else [])]})
    ledger.add(40, MAIL, "mail.message", "<b@example.com>", at(300))
    ledger.index(good, 30)
    ledger.index(bad, 31)
    got = trace(ledger, [alone, good, bad])
    assert got[alone].within({SECRETARY}) and got[good].complete and numbers(got[good]) == [7]
    assert got[bad].inputs == () and got[bad].gaps == (Gap(lineage.UNCLEAR),) and not got[bad].within({r["source_id"] for r in ledger.records.values()})
    assert {p.lineage.doc: p.lineage.complete for p in pieces(ledger, [good, bad])} == {good: True, bad: False}
    for n in (1, 5, 6, 7, 20):
        hit = affected(ledger, [n])
        assert bad not in hit.made_from and hit.unresolved == {bad: (Gap(lineage.UNCLEAR),)} and not hit.settled and (good in hit.made_from) == (n == 7)
    assert affected(ledger, [40]) == lineage.Affected()               # written after it


FITS = {                                                              # what the producers write: the name, the inputs it gives, a record it can also stand for, one it cannot
    "mail": (seen_using("mail.message", 7, at(30)), [7], None, 1), "mail in another zone": (seen_using("mail.message", 7, at(30).astimezone(timezone(timedelta(hours=8)))), [7], None, 1),
    "frame": (seen_using(screen.FRAME, 1, at(5)), [1], None, 2), "older version": (seen_using(voice.MEMO, 4, at(20)), [4], None, 5), "transcript": (seen_using(voice.TRANSCRIPT, 5, at(20)), [5], None, 4),
    "line": (seen_using(FACT, 20, str(ms(at(200)))), [20], None, 7), "line found in an index": (seen_using(FACT, 20, at(200)), [20], None, 7),
    "segment": (seen_using(screen.SEGMENT, 1, at(5)), [1], 2, 7), "description": (seen_using(describe.DESCRIPTION, 1, at(5)), [1], 3, 7),
    "hour": (seen_using(summary.HOUR, 1, T), [], 5, 7), "hour of a memo alone": (seen_using(summary.HOUR, 5, T), [], 1, 7), "hour from a list": (seen_using(summary.HOUR, None, T), [], 5, 7),
    "day": (seen_using(summary.DAY, 1, DAY_START), [], 6, 7), "day whose midnight is elsewhere": (seen_using(summary.DAY, 1, DAY_START - timedelta(hours=14)), [], 6, 7),
    "errand": (seen_using(errand.DOC, 12, at(50)), [12], 11, 7),
    "a day in the calendar, seen from another zone": (seen_using("calendar.event", 13, at(-480)), [13], None, 7),
}


@pytest.mark.parametrize("name", FITS)
def test_a_memory_that_names_what_it_used_as_the_producers_do_is_read(ledger, name):
    """The controls: a derived text is named by a record of another kind, and by a time that is not always that of the record."""
    seen, inputs, can, cannot = FITS[name]
    ledger.add(11, errand.SOURCE, errand.SAID, "e1/1", at(50), payload={"said": "订票"})
    ledger.add(12, errand.SOURCE, errand.STEP, "e1/t1", at(51))
    ledger.add(13, "iphone:calendar", "calendar.event", "c1", T)
    ledger.remember(20, FACT, "alone", NOTHING)
    doc = ledger.remember(31, PROACTIVE, "p", seen)
    x = trace(ledger, [doc])[doc]
    assert numbers(x) == inputs and lineage.UNCLEAR not in {g.why for g in x.gaps} and x.complete == (can is None)
    assert all(affected(ledger, [n]).made_from == (doc,) for n in inputs) and doc not in affected(ledger, [cannot]).made_from and affected(ledger, [cannot]).settled
    assert can is None or list(affected(ledger, [can]).unresolved) == [doc]
    ledger.visible = {r["source_id"] for r in ledger.records.values()}
    assert trace(ledger, [doc])[doc] == x


def test_every_document_of_an_index_can_be_used_by_a_memory(ledger):
    """Each kind that a projector makes from other records says which record stands for it."""
    assert {*lineage.NAMED_BY} == {*lineage.BUCKET_DOCS, errand.DOC}


NOT_THERE = {"memo": ({consent.Memo(PHONE, "m9")}, 5, 7), "memo of a source nobody has": ({consent.Memo("nowhere", "m1")}, 5, 7), "errand": ({consent.Errand("e9")}, 11, 7),
             "line of the checklist": ({consent.Typed(CHECKLIST, "x")}, 14, 7), "turn": ({("c", 9)}, 15, 7)}


@pytest.mark.parametrize("name", NOT_THERE)
def test_a_name_without_a_record_leaves_only_its_kind_known(ledger, name):
    """A name can be wrong, or its record can still be on its way (an errand), or was never kept (a line of the checklist). So any record of the kind is possible."""
    sources, can, cannot = NOT_THERE[name]
    ledger.add(11, errand.SOURCE, errand.SAID, "e1/1", at(50), payload={"said": "订票"})
    ledger.add(14, SECRETARY, AUDIT_TYPED, f"{CHECKLIST}/line", at(100))
    ledger.add(15, SECRETARY, MESSAGE, "msg-1", at(100))
    doc = ledger.remember(30, HABIT, "h", consent.pack(sources))
    x = trace(ledger, [doc])[doc]
    assert x.inputs == () and len(x.gaps) == 1 and not x.within({SECRETARY, PHONE, errand.SOURCE})
    assert list(affected(ledger, [can]).unresolved) == [doc] and affected(ledger, [cannot]) == lineage.Affected()


@pytest.mark.parametrize("name", ["another kind", "a kind nobody knows", "a segment named by a memo", "an hour named by a mail", "a mail of another time"])
def test_a_contradiction_out_of_sight_is_hidden_like_any_other_record(ledger, name):
    """Who may not see the record is not told that something is wrong with it: that would tell that it exists. The answer is the one for a number nobody gave out."""
    seen = CONTRADICTORY[name]
    n = seen["used"][0]["seq"]
    ledger.records[n] = ledger.records.pop(n, None) or {**ledger.records[7], "seq": n, "ext_id": "x"}
    ledger.records[n]["source_id"] = "app:hidden"
    doc = ledger.remember(31, PROACTIVE, "p", seen)
    other = ledger.remember(32, PROACTIVE, "p2", {**seen, "used": [{**seen["used"][0], "seq": 25}]})
    ledger.visible = {SECRETARY, MAIL, SCREEN, PHONE}
    x, y = trace(ledger, [doc, other]).values()
    assert x.gaps == y.gaps and {g.why for g in x.gaps} == {lineage.HIDDEN} and x.inputs == y.inputs == () and not x.within(ledger.visible)
    assert "app:hidden" not in repr(x) and str(n) not in repr(x.gaps) and affected(ledger, [n]) == affected(ledger, [25]) == lineage.Affected()


HIDDEN_THINGS = {
    "memo": consent.Memo(PHONE, "m1"),
    "memo that does not exist": consent.Memo(PHONE, "m9"),
    "errand": consent.Errand("e1"),
    "document of an errand": source(errand.DOC, 11, at(50)),
    "mail": source("mail.message", 7, at(30)),
    "segment": source(screen.SEGMENT, 1, at(5)),
    "description": source(describe.DESCRIPTION, 1, at(5)),
    "hour": source(summary.HOUR, 1, T),
    "day": source(summary.DAY, 1, datetime(2026, 12, 8, tzinfo=UTC)),
}


@pytest.mark.parametrize("name", HIDDEN_THINGS)
def test_a_memory_does_not_tell_what_it_used_that_is_out_of_sight(ledger, name):
    ledger.add(11, errand.SOURCE, errand.SAID, "e1/1", at(50), payload={"said": "订票"})
    ledger.add(12, SECRETARY, MESSAGE, "msg", at(60))
    doc = ledger.remember(30, REMINDER, "r", consent.pack({HIDDEN_THINGS[name]}))
    ledger.index(doc, 30)
    ledger.visible = {SECRETARY}
    lines = [trace(ledger, [doc])[doc], pieces(ledger, [doc])[0].lineage]
    for x in lines:
        assert len(x.gaps) == 1 and x.gaps[0] in (Gap(lineage.HIDDEN), Gap(lineage.HIDDEN, known=True)) and not x.within({SECRETARY})
        assert [i.seq for i in x.inputs] == [30][:len(x.inputs)] and not x.images and not x.process
    assert affected(ledger, [1, 4, 5, 7, 11]) == affected(ledger, [999]) == lineage.Affected()
    got = affected(ledger, [12])                                      # one it may see: only a summary can have been made from that as well
    assert got.made_from == () and got.unresolved == ({doc: (Gap(lineage.HIDDEN),)} if name in ("hour", "day") else {})

    two = ledger.remember(31, REMINDER, "r2", consent.pack(set(HIDDEN_THINGS.values())))
    assert trace(ledger, [two])[two].gaps == (Gap(lineage.HIDDEN),)   # nor how many

    ledger.visible = {SECRETARY, PHONE, SCREEN, MAIL, errand.SOURCE}  # allowed to see all of it: the same answer as without a scope
    allowed = trace(ledger, [doc, two]), affected(ledger, [5]), affected(ledger, [7]), affected(ledger, [2])
    ledger.visible = None
    assert allowed == (trace(ledger, [doc, two]), affected(ledger, [5]), affected(ledger, [7]), affected(ledger, [2]))
    named = {"memo": PHONE, "errand": errand.SOURCE, "document of an errand": errand.SOURCE, "mail": MAIL, "segment": SCREEN, "description": SCREEN}
    assert named.get(name, "") in repr(allowed[0][doc]) and (Gap(lineage.HIDDEN) not in allowed[0][doc].gaps)


def test_a_summary_seen_in_part_is_not_named_and_not_dropped(ledger):
    """The hour was written from the screen and the phone. This caller may see the screen. That a memory used the hour is not said, and a changed frame still finds it."""
    doc = ledger.remember(30, HABIT, "h", consent.pack({source(summary.HOUR, 1, T)}))
    later = ledger.remember(31, HABIT, "h2", consent.pack({source(summary.HOUR, 6, at(60))}))           # an hour from the screen alone
    ledger.visible = {SECRETARY, SCREEN}
    got = trace(ledger, [doc, later])
    assert got[doc].gaps == (Gap(lineage.HIDDEN),) and lineage.HIDDEN not in {g.why for g in got[later].gaps} and got[later].gaps[0].start == at(60)
    assert affected(ledger, [1]).unresolved[doc] == (Gap(lineage.HIDDEN),)
    ledger.visible = None
    assert trace(ledger, [doc])[doc].gaps[0] == Gap(lineage.USED, lineage.MATERIAL, start=T, end=at(70))


# ───────────── The columns, the views, the upgrade ─────────────

ROOT = Path(__file__).resolve().parent.parent


def test_no_query_takes_all_columns_of_a_table_that_has_more_of_them_than_its_view():
    """The same text of a query means the table, or inside authorization.enter the view. PostgreSQL refuses a prepared query whose columns change."""
    star = re.compile(r"SELECT (?:\w+\.)?\*(?:,[^;]{0,200}?)?[\s\"']+FROM (?:\w+\.)?screen_(?:descriptions|summaries)\b")
    assert star.search('"SELECT * FROM screen_summaries') and star.search('"SELECT *, f(a, b) AS s FROM screen_summaries') and star.search('"SELECT d.*" " FROM public.screen_descriptions')
    assert [str(f.relative_to(ROOT)) for f in sorted((ROOT / "local_helper").rglob("*.py")) if star.search(f.read_text())] == []
    given = [f.name for f in sorted((ROOT / "local_helper").rglob("*.py")) if re.search(r"FROM public\.screen_|JOIN public\.screen_", f.read_text())]
    assert given == ["lineage.py", "summary.py"] and "inputs" not in summary._ROW


def test_the_upgrade_adds_one_column_to_two_tables_that_can_be_rebuilt():
    """No table, view or index, and the views of sql/036 stay as they are. The backup inventory (docs/backup-inventory.md) names the new column and
    still counts both tables among those that can be rebuilt."""
    lines = [x for x in (ROOT / "local_helper/sql/037_inputs.sql").read_text().splitlines() if x and not x.startswith("--")]
    tables = [re.fullmatch(r"ALTER TABLE (\w+) +ADD COLUMN inputs jsonb;", x)[1] for x in lines]
    rebuilt = (ROOT / "docs/backup-inventory.md").read_text().split("### 2.2")[1].split("### 2.3")[0]
    assert tables == ["screen_descriptions", "screen_summaries"] and all(f"| `{t}` |" in rebuilt for t in tables)
