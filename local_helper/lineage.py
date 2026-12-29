"""What an output was made from, and which outputs a changed record can have reached (docs/lineage.md).

  trace(conn, docs)      for each document: the exact record versions it was made from, and by which version of the program
  pieces(conn, docs)     its rows in full text, vectors and events: which characters each one holds, and where they came from
  affected(conn, seqs)   the outputs made from these record versions, and apart from them those whose sources are not fully known
  earlier(conn, seqs)    the versions these ones came after: what to ask affected() about when a record got a new version

A document is named the way search results name it: (source_id, kind, ext_id). A record version is records.seq. A version never changes,
so its number also fixes its content and its attachments.

Nothing is stored here. Most outputs already say what they were made from, or can be made again and compared. Only a model's text cannot:
screen descriptions and summaries keep what the model was given in their column `inputs`, written together with the text (sql/037).

Where the evidence is not enough, the answer has a gap, never a shorter list. A lineage with a gap is not complete, allows nothing
(Lineage.within), and turns up in affected() under unresolved whenever the changed record could be what is missing.

Every query names its tables without a schema, so inside authorization.enter it sees only what that caller may see. Records that are
out of sight are answered like records that do not exist, and an input out of sight is a gap that says nothing about it: no number, name,
source or time. This module decides no permission and changes nothing.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Collection, Iterable
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from psycopg import Connection
from pydantic import Field, ValidationError, model_validator

from . import cjk
from .contracts import Contract
from .erase import SUMMARY_SPAN
from .projections import describe, errand, screen, summary, voice
from .projections.screen_video import VIDEO
from .projections.search import BUCKET_DOCS
from .secretary import AUDIT_TYPED, CHECKLIST, CORRECTION, FACT, HABIT, LEARN, MESSAGE, PROACTIVE, REMINDER, SERVER, SOURCE as SECRETARY, consent, ledger

Doc = tuple[str, str, str]                                # source_id, kind, ext_id
LEVELS = {summary.HOUR: "hour", summary.DAY: "day"}
REMEMBERED = (FACT, HABIT, REMINDER, PROACTIVE)           # the assistant's own records that keep where they came from (consent.pack)
MATERIAL = (screen.FRAME, voice.MEMO, VIDEO)              # what an hour or a day is written from
ZONES = timedelta(hours=26)                               # a local day can lie this far from the same day in another time zone
# The assistant names a derived text by the record that its row in an index names. Everything else it used is a record of that kind itself.
NAMED_BY = {screen.SEGMENT: (screen.FRAME,), describe.DESCRIPTION: (screen.FRAME,), voice.TRANSCRIPT: (voice.MEMO,), errand.DOC: errand.PARTS,
            summary.HOUR: (screen.FRAME, voice.MEMO), summary.DAY: (screen.FRAME, voice.MEMO)}
INDEXED_BY = {"search_docs": "search", "chunks": "vectors"}      # table: the projector that writes it
INDEXES = ("screen_segments", "screen_descriptions", "screen_summaries", "voice_transcripts", "search", "vectors", "events_jsonld", "events_calendar")

# Why a lineage is not complete
NOT_RECORDED = "not_recorded"      # the inputs were not recorded, or what was recorded cannot be used (describe.recorded, describe.possible, _framed, _names)
FILE = "file"                      # a file that was read is no longer attached to the record it was read from
USED = "used"                      # a memory names a segment, a summary or an errand it used, not every record behind it, or an errand a number that can stand for one (_left_open)
VERSION = "version"                # the record is known, but not which of its versions was read, or whether it was read at all
UNCLEAR, LOST = "unclear", "lost"  # the assistant itself noted that it could not tell, or that a source was erased
STALE = "stale"                    # an index row that is not known to hold the document as it is now
NO_OUTPUT = "no_output"            # there is no such document
HIDDEN = "hidden"                  # an input this caller cannot see, or that does not exist: the answer is the same
ERASED = "erased"                  # an input whose content was erased


@dataclass(frozen=True)
class Gap:
    """Something that is not known, and the records it can stand for. A limit left empty limits nothing. known: the input is identified
    and only its content is out of reach, so it stands for no other record. start, end: for a video record, the time of its frames (_shown_at)."""

    why: str
    kinds: tuple[str, ...] = ()
    source: str | None = None
    ext_id: str | None = None                # this record, or one below it (id/…)
    start: datetime | None = None
    end: datetime | None = None
    known: bool = False

    def may(self, r: dict) -> bool:
        return (not self.known and (not self.kinds or r["kind"] in self.kinds) and self.source in (None, r["source_id"])
                and (self.ext_id is None or r["ext_id"] == self.ext_id or r["ext_id"].startswith(self.ext_id + "/"))
                and (self.start is None or r["t_end"] >= self.start) and (self.end is None or r["t_event"] <= self.end))


@dataclass(frozen=True)
class Input:
    """One record version. superseded: a newer version of the record is the current one. spans: which characters of its text were used, where it was
    not all of them, and () for none: only its time and window counted, or it is why text shown before was left out. A memo's text is its transcript."""

    seq: int
    source: str
    kind: str
    ext_id: str
    content: str
    files: tuple[str, ...] = ()
    superseded: bool = False
    spans: tuple[tuple[int, int], ...] | None = None


@dataclass(frozen=True)
class Lineage:
    doc: Doc
    inputs: tuple[Input, ...] = ()
    process: dict = field(default_factory=dict)       # the versions of the program, the prompt and the model
    images: tuple[dict, ...] = ()                     # the screenshots a description was written from: frame, file, position, and the video record
    left_out: tuple[int, ...] = ()                    # inputs the model was only given the number of, because the prompt was full
    gaps: tuple[Gap, ...] = ()
    before: int | None = None                         # the output is a record itself, or written from records up to this one: nothing later can have reached it

    @property
    def complete(self) -> bool:
        return not self.gaps

    @property
    def sources(self) -> frozenset[str]:
        return frozenset({self.doc[0], *(i.source for i in self.inputs)})

    def within(self, sources: Collection[str]) -> bool:
        """Whether everything this was made from is known and lies in these sources. A gap is a no, whatever the known part says."""
        return self.complete and self.sources <= set(sources)

    def uses(self, seqs: Collection[int]) -> bool:
        return any(i.seq in seqs for i in self.inputs)

    def may_use(self, r: dict) -> bool:
        return (self.before is None or r["seq"] < self.before) and any(g.may(r) for g in self.gaps)


@dataclass(frozen=True)
class Piece:
    """One row of an index.

    span: which characters of the text that this index was given it holds: the title, a line break, and the body, or the body alone where there is no title. For search_docs
    these are positions in that text as it is. For chunks they are positions in the same text without the white space at both ends (vectors.split_chunks strips it before
    it cuts): text.strip()[slice(*span)], not text[slice(*span)]. None: an event, a row that is stale, or an index whose steps are not known."""

    table: str
    part: int                                # search_docs.seg, chunks.ordinal, events.event_id
    span: tuple[int, int] | None
    text_sha256: str | None                  # the key of its vector in embed_cache
    made_by: str | None
    lineage: Lineage


@dataclass(frozen=True)
class Affected:
    made_from: tuple[Doc, ...] = ()          # made from one of these versions
    unresolved: dict[Doc, tuple[Gap, ...]] = field(default_factory=dict)      # not known to be, and not ruled out
    behind: tuple[str, ...] = ()             # projectors that still have something to process: their rows can hold older text

    @property
    def settled(self) -> bool:
        """Whether made_from is the whole answer."""
        return not self.unresolved and not self.behind


@dataclass
class _Found:
    """What a table says about one document, before the records are looked up."""

    seqs: set[int] = field(default_factory=set)
    gaps: list[Gap] = field(default_factory=list)
    process: dict = field(default_factory=dict)
    spans: dict[int, tuple[tuple[int, int], ...]] = field(default_factory=dict)
    images: tuple[dict, ...] = ()
    left_out: tuple[int, ...] = ()
    before: int | None = None
    files: set[tuple[int, str]] = field(default_factory=set)       # files that were read, and the record each was attached to
    left: Callable[[dict[int, dict]], _Found | None] | None = None     # what is left to say if the ledger shows that this is not possible, None if it is (_lineage)
    maybe: set[int] = field(default_factory=set)                   # one of several versions was read, not known which: what only some of them bring with them
    # What a memory names. What the caller cannot see of it is taken out before anything is answered (_kept)
    records: set[Doc] = field(default_factory=set)                 # records known by name: the version is looked up
    turns: set[tuple[str, int]] = field(default_factory=set)       # turns of a conversation: the message is looked up
    errands: list[Gap] = field(default_factory=list)               # gaps that name the source of the errands
    summaries: list[tuple[tuple[datetime, datetime], tuple[Gap, ...]]] = field(default_factory=list)      # the time a summary is about, and its gaps


# ───────────── Queries ─────────────

_PAIRS = "(SELECT * FROM unnest(%s::text[], %s::text[]))"
_DOCS = "(SELECT * FROM unnest(%s::text[], %s::text[], %s::text[]))"
# The views in public_visible do not have the column inputs. The unqualified table decides which rows this caller sees, public adds the column.
_RECORDS = ("SELECT r.seq, r.source_id, r.kind, r.ext_id, r.t_event, r.content_sha256, r.erased_by IS NOT NULL AS erased,"
            " EXISTS (SELECT 1 FROM records n WHERE n.source_id = r.source_id AND n.kind = r.kind AND n.ext_id = r.ext_id AND n.erased_by IS NULL"
            "  AND (n.t_captured, n.seq) > (r.t_captured, r.seq)) AS superseded,"
            " ARRAY(SELECT DISTINCT b.sha256 FROM record_blobs b WHERE b.record_seq = r.seq ORDER BY b.sha256) AS files"
            " FROM records r WHERE r.seq = ANY(%s)")
_VERSIONS = f"SELECT seq, source_id, kind, ext_id, t_event FROM records WHERE (source_id, kind, ext_id) IN {_DOCS}"
_BUILT = "SELECT name, version, fingerprint FROM projections"
_SEGMENTS = f"SELECT source_id, ext_id, frame_seqs, t_start, t_end FROM screen_segments WHERE (source_id, ext_id) IN {_PAIRS}"
_DESCRIPTIONS = ("SELECT d.source_id, d.ext_id, d.frame_seqs, d.image_seqs, d.t_start, d.t_end, d.prompt, d.model, d.image_width, d.described_at, p.inputs"
                 " FROM screen_descriptions d JOIN public.screen_descriptions p ON p.source_id = d.source_id AND p.ext_id = d.ext_id"
                 f" WHERE d.what IS NOT NULL AND (d.source_id, d.ext_id) IN {_PAIRS}")
_TRANSCRIPTS = f"SELECT source_id, ext_id, record_seq, audio_sha256, model, names_dict FROM voice_transcripts WHERE text IS NOT NULL AND (source_id, ext_id) IN {_PAIRS}"
_SUMMARIES = ("SELECT s.source_id, s.level, s.t_start, s.seq, s.prompt, s.model, s.summarized_at, p.inputs, LEAST(s.t_start, h.a) AS a, GREATEST(s.t_end, h.b) AS b"
              " FROM screen_summaries s JOIN public.screen_summaries p ON p.source_id = s.source_id AND p.level = s.level AND p.t_start = s.t_start"
              " LEFT JOIN LATERAL (SELECT min(x.t_start) AS a, max(x.t_end) AS b FROM screen_summaries x WHERE s.level = 'day' AND x.level = 'hour' AND x.day = s.day) h ON true"
              " WHERE s.summary IS NOT NULL AND (s.source_id, s.level, s.t_start) IN (SELECT * FROM unnest(%s::text[], %s::text[], %s::timestamptz[]))")
_OWN = ("SELECT * FROM (SELECT DISTINCT ON (kind, ext_id) seq, source_id, kind, ext_id, gone, payload FROM records"
        f" WHERE erased_by IS NULL AND (source_id, kind, ext_id) IN {_DOCS} ORDER BY kind, ext_id, t_captured DESC, seq DESC) r WHERE NOT gone")
_OWN_AT = "SELECT seq, source_id, kind, ext_id, payload FROM records WHERE erased_by IS NULL AND seq = ANY(%s)"
# Without a scope the name records is the table itself, and nothing is hidden.
_UNSCOPED = "to_regclass('records') = 'public.records'::regclass"
_IN_SIGHT = f"SELECT s AS source_id FROM unnest(%s::text[]) s WHERE {_UNSCOPED} OR s IN (SELECT source_id FROM sources)"
# The records that a memory names by number. The ledger gave out these numbers and keeps every record: where nothing is hidden, one without a record is wrong,
# and has a row without a kind here.
_NAMED = ("SELECT n.seq, r.source_id, r.kind, r.t_event FROM unnest(%s::bigint[]) n(seq) LEFT JOIN records r ON r.seq = n.seq"
          f" WHERE r.seq IS NOT NULL OR {_UNSCOPED}")
_ERRANDS_NAMED = "SELECT DISTINCT split_part(ext_id, '/', 1) AS id FROM records WHERE source_id = %s AND split_part(ext_id, '/', 1) = ANY(%s)"
# Every version of these remembered lines, as consent._quoted looks them up: only what the assistant wrote itself
_LINES = ("SELECT seq, source_id, kind, ext_id, t_event, payload FROM records WHERE erased_by IS NULL AND source_id = %s AND kind = ANY(%s) AND device_id = %s"
          " AND ext_id = ANY(%s)")
# Those of these times whose screen frames and memos all come from sources this caller may see: the rule by which the view of screen_summaries
# shows a summary (sql/036).
_OPEN_TIMES = (f"SELECT v.a, v.b FROM unnest(%s::timestamptz[], %s::timestamptz[]) v(a, b) WHERE {_UNSCOPED}"
               " OR summary_sources('hour', NULL, v.a, v.b) <@ NULLIF(current_setting('local_helper.analyzed', true), '')::text[]")
_SAID = ("SELECT t.conversation_id, t.turn, t.message_id FROM chat_turns t"
         " WHERE (t.conversation_id, t.turn) IN (SELECT * FROM unnest(%s::text[], %s::int[]))")
_ROWS = " UNION ".join(f"SELECT source_id, kind, ext_id, record_seq FROM {t} WHERE {{}}" for t in ("search_docs", "chunks", "events"))
_ROWS_OF = _ROWS.format(*[f"(source_id, kind, ext_id) IN {_DOCS}"] * 3)
_ROWS_FROM = _ROWS.format(*["record_seq = ANY(%s)"] * 3)
_PIECES = ("SELECT 'search_docs' AS tab, source_id, kind, ext_id, seg::bigint AS part, record_seq, t_event, body AS text, NULL::text AS text_sha256, NULL::text AS made_by"
           f" FROM search_docs WHERE (source_id, kind, ext_id) IN {_DOCS}"
           " UNION ALL SELECT 'chunks', source_id, kind, ext_id, ordinal::bigint, record_seq, t_event, text, text_sha256, space"
           f" FROM chunks WHERE (source_id, kind, ext_id) IN {_DOCS}"
           " UNION ALL SELECT 'events', source_id, kind, ext_id, event_id, record_seq, t_start, NULL, NULL, extractor || '@' || extractor_version"
           f" FROM events WHERE (source_id, kind, ext_id) IN {_DOCS} ORDER BY 1, 2, 3, 4, 5")
# The ten minutes an index has yet to write again: asked to (projection_touches), or a record with a version in them that it has not read.
_UNREAD = ("SELECT v.name, v.source_id, v.bucket FROM unnest(%s::text[], %s::text[], %s::timestamptz[]) v(name, source_id, bucket)"
           " LEFT JOIN projections p ON p.name = v.name"
           " WHERE EXISTS (SELECT 1 FROM projection_touches t WHERE t.name = v.name AND t.source_id = v.source_id AND t.bucket = v.bucket)"
           " OR EXISTS (SELECT 1 FROM records r JOIN records o ON o.source_id = r.source_id AND o.kind = r.kind AND o.ext_id = r.ext_id"
           "  WHERE r.source_id = v.source_id AND r.seq > COALESCE(p.cursor_seq, 0) AND o.t_event >= v.bucket AND o.t_event < v.bucket + %s)")
# Candidates for affected(). Every one of them is traced afterwards, so these may find too much and must not find too little. A row whose inputs cannot
# be used does not say so here: only the records decide that (_lineage). So everything near in time, or of the same name, is a candidate, whatever its row says.
_SEGMENTS_FROM = ("SELECT g.source_id, g.ext_id FROM screen_segments g WHERE g.frame_seqs && %s::bigint[]"
                  " OR EXISTS (SELECT 1 FROM unnest(%s::text[], %s::timestamptz[], %s::timestamptz[]) v(s, a, b)"
                  "  WHERE v.s = g.source_id AND g.t_end >= v.a AND g.t_start <= v.b)")
_DESCRIPTIONS_FROM = ("SELECT d.source_id, d.ext_id FROM screen_descriptions d JOIN public.screen_descriptions p ON p.source_id = d.source_id AND p.ext_id = d.ext_id"
                      " WHERE d.what IS NOT NULL AND (d.frame_seqs && %s::bigint[] OR (p.inputs->'seqs') @> ANY(%s::text[]::jsonb[])"
                      " OR EXISTS (SELECT 1 FROM unnest(%s::text[], %s::timestamptz[], %s::timestamptz[]) v(s, a, b)"
                      "  WHERE v.s = d.source_id AND d.t_end >= v.a AND d.t_start - %s <= v.b))")
_TRANSCRIPTS_FROM = f"SELECT source_id, ext_id FROM voice_transcripts WHERE text IS NOT NULL AND (record_seq = ANY(%s) OR (source_id, ext_id) IN {_PAIRS})"
_SUMMARIES_FROM = ("SELECT s.source_id, s.level, s.t_start FROM screen_summaries s"
                   " JOIN public.screen_summaries p ON p.source_id = s.source_id AND p.level = s.level AND p.t_start = s.t_start"
                   " WHERE s.summary IS NOT NULL AND ((p.inputs->'seqs') @> ANY(%s::text[]::jsonb[])"
                   " OR EXISTS (SELECT 1 FROM unnest(%s::timestamptz[], %s::timestamptz[]) v(a, b) WHERE s.t_start - %s <= v.b AND s.t_end + %s >= v.a))")
_REMEMBERED_AFTER = "SELECT DISTINCT source_id, kind, ext_id FROM records WHERE source_id = %s AND kind = ANY(%s) AND erased_by IS NULL AND seq > %s"
_ERRANDS_AFTER = "SELECT DISTINCT split_part(ext_id, '/', 1) AS id FROM records WHERE source_id = %s AND erased_by IS NULL AND seq > %s"
_EARLIER = ("SELECT DISTINCT o.seq FROM records r JOIN records o ON o.source_id = r.source_id AND o.kind = r.kind AND o.ext_id = r.ext_id"
            " AND (o.t_captured, o.seq) < (r.t_captured, r.seq) WHERE r.seq = ANY(%s) ORDER BY o.seq")
# A cursor at 0 is a projector that is off or has not begun. Only what this caller may see counts: news of a hidden source would tell that it exists.
_BEHIND = ("SELECT p.name FROM projections p WHERE p.name = ANY(%s) AND p.cursor_seq > 0 AND (EXISTS (SELECT 1 FROM records r WHERE r.seq > p.cursor_seq)"
           " OR EXISTS (SELECT 1 FROM projection_touches t JOIN sources s ON s.source_id = t.source_id WHERE t.name = p.name)) ORDER BY p.name")


def _columns(rows: Collection[tuple], width: int) -> list[list]:
    return [[r[i] for r in rows] for i in range(width)]


def _is_own(doc: Doc) -> bool:
    return doc[0] == SECRETARY and doc[1] in REMEMBERED


def _is_silent(r: dict) -> bool:
    """The assistant wrote this record, and it is not one of those that say what they came from (REMEMBERED). consent.found_in calls it unclear too.
    What he said to it (MESSAGE) comes from nobody else."""
    return r["source_id"] in (SECRETARY, consent.GW_SOURCE) and r["kind"] not in (*REMEMBERED, MESSAGE)


def _is_made(kind: str) -> bool:
    """Made from several records: an index row names only one of them."""
    return kind in BUCKET_DOCS or kind == errand.DOC


def _start(ext_id: str) -> datetime | None:
    """The time that a summary is named by. None: not the name of a summary."""
    with suppress(ValueError):
        if summary.ext_id(start := datetime.fromisoformat(ext_id)) == ext_id:
            return start
    return None


def _names(doc: Doc, r: dict) -> bool:
    """Whether a row of this document can name this record as one its text was made from. The record has the name of the document, or the one the document is named after.
    An hour has a time for its name, a message of the screen what it says. The row of a day only says which record to open: it is the one its first hour begins
    with, and when that hour failed, none of its text went into the day."""
    source, kind, ext_id = doc
    if kind == summary.DAY or r["kind"] not in NAMED_BY.get(kind, (kind,)):
        return False
    if kind == summary.HOUR:
        return (start := _start(ext_id)) is not None and start <= r["t_event"] < _period(kind, start)[1]
    return r["source_id"] == source and (kind == screen.MESSAGE or (errand.id_of(r["ext_id"]) if kind == errand.DOC else r["ext_id"]) == ext_id)


# ───────────── What one row says ─────────────
# A row can be damaged, and a number in it can be that of any record. It counts only if the program can have written it there: a row that names an impossible record names
# none, and the gap says what it can have been. Only the records tell, so each _Found brings along what is left of it if they do not agree (left).

def _earlier_frames(why: str, start: datetime, end: datetime | None = None, source: str | None = None) -> Gap:
    """A description leaves out text that the same window showed in the hour before it. The frames that showed it are inputs too, and only its record names them."""
    return Gap(why, (screen.FRAME,), source, start=start - describe.CONTEXT, end=(end or start) - timedelta.resolution)


def _framed(r: dict, process: dict, besides: Iterable[Gap] = ()) -> _Found:
    """The frames that the row of a segment, or of its description, names: of its source, within one ten minutes, in order of time, and the first gives the row its name
    (screen.segments). If they are not that, none of them counts. A number without a record is wrong as well: whoever sees the row sees every frame of its source. If they
    do not reach from its start to its end, others are missing. Either way it can be any frame of its time. besides: what the row leaves open about other records.
    A column that is no list of numbers (describe.flat) names none either, and is not looked up."""
    source, seqs = r["source_id"], describe.flat(r["frame_seqs"])
    unknown = [Gap(NOT_RECORDED, (screen.FRAME,), source, start=r["t_start"], end=r["t_end"]), *besides]
    if seqs is None:
        return _Found(gaps=unknown, process=process)

    def left(records: dict[int, dict]) -> _Found | None:
        frames = [x for n in seqs if (x := records.get(n)) and x["kind"] == screen.FRAME and x["source_id"] == source]
        order = [(x["t_event"], x["seq"]) for x in frames]
        can = (bool(frames) and len(frames) == len(seqs) and order == sorted(set(order)) and frames[0]["ext_id"] == r["ext_id"]
               and order[-1][0] < screen.bucket_of(order[0][0]) + screen.BUCKET)
        if can and (order[0][0], order[-1][0]) == (r["t_start"], r["t_end"]):
            return None
        return _Found(set(seqs) if can else set(), unknown, process)
    return _Found(set(seqs), list(besides), process, left=left)


def _described(r: dict) -> _Found:
    """A description. Its own frames are named by the row, everything else only by inputs."""
    process, source = {k: r[k] for k in ("prompt", "model", "image_width")}, r["source_id"]
    frames = _framed(r, process, [_earlier_frames(NOT_RECORDED, r["t_start"], source=source), *(
        [Gap(NOT_RECORDED, (VIDEO,), source, start=r["t_start"], end=r["t_end"])] if r["image_seqs"] else [])])
    x = describe.recorded(r["inputs"], r["described_at"], r["frame_seqs"], r["image_seqs"])
    return frames if x is None else _recorded(
        x, process, lambda records: frames.left(records) or (None if describe.possible(x, describe.DESCRIBED, r["t_start"], r["t_end"], records) else frames))


def _summarized(r: dict) -> _Found:
    """An hour or a day. a, b: the time its material can come from. A segment is cut at ten minutes, so it can end that much after the hour.
    The record an hour's row names is always one of its inputs. Not so for a day: when that hour failed, none of its text went in."""
    process = {k: r[k] for k in ("prompt", "model")}
    x, end = describe.recorded(r["inputs"], r["summarized_at"], [r["seq"]] if r["level"] == "hour" else ()), r["b"] + screen.BUCKET
    open_ = {summary.SUMMED: [Gap(NOT_RECORDED, MATERIAL, start=r["a"], end=end), _earlier_frames(NOT_RECORDED, r["a"])],
             summary.DESCRIBED: [Gap(NOT_RECORDED, (VIDEO,), start=r["a"], end=end), _earlier_frames(NOT_RECORDED, r["a"], r["b"])]}
    unknown = _Found(gaps=open_[summary.SUMMED], process=process)
    if x is None:
        return unknown
    return _recorded(x, process | ({"memo_prompt": x["memo_prompt"][0]} if "memo_prompt" in x else {}),
                     lambda records: None if describe.possible(x, r["level"], r["a"], r["b"], records) else unknown, [g for why in x["gaps"] for g in open_[why]])


def _recorded(x: dict, process: dict, left: Callable[[dict[int, dict]], _Found | None], gaps: Iterable[Gap] = ()) -> _Found:
    """What was written down next to a text (describe.inputs)."""
    return _Found(set(x["seqs"]), list(gaps), process, {n: tuple((a, b) for a, b in spans) for n, spans in x["cut"]}, tuple(x["images"]),
                  tuple(x.get("left_out", ())), files={(n, sha) for n, sha in x["files"]}, left=left)


def _named(doc: Doc, seqs: Iterable[int], gaps: Iterable[Gap] = (), **more) -> _Found:
    """What rows of this document say that name a version of one record. One that names another record (_names), or one that whoever sees the row cannot see, is wrong:
    then nothing says which version it holds."""
    x, (source, kind, ext_id) = _Found(set(seqs), list(gaps), **more), doc
    unknown = x.gaps or [Gap(NOT_RECORDED, NAMED_BY.get(kind, (kind,)), source, None if kind == screen.MESSAGE else ext_id)]
    x.left = lambda records: None if all(n in records and _names(doc, records[n]) for n in x.seqs) else _Found(gaps=unknown, process=x.process)
    return x


# What the ledger and its queries can hold, and times that can be added to. A value outside of these was never written by the assistant.
Name = Annotated[str, Field(min_length=1)]
Turn = Annotated[int, Field(ge=1, lt=2**31)]                                        # chat_turns.turn
FIRST, LAST = datetime(1, 1, 8, tzinfo=timezone.utc), datetime(9999, 12, 24, tzinfo=timezone.utc)


class _Used(Contract):
    kind: Name
    seq: describe.Seq | None
    t: str
    since: Annotated[int, Field(ge=0, lt=2**63)]

    @model_validator(mode="after")
    def _has_a_time(self) -> _Used:
        if not (self.kind in (FACT, HABIT) and self.t.isdecimal()):                 # consent.recalled writes the milliseconds
            t = datetime.fromisoformat(self.t)                                      # not a time: a ValueError as well
            if t.tzinfo is None or not FIRST <= t <= LAST:
                raise ValueError("a time without its zone, or one that cannot be added to")
        return self


class _Seen(Contract, extra="ignore"):
    """What consent.pack writes. A field that is not here is for consent.unpack to judge."""
    turns: list[tuple[Name, Turn]]
    errands: list[Name]
    memos: list[tuple[Name, Name]]
    checks: list[Name]
    typed: list[tuple[Literal[CORRECTION, LEARN, REMINDER], Name]]
    used: list[_Used]
    marks: list[consent.Mark]


def _told(r: dict) -> set[consent.Source]:
    """The sources that one version of the assistant's own record kept. Some old records have another shape there, `[]` for one, or name a record that did not exist
    yet. That says nothing: this record is unclear, like one that kept no sources at all, and the others asked about with it are not affected."""
    p = r["payload"]
    seen = p.get("seen")
    if "seen" not in p and r["kind"] in (FACT, HABIT):       # from before seen: where it was said, if that can be read
        with suppress(KeyError, TypeError):
            seen = consent.pack(consent.born(p["origin"]))
    try:
        got = _Seen.model_validate_json(json.dumps(seen))     # Contract converts no types. Read as JSON, a pair can be an array (describe.recorded)
    except ValidationError:
        return {consent.UNCLEAR}
    return consent.unpack(seen) if all(x.seq is None or x.seq < r["seq"] for x in got.used) else {consent.UNCLEAR}


def _period(kind: str, start: datetime) -> tuple[datetime, datetime]:
    """The time that the hour or the day of this start is about, as far as the start alone tells."""
    slack = ZONES if kind == summary.DAY else timedelta(0)
    return start - slack, start + SUMMARY_SPAN[kind][1] + slack


def _fits(s: consent.Used, r: dict) -> bool:
    """Whether this can be the record that the assistant named together with the kind and the time of what it used. All three describe one thing (consent.at), so where
    they do not fit, one of them is wrong, and nobody can tell which. The time is that of the record itself, with these exceptions of the producers (gateway.gather,
    consent.recalled): a period has its start, an errand the time of its first record, a day in the calendar its midnight here, a remembered line milliseconds."""
    if r["kind"] not in NAMED_BY.get(s.kind, (s.kind,)):
        return False
    if s.kind in (FACT, HABIT) and s.t.isdecimal():
        return s.t == str(ledger.ms(r["t_event"]))
    t = datetime.fromisoformat(s.t)
    slack = ZONES if s.kind == "calendar.event" else timedelta(0)
    a, b = _period(s.kind, t) if s.kind in LEVELS else (t, LAST) if s.kind == errand.DOC else (t - slack, t + slack)
    return a <= r["t_event"] <= b


def _whenever(told: Iterable[consent.Source]) -> set[consent.Source]:
    """The same sources, without when each was used: of two times consent.pack keeps the first."""
    return {replace(s, since=0) if isinstance(s, consent.Used) else s for s in told}


def _remembered(before: int, told: set[consent.Source], named: dict[int, dict]) -> _Found:
    """One version of a remembered fact, a habit, a reminder, a message of the assistant, by its number: the sources it kept (consent.Source). named: the records that
    those name by number, as far as this caller sees them. If one is not what the assistant says it is, none of this can be relied on, and all of it is unclear.
    What it used is named as in the assistant's evidence: one number, which for a segment is only its first frame."""
    out, used = _Found(before=before), [s for s in told if isinstance(s, consent.Used)]
    if any(s.seq in named and not _fits(s, named[s.seq]) for s in used):
        told = {consent.UNCLEAR}
    for s in told:
        match s:
            case consent.Used(kind=kind, seq=seq, t=t) if kind in LEVELS:
                a, b = _period(kind, datetime.fromisoformat(t))
                if seq is None or seq in named:
                    out.summaries.append(((a, b), (Gap(USED, MATERIAL, start=a, end=b + screen.BUCKET), _earlier_frames(USED, a))))
                else:
                    out.gaps.append(Gap(HIDDEN))
            case consent.Used(seq=None):
                out.gaps.append(Gap(USED))
            case consent.Used(kind=kind, seq=seq, t=t):
                out.seqs.add(seq)
                if kind in (screen.SEGMENT, describe.DESCRIPTION) and seq in named:            # not in it: the number itself is out of sight (_lineage)
                    start, source = datetime.fromisoformat(t), named[seq]["source_id"]
                    out.gaps.append(Gap(USED, (screen.FRAME, VIDEO), source, start=start, end=screen.bucket_of(start) + screen.BUCKET))
                    if kind == describe.DESCRIPTION:
                        out.gaps.append(_earlier_frames(USED, start, source=source))
                elif kind == errand.DOC or kind in errand.PARTS:
                    out.errands.append(Gap(USED, source=errand.SOURCE))
                elif seq in named and _is_silent(named[seq]):
                    out.gaps.append(Gap(UNCLEAR))
            case consent.Errand(id=i):
                out.errands.append(Gap(USED, source=errand.SOURCE, ext_id=i))
            case consent.Memo(source=source, ext_id=ext_id):
                out.records.add((source, voice.MEMO, ext_id))
            case consent.Typed(kind=kind, id=i):
                out.records.add((SECRETARY, AUDIT_TYPED, f"{CHECKLIST}/{i}") if kind == CHECKLIST else (SECRETARY, kind, i))
            case (conversation, turn):
                out.turns.add((conversation, turn))
            case consent.LOST:
                out.gaps.append(Gap(LOST))
            case _:
                out.gaps.append(Gap(UNCLEAR))
    return out


# ───────────── Forward ─────────────

def _telling(conn: Connection, records: dict[int, dict], seqs: Iterable[int]) -> list[dict]:
    """Those of these records that say themselves what they came from, with their content. One that was erased says nothing, and is not among them."""
    own = sorted(n for n in seqs if n in records and _is_own((records[n]["source_id"], records[n]["kind"], "")))
    return conn.execute(_OWN_AT, (own,)).fetchall() if own else []


def _kept(conn: Connection, rows: Iterable[dict]) -> dict[int, _Found]:
    """What these versions of the assistant's own records say they came from, by their numbers. Names are looked up here. One this caller cannot
    see becomes a gap without the name. One that is not there, where the caller would see it, leaves only its kind known.
    This is the one proof for such a record, whoever names it: a document of its own, a row of an index, a line or a number in an errand (_errands).
    If one came from another of them, by number or by name, it has to list what that one came from as well: consent.recalled and consent.given write both. With something
    missing here, more can be: what is listed counts, and it is not all. That holds for every one that is listed, so a chain of them needs no walk."""
    told = {r["seq"]: _told(r) for r in rows}
    used = {s.seq for x in told.values() for s in x if isinstance(s, consent.Used) and s.seq is not None}
    named = {r["seq"]: r for r in conn.execute(_NAMED, (sorted(used),)).fetchall()} if used else {}
    found = {n: _remembered(n, x, named) for n, x in told.items()}
    turns = sorted(set().union(*(x.turns for x in found.values())))
    said = {(r["conversation_id"], r["turn"]): r["message_id"] for r in conn.execute(_SAID, _columns(turns, 2)).fetchall()} if turns else {}
    for x in found.values():
        x.records |= {(SECRETARY, MESSAGE, said[turn]) for turn in x.turns if turn in said}
        x.gaps += [Gap(VERSION, (MESSAGE,), SECRETARY)] if x.turns - said.keys() else []
    versions: dict[Doc, list[int]] = {}
    if names := sorted(set().union(*(x.records for x in found.values()))):
        for r in conn.execute(_VERSIONS, _columns(names, 3)).fetchall():
            versions.setdefault((r["source_id"], r["kind"], r["ext_id"]), []).append(r["seq"])
            named[r["seq"]] = r
    errands = {g.ext_id for x in found.values() for g in x.errands}                       # None: the document of one, known by a number
    sources = {source for source, *_ in names} | ({errand.SOURCE} if errands else set())
    sight = {r["source_id"] for r in conn.execute(_IN_SIGHT, (sorted(sources),)).fetchall()} if sources else set()
    there = {r["id"] for r in conn.execute(_ERRANDS_NAMED, (errand.SOURCE, sorted(errands - {None}))).fetchall()} if errands - {None} else set()
    times = sorted({t for x in found.values() for t, _ in x.summaries})
    whole = {(r["a"], r["b"]) for r in conn.execute(_OPEN_TIMES, _columns(times, 2)).fetchall()} if times else set()
    for x in found.values():
        for source, kind, ext_id in sorted(x.records):
            known = versions.get((source, kind, ext_id), [])
            read = [n for n in known if n < x.before]
            if len(read) == 1:
                x.seqs.add(read[0])
            else:
                x.gaps.append(Gap(VERSION, (kind,), source, ext_id) if known else Gap(VERSION, (kind,)) if source in sight else Gap(HIDDEN, known=True))
        x.gaps += [replace(g, ext_id=g.ext_id if g.ext_id in there else None) if errand.SOURCE in sight else Gap(HIDDEN, known=True) for g in x.errands]
        for t, gaps in x.summaries:
            x.gaps += gaps if t in whole else [Gap(HIDDEN)]       # a summary out of sight can still be made from records in sight: it stands for any of them
    came = {r["seq"]: _whenever(_told(r)) for r in _telling(conn, named, set().union(*(x.seqs for x in found.values())))}
    for n, x in found.items():
        if not _whenever(told[n]) >= set().union(*(came.get(s, ()) for s in x.seqs)):
            x.gaps.append(Gap(UNCLEAR))
    return found


def _cited(conn: Connection, seqs: set[int]) -> dict[int, _Found]:
    """What comes with each of these records for one that gives only its number (errand.recalled). One that the assistant remembered brings what it came from (_kept).
    For any other the number is all there is, and where it does not tell what was read, that is a gap. Nothing is followed further."""
    records = _versions(conn, seqs)
    kept = _kept(conn, _telling(conn, records, seqs))
    return {n: kept.get(n) or _Found(gaps=_left_open(records.get(n))) for n in seqs}


def _left_open(r: dict | None) -> list[Gap]:
    """What a bare number leaves open. A record that only holds what its source sent, a mail or a note, leaves nothing open."""
    if r is None:                                                      # out of sight, or not there. It can have been made from a record in sight
        return [Gap(HIDDEN)]
    if _is_own((r["source_id"], r["kind"], "")):                       # erased, and what it came from with it
        return [Gap(ERASED)]
    if _is_silent(r):
        return [Gap(UNCLEAR)]
    if r["source_id"] == errand.SOURCE:                                # stands for the document of the errand, and so for everything that was written from
        return [Gap(USED)]
    if r["kind"] in NAMED_BY[summary.DAY]:                             # as well as itself, a segment, a description, a transcript, an hour or a day is found by it
        return [Gap(USED, MATERIAL, start=r["t_event"] - ZONES, end=r["t_event"] + ZONES)]       # a day, and the hour before it
    return []


def _own(conn: Connection, docs: list[Doc]) -> dict[Doc, _Found]:
    rows = conn.execute(_OWN, _columns(docs, 3)).fetchall()
    found = _kept(conn, rows)
    return {(r["source_id"], r["kind"], r["ext_id"]): found[r["seq"]] for r in rows}


def _errands(conn: Connection, ids: list[str]) -> dict[Doc, _Found]:
    """The documents of these errands: the records written into each one, and the remembered lines those were written from, with what these came from in turn
    (errand.recalled). A step names the versions the model was given. A line that it quotes with its times is the version of these times, and has to read like that:
    where none does, one of the two is wrong, and nobody can tell which. The same with a number next to the line. Without either it is the one that was given, and where
    that is not recorded, any version with this line. What all of them share was used, the rest may have been. A number alone is that record (_cited)."""
    heads = {(h["source_id"], h["kind"], h["ext_id"]): (h["seq"], {r["seq"]: errand.recalled(r) for r in h["records"]}) for h, _, _ in errand.docs(conn, ids)}
    names = sorted({k[0] for _, steps in heads.values() for versions, quotes, *_ in steps.values() for k in (*versions, *quotes)})
    lines = conn.execute(_LINES, (SECRETARY, [FACT, HABIT], SERVER, names)).fetchall() if names else []
    kept = _kept(conn, lines) | _cited(conn, {n for _, steps in heads.values() for _, _, seqs, _ in steps.values() for n in seqs})
    key = {r["seq"]: [r["ext_id"], r["payload"].get("created_ms"), ledger.ms(r["t_event"])] for r in lines}
    # No such version: gone, or never there. For a caller who may not see what the assistant remembers, out of sight: it can have been made from a record in sight
    missing = Gap(LOST) if names and conn.execute(_IN_SIGHT, ([SECRETARY],)).fetchall() else Gap(HIDDEN)
    out = {}
    for doc, (last, steps) in heads.items():
        x = out[doc] = _Found(set(steps), before=last)
        for n, (versions, quotes, seqs, whole) in steps.items():
            x.gaps += [] if whole else [Gap(UNCLEAR)]
            before = [r for r in lines if r["seq"] < n]
            given = [{r["seq"] for r in before if key[r["seq"]] == k} for k in versions]
            quoted = []
            for i, text, version, seq in quotes:
                same = {r["seq"] for r in before if (r["ext_id"], r["payload"].get("line")) == (i, text) and seq in (None, r["seq"])}
                quoted.append({m for m in same if key[m] == version} if version else same.intersection(set().union(*given)) or same)
            for one_of in (*given, *quoted, *({m} for m in seqs)):
                if one_of:
                    each = [kept[m].seqs | {m} for m in one_of]
                    x.seqs |= set.intersection(*each)
                    x.maybe |= set.union(*each)
                    x.gaps += [g for m in one_of for g in kept[m].gaps]
                else:
                    x.gaps.append(missing)
    return out


def _written(conn: Connection, rows: set[tuple[Doc, int]]) -> dict[tuple[Doc, int], Lineage]:
    """Index rows that hold one of the assistant's own records: that version of it, and what that version came from. The current version can have other sources."""
    kept = _kept(conn, conn.execute(_OWN_AT, (sorted({n for _, n in rows}),)).fetchall()) if rows else {}
    records = _versions(conn, {n for _, n in rows}.union(*(x.seqs for x in kept.values())))
    out = {}
    for doc, n in rows:
        x = kept.get(n) or _Found(gaps=[Gap(ERASED)], before=n)       # without its content nobody can tell what it came from
        own = n in records and _names(doc, records[n])                # otherwise nothing says which version the row holds, and so not what that came from either
        out[doc, n] = _lineage(doc, replace(x, seqs=x.seqs | {n}) if own else _Found(gaps=[Gap(NOT_RECORDED)]), records)
    return out


def _found(conn: Connection, docs: list[Doc]) -> dict[Doc, _Found]:
    by: dict[str, list[Doc]] = {}
    for d in docs:
        by.setdefault(d[1], []).append(d)
    built = {r["name"]: f"{r['version']}|{r['fingerprint']}" for r in conn.execute(_BUILT).fetchall()}
    out: dict[Doc, _Found] = {}

    def pairs(kind: str, sql: str) -> list[dict]:
        return conn.execute(sql, _columns([(d[0], d[2]) for d in by[kind]], 2)).fetchall() if kind in by else []
    for r in pairs(screen.SEGMENT, _SEGMENTS):
        out[r["source_id"], screen.SEGMENT, r["ext_id"]] = _framed(r, {"screen_segments": built.get("screen_segments")})
    for r in pairs(describe.DESCRIPTION, _DESCRIPTIONS):
        out[r["source_id"], describe.DESCRIPTION, r["ext_id"]] = _described(r)
    for r in pairs(voice.TRANSCRIPT, _TRANSCRIPTS):
        x = out.setdefault(d := (r["source_id"], voice.TRANSCRIPT, r["ext_id"]), _named(d, (), process={"model": r["model"], "names": r["names_dict"]}))
        x.seqs.add(r["record_seq"])
        x.files.add((r["record_seq"], r["audio_sha256"]))
    periods = {}
    for d in (d for kind in LEVELS for d in by.get(kind, [])):
        if start := _start(d[2]):                         # otherwise there is no such document
            periods[d[0], LEVELS[d[1]], start] = d
    if periods:
        for r in conn.execute(_SUMMARIES, _columns(list(periods), 3)).fetchall():
            out[periods[r["source_id"], r["level"], r["t_start"]]] = _summarized(r)
    if errands := [d[2] for d in by.get(errand.DOC, []) if d[0] == errand.SOURCE]:
        out |= {d: replace(x, process={n: built.get(n) for n in ("search", "vectors")}) for d, x in _errands(conn, errands).items()}
    if own := [d for d in docs if _is_own(d)]:
        out |= _own(conn, own)
    if plain := [d for d in docs if d not in out and not _is_made(d[1]) and not _is_own(d)]:      # read from one record: the row names it
        for r in conn.execute(_ROWS_OF, _columns(plain, 3) * 3).fetchall():
            out.setdefault(d := (r["source_id"], r["kind"], r["ext_id"]), _named(d, (), process={n: built.get(n) for n in ("search", "vectors")})).seqs.add(r["record_seq"])
    return out


def trace(conn: Connection, docs: Iterable[Doc]) -> dict[Doc, Lineage]:
    """What each document was made from. Every document asked for gets an answer: one that does not exist here has a gap, not an empty list."""
    docs = sorted({tuple(d) for d in docs})
    found = _found(conn, docs) if docs else {}
    records = _versions(conn, set().union(*(x.seqs | x.maybe for x in found.values())))
    return {d: _lineage(d, found.get(d) or _Found(gaps=[Gap(NO_OUTPUT, known=True)]), records) for d in docs}


def _versions(conn: Connection, seqs: set[int]) -> dict[int, dict]:
    return {r["seq"]: r for r in conn.execute(_RECORDS, (sorted(seqs),)).fetchall()} if seqs else {}


def _input(r: dict, spans: tuple[tuple[int, int], ...] | None = None) -> Input:
    return Input(r["seq"], r["source_id"], r["kind"], r["ext_id"], r["content_sha256"], tuple(r["files"]), r["superseded"], spans)


def _lineage(doc: Doc, x: _Found, records: dict[int, dict]) -> Lineage:
    """The answer for one document. What its row says is compared with the ledger here, where the records are known. If one of them cannot have been an input,
    none of it counts, like anything that describe.recorded refuses, and what is left is compared in turn. A file that is named and no longer there is only a gap."""
    while x.left and (left := x.left(records)):
        x = left
    seen = {n: records[n] for n in sorted(x.seqs) if n in records}
    gaps = [*x.gaps, *([Gap(HIDDEN, known=True)] if len(seen) < len(x.seqs) else []), *([Gap(ERASED, known=True)] if any(r["erased"] for r in seen.values()) else []),
            *([Gap(FILE, known=True)] if any(n in seen and sha not in seen[n]["files"] for n, sha in x.files) else []),
            *(Gap(VERSION, (r["kind"],), r["source_id"], r["ext_id"]) if (r := records.get(n)) else Gap(HIDDEN, known=True) for n in sorted(x.maybe - x.seqs))]
    hidden = any(g.why == HIDDEN for g in gaps)
    if Gap(HIDDEN) in gaps:                                                # says as much as the other one, once
        gaps = [g for g in gaps if g != Gap(HIDDEN, known=True)]
    return Lineage(doc, tuple(_input(r, x.spans.get(n)) for n, r in seen.items()),
                   {k: v for k, v in x.process.items() if not hidden or k != "memo_prompt"},          # tells that there was a memo
                   tuple(i for i in x.images if i["seq"] in seen and i["video"] in (None, *seen)), tuple(n for n in x.left_out if n in seen),
                   tuple(dict.fromkeys(gaps)), x.before)


# ───────────── Pieces ─────────────

def _step(table: str, fingerprint: str) -> int | None:
    """How many characters lie between the starts of two pieces that follow each other. For vectors it is in the projector's fingerprint."""
    if table == "search_docs":
        return cjk.SEGMENT_CHARS - cjk.SEGMENT_OVERLAP
    size = next((x.removeprefix("chunks=").split("/") for x in fingerprint.split("|") if x.startswith("chunks=")), [])
    return int(size[0]) - int(size[1]) if len(size) > 1 and size[0].isdecimal() and size[1].isdecimal() else None


def _texts(conn: Connection, rows: list[dict]) -> dict[tuple[str, Doc], tuple[int, str, list[int] | None]]:
    """The documents that are made from several records, written again by the functions the projectors use: the record their rows name, the text,
    and for a segment its frames."""
    out: dict[tuple[str, Doc], tuple[int, str, list[int] | None]] = {}

    def add(table: str, docs: list[tuple[dict, str, str]], frames: dict[str, list[int]]) -> None:
        for head, title, body in docs:
            out[table, (head["source_id"], head["kind"], head["ext_id"])] = (
                head["seq"], f"{title}\n{body}" if title else body, frames.get(head["ext_id"]) if head["kind"] == screen.SEGMENT else None)
    with conn.cursor() as cur:
        for source, start in sorted({(r["source_id"], screen.bucket_of(r["t_event"])) for r in rows if r["kind"] in BUCKET_DOCS}):
            segs = screen.segments(cur, source, start)
            docs = [s.doc() for s in segs] + describe.docs(cur, segs) + summary.docs(cur, source, start)
            for table in INDEXED_BY:
                add(table, docs + voice.docs(cur, source, start, table == "search_docs"), {s.ext_id: s.frames for s in segs})
        if ids := sorted({r["ext_id"] for r in rows if r["kind"] == errand.DOC}):
            for table in INDEXED_BY:
                add(table, errand.docs(cur, ids), {})
    return out


def _unread(conn: Connection, rows: list[dict]) -> set[tuple[str, str, datetime]]:
    places = sorted({(INDEXED_BY[r["tab"]], r["source_id"], screen.bucket_of(r["t_event"])) for r in rows if r["tab"] in INDEXED_BY and _is_made(r["kind"])})
    return {(r["name"], r["source_id"], r["bucket"]) for r in conn.execute(_UNREAD, (*_columns(places, 3), screen.BUCKET)).fetchall()} if places else set()


def pieces(conn: Connection, docs: Iterable[Doc]) -> list[Piece]:
    """The rows of these documents in full text, vectors and events. A vector is computed from the text of its row, so it comes from the same records.
    A row that names one record holds that version of it. For a remembered fact, what that version was made from counts as well.
    A row of a document made from several records has the document's sources only if it is known to hold the document as it is now: the same text, and
    nothing left for its index to read there. Otherwise it was made from an older one, and gets a gap instead of the sources of the new text."""
    docs = sorted({tuple(d) for d in docs})
    rows = conn.execute(_PIECES, _columns(docs, 3) * 3).fetchall() if docs else []
    if not rows:
        return []
    own = _written(conn, {(d, r["record_seq"]) for r in rows if _is_own(d := (r["source_id"], r["kind"], r["ext_id"]))})
    traced, texts, unread = trace(conn, (d for d in docs if not _is_own(d))), _texts(conn, rows), _unread(conn, rows)
    named = _versions(conn, {r["record_seq"] for r in rows})
    fingerprint = next((r["fingerprint"] or "" for r in conn.execute(_BUILT).fetchall() if r["name"] == "vectors"), "")
    out = []
    for r in rows:
        doc = r["source_id"], r["kind"], r["ext_id"]
        step = _step(r["tab"], fingerprint) if r["text"] is not None else None
        span = None if step is None else (r["part"] * step, r["part"] * step + len(r["text"]))
        if _is_own(doc):
            line = own[doc, r["record_seq"]]
        elif _is_made(doc[1]):
            line = traced[doc]
            first, whole, frames = texts.get((r["tab"], doc), (None, "", None))
            whole = whole.strip() if r["tab"] == "chunks" else whole        # split_chunks strips first
            if (first != r["record_seq"] or span is None or whole[slice(*span)] != r["text"] or frames is not None and set(frames) != {i.seq for i in line.inputs}
                    or (INDEXED_BY[r["tab"]], r["source_id"], screen.bucket_of(r["t_event"])) in unread):
                line, span = _lineage(doc, _named(doc, [r["record_seq"]], [Gap(STALE)]), named), None      # just the record this row names
        else:
            line = _lineage(doc, _named(doc, [r["record_seq"]], process=traced[doc].process), named)
        out.append(Piece(r["tab"], r["part"], span, r["text_sha256"], r["made_by"], line))
    return out


# ───────────── Backward ─────────────

def affected(conn: Connection, seqs: Iterable[int]) -> Affected:
    """The outputs made from these record versions. For a record that got a new version, ask about the versions before it (earlier).

    An output that would now also take in a new record is not in the answer: it was not made from it. The projectors find those themselves
    (summary.stands). Versions this caller may not see are left out as if they did not exist. A remembered fact counts in its current version, and
    in every older one that a row of an index still holds."""
    changed = conn.execute(describe.RECORDS, (sorted(set(seqs)),)).fetchall()
    if not changed:
        return Affected()
    ids, by = [r["seq"] for r in changed], {r["seq"]: r for r in changed}
    rows = {((r["source_id"], r["kind"], r["ext_id"]), r["record_seq"]) for r in conn.execute(_ROWS_FROM, [ids] * 3).fetchall()}
    days = {d for d, _ in rows if d[1] == summary.DAY}                # what these rows hold decides, not the record they name: the document as it is now, or an older one
    changed = _shown_at(conn, changed)
    traced = trace(conn, {d for d, _ in rows} | _candidates(conn, changed, ids))
    lines = [*traced.values(), *_written(conn, _held(conn, traced)).values(), *(p.lineage for p in pieces(conn, days))]
    hit = {d for d, n in rows if _names(d, by[n])} | {x.doc for x in lines if x.uses(ids)}
    open_: dict[Doc, tuple[Gap, ...]] = {}
    for x in lines:
        if x.doc not in hit and any(map(x.may_use, changed)):
            open_[x.doc] = tuple(dict.fromkeys([*open_.get(x.doc, ()), *(g for g in x.gaps if any(g.may(r) for r in changed))]))
    return Affected(tuple(sorted(hit)), open_, tuple(r["name"] for r in conn.execute(_BEHIND, (list(INDEXES),)).fetchall()))


def _shown_at(conn: Connection, changed: list[dict]) -> list[dict]:
    """The same records, each at the times it can have been used for. For a video record these are the times of the frames it holds: it is only read for a picture of one of
    them (projections/screen_video.py). Its own time is written by its collector and need not cover them. Where they are not known, it can be any time."""
    videos, held, times = [r["seq"] for r in changed if r["kind"] == VIDEO], {}, {}
    for r in conn.execute(_OWN_AT, (videos,)).fetchall() if videos else []:
        with suppress(AttributeError, KeyError, TypeError):           # no list of frames, which a record that says "deleted" need not have
            held[r["seq"]] = {(r["source_id"], screen.FRAME, str(f["ext_id"])) for f in r["payload"]["frames"] if not f.get("erased")}
    if names := sorted(set().union(*held.values())):
        for r in conn.execute(_VERSIONS, _columns(names, 3)).fetchall():
            times.setdefault((r["source_id"], r["kind"], r["ext_id"]), set()).add(r["t_event"])
    return [{**r, "t_event": a, "t_end": b} for r in changed for a, b in (
        [(r["t_event"], r["t_end"])] if r["kind"] != VIDEO else sorted({(t, t) for d in held.get(r["seq"], ()) for t in times.get(d, ())}) or [(FIRST, LAST)])]


def _held(conn: Connection, traced: dict[Doc, Lineage]) -> set[tuple[Doc, int]]:
    """The versions of the assistant's own records that a row of an index holds, where it is not the current one."""
    own = [d for d in traced if _is_own(d)]
    rows = conn.execute(_ROWS_OF, _columns(own, 3) * 3).fetchall() if own else []
    return {(d, r["record_seq"]) for r in rows if r["record_seq"] != traced[d := (r["source_id"], r["kind"], r["ext_id"])].before}


def earlier(conn: Connection, seqs: Iterable[int]) -> list[int]:
    return [r["seq"] for r in conn.execute(_EARLIER, (sorted(set(seqs)),)).fetchall()]


def _candidates(conn: Connection, changed: list[dict], ids: list[int]) -> set[Doc]:
    numbers = [str(n) for n in ids]
    # Whole buckets: the frames of a video record are many, and lie in one or two
    near = sorted({(r["kind"], r["source_id"], screen.bucket_of(r["t_event"]), screen.bucket_of(r["t_end"]) + screen.BUCKET) for r in changed if r["kind"] in MATERIAL})
    shown, times = _columns([x[1:] for x in near if x[0] != voice.MEMO], 3), _columns([x[2:] for x in near], 2)
    memos = _columns([(r["source_id"], r["ext_id"]) for r in changed if r["kind"] == voice.MEMO], 2)
    out = {(r["source_id"], r["kind"], r["ext_id"]) for r in changed}                     # a row of an index has the name of its record, whatever number it gives
    out |= {(r["source_id"], kind, r["ext_id"]) for kind, sql, args in (
        (screen.SEGMENT, _SEGMENTS_FROM, (ids, *shown)), (describe.DESCRIPTION, _DESCRIPTIONS_FROM, (ids, numbers, *shown, describe.CONTEXT)),
        (voice.TRANSCRIPT, _TRANSCRIPTS_FROM, (ids, *memos))) for r in conn.execute(sql, args).fetchall()}
    kinds = {level: kind for kind, level in LEVELS.items()}
    out |= {(r["source_id"], kinds[r["level"]], summary.ext_id(r["t_start"])) for r in conn.execute(_SUMMARIES_FROM, (numbers, *times, ZONES, ZONES)).fetchall()}
    out |= {(errand.SOURCE, errand.DOC, errand.id_of(r["ext_id"])) for r in changed if r["source_id"] == errand.SOURCE}
    out |= {(errand.SOURCE, errand.DOC, r["id"]) for r in conn.execute(_ERRANDS_AFTER, (errand.SOURCE, min(ids))).fetchall()}
    return out | {(r["source_id"], r["kind"], r["ext_id"]) for r in conn.execute(_REMEMBERED_AFTER, (SECRETARY, list(REMEMBERED), min(ids))).fetchall()}
