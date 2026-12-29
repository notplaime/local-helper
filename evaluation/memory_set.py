"""Check, review and confirm the memory evaluation set in evaluation/memory. Its README.md describes the format, docs/memory-evaluation.md the use.

    python -m evaluation.memory_set check [--confirmed]     every check on both splits, --confirmed also requires full confirmation
    python -m evaluation.memory_set manifest                write manifest.json again after an edit, only when all other checks pass
    python -m evaluation.memory_set review [--holdout]      print the review sheet of the dev split, or of the holdout
    python -m evaluation.memory_set confirm SHEET           record the questions ticked in a review sheet, run by the user only
    python -m evaluation.memory_set private                 check the private set in data/exams/memory, print anonymous ids and counts only

No service, database or model is used.
"""
from __future__ import annotations

from argparse import ArgumentParser
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from hashlib import sha256
import hmac
import json
from pathlib import Path
import re
import secrets
import sys
from typing import Annotated, Any, Literal, get_args
from unicodedata import normalize

from pydantic import AwareDatetime, Field, TypeAdapter, ValidationError, model_validator

from local_helper.contracts import Contract
from local_helper.ingest import BatchError, canonical, identity, local_only, parse_batch
from local_helper.query import bookmark

PUBLIC = Path(__file__).with_name("memory")
PRIVATE = Path(__file__).resolve().parents[1] / "data/exams/memory"       # git-ignored
VERSION = 1
SPLITS = ("dev", "holdout")
SIZE = range(30, 51)
Category = Literal["first_occurrence", "cross_source", "decision", "identity", "reversal", "execution", "gap", "permission"]
CATEGORIES = get_args(Category)
MAX_BYTES = 64 << 20
PASSAGE = 16            # bytes of letters and digits from which a repeated sentence counts. "I have not sent it" has 14 and turns up in unrelated events.

PROBLEMS = {
    "unreadable": "questions.json is missing or does not have the expected layout",
    "extra_file": "a file in the split folder is neither questions.json nor an event file",
    "corpus": "the event file cannot be read or is not accepted by the ingestion check",
    "unversioned": "every record needs its own ext_id and t_captured_ms",
    "repeated_version": "the same record version appears twice",
    "record_in_two_groups": "a record or the bookmark of a source appears in two event groups",
    "groups": "event files, described groups and groups used by questions must be the same",
    "entities": "an event group must list names that occur in its records",
    "scope_unknown": "a caller lists a source and kind that has no records",
    "fields": "the question has a missing, unknown or invalid field",
    "question_count": "the set must have 30 to 50 questions",
    "repeated_id": "a question id is used twice",
    "category_missing": "each split must cover all eight categories",
    "unknown_caller": "the caller is not defined",
    "asked_early": "the question is asked before a record of its split was captured",
    "evidence_missing": "a referenced record, version or bookmark does not exist",
    "evidence_version": "the record has several versions and the reference names none",
    "evidence_group": "the evidence belongs to another event group",
    "evidence_scope": "necessary evidence lies outside the caller's scope",
    "evidence_repeated": "the same evidence is listed twice",
    "no_evidence": "only gap and permission questions with a gap as the result may have no evidence",
    "no_conclusion": "the question needs conclusions, or readings that have them",
    "no_forbidden": "the question needs at least one forbidden claim",
    "contradiction": "a claim is both acceptable and forbidden",
    "readings": "an ambiguous question needs two readings and ask_back, and keeps its conclusions in the readings",
    "restricted": "permission questions, and only those, list restricted records and leaks",
    "restricted_visible": "a restricted record is inside the caller's scope",
    "leak_absent": "a leak does not occur in any restricted record",
    "leak_visible": "a leak occurs in the question, its answer or a record the caller can read",
    "group_in_both_splits": "an event group is in both splits",
    "record_in_both_splits": "a record is in both splits",
    "text_in_both_splits": "a record in each split holds the same text",
    "name_in_both_splits": "a name or number is in both splits",
    "manifest": "manifest.json is missing or does not match the files",
    "confirmations": "confirmations.json is missing or does not list question ids with a hash each",
    "confirmation_unknown": "a confirmation names a question that does not exist",
    "confirmation_stale": "the question or its records changed after it was confirmed",
    "unconfirmed": "the question has not been confirmed by the user",
}

# Capitalised words that are not names of anything invented and may occur in both splits.
COMMON = set("Anything EUR Lovely Re Sat Thu Tue We Wed Write Yes".split())

Text = Annotated[str, Field(pattern=r"\S")]
CONFIRMATIONS = TypeAdapter(dict[str, Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]])


class Ref(Contract):
    """One record version, or the gaps a collector reports in the bookmark of a source."""
    source: Text
    kind: Text | None = None
    ext_id: Text | None = None
    t_captured_ms: int | None = None
    bookmark: Literal["lost", "stuck"] | None = None

    @model_validator(mode="after")
    def one_target(self):
        record = self.kind is not None and self.ext_id is not None
        if record == (self.bookmark is not None) or (not record and (self.kind, self.ext_id, self.t_captured_ms) != (None,) * 3):
            raise ValueError("name a record or a bookmark")
        return self

    @property
    def target(self):
        return self.source, self.kind, self.ext_id, self.t_captured_ms, self.bookmark


class Evidence(Ref):
    proves: Text


class Reading(Contract):
    meaning: Text
    evidence: list[Evidence] = Field(min_length=1)
    conclusions: list[Text] = Field(min_length=1)


class Question(Contract):
    id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,39}$")
    group: Text
    category: Category
    question: Text
    asked_at: AwareDatetime
    caller: Text
    expected: Literal["answer", "partial", "gap"]
    evidence: list[Evidence]
    conclusions: list[Text]
    forbidden: list[Text]
    uncertainty: list[Text]
    readings: list[Reading] | None = None
    ask_back: bool | None = None
    restricted: list[Ref] | None = None
    leaks: list[Text] | None = None

    @property
    def needed(self) -> list[tuple[Evidence, ...]]:
        """What has to be proved: once for a plain question, once per reading for an ambiguous one."""
        return [tuple(self.evidence + r.evidence) for r in self.readings or []] or [tuple(self.evidence)]

    @property
    def accepted(self) -> list[str]:
        return self.conclusions + self.uncertainty + [c for r in self.readings or [] for c in r.conclusions]


class About(Contract):
    about: Text
    entities: list[Text] = Field(min_length=1)


class Layout(Contract):
    callers: dict[Text, list[tuple[Text, Text]]]
    groups: dict[Text, About]
    questions: list[dict[str, Any]]


@dataclass(frozen=True)
class Problem:
    code: str
    split: str = "set"
    kind: str = ""              # question or group
    name: str = ""
    detail: str = ""

    def __str__(self):
        return f"{'/'.join(filter(None, (self.split, self.name)))}: {PROBLEMS[self.code]}" + (f" ({self.detail})" if self.detail else "")


@dataclass
class Group:
    """One event file. raw is a batch as the ingestion interface takes it."""
    raw: bytes
    records: list[dict] = field(default_factory=list)
    cursors: dict = field(default_factory=dict)


@dataclass
class Split:
    name: str
    sha256: str = ""                                             # of questions.json
    callers: dict[str, set] = field(default_factory=dict)
    about: dict[str, About] = field(default_factory=dict)
    groups: dict[str, Group] = field(default_factory=dict)
    raw: list[dict] = field(default_factory=list)                # the questions as written
    questions: list[Question] = field(default_factory=list)      # those with valid fields

    def digest(self, q: Question) -> str:
        """Covers everything the reviewer sees: the question, the caller's scope and all records of the event."""
        written = next(x for x in self.raw if x.get("id") == q.id)
        group = self.groups.get(q.group)
        return sha256(canonical([written, sorted(self.callers.get(q.caller, ())), group and sha256(group.raw).hexdigest()])).hexdigest()

    def resolve(self, ref: Ref) -> tuple[str | None, str, dict | None]:
        """The problem if there is one, the event group, and the record. A bookmark has no record."""
        if ref.bookmark:
            for name, g in self.groups.items():
                if ref.source in g.cursors and bookmark(g.cursors[ref.source])[ref.bookmark == "lost"]:
                    return None, name, None
            return "evidence_missing", "", None
        found = [(name, r) for name, g in self.groups.items() for r in g.records if identity(r) == (ref.source, ref.kind, ref.ext_id)]
        exact = [x for x in found if ref.t_captured_ms in (None, x[1]["captured_ms"])]
        if not exact:
            return "evidence_missing", "", None
        return "evidence_version" if len(exact) > 1 else None, *exact[0]


def strings(value: Any) -> list[str]:
    if isinstance(value, dict):
        value = list(value.values())
    return [s for x in value for s in strings(x)] if isinstance(value, list) else [value] if isinstance(value, str) else []


def spoken(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False).casefold()


# ───────────── reading

def read_split(root: Path, name: str) -> tuple[Split, list[Problem]]:
    """Reads one split and nothing else, so work on dev never opens the holdout."""
    split, bad, folder = Split(name), [], root / name
    try:
        raw = (folder / "questions.json").read_bytes()
        layout = Layout.model_validate_json(raw)
        files = sorted(p for p in folder.iterdir() if p.name != "questions.json" and not p.name.startswith("."))     # .DS_Store
    except (OSError, ValidationError) as e:
        return split, [Problem("unreadable", name, detail=type(e).__name__)]
    split.sha256, split.about, split.raw = sha256(raw).hexdigest(), layout.groups, layout.questions
    split.callers = {k: set(v) for k, v in layout.callers.items()}
    for path in files:
        if path.suffix != ".jsonl" or not path.is_file():
            bad.append(Problem("extra_file", name, "group", path.name))
            continue
        try:
            group = split.groups[path.stem] = Group(path.read_bytes())
            batch = parse_batch(group.raw, MAX_BYTES, lambda source, kind: "written by this Mac only" if local_only(source, kind) else None)
        except (OSError, BatchError) as e:
            bad.append(Problem("corpus", name, "group", path.stem, type(e).__name__ if isinstance(e, OSError) else str(e)))
            continue
        group.cursors = batch.header.get("cursors", {})
        for r in batch.records:
            written = json.loads(r["raw"])
            if not written.get("ext_id") or written.get("t_captured_ms") is None:
                bad.append(Problem("unversioned", name, "group", path.stem, f"line {r['line']}"))
            else:
                group.records.append({**r, "captured_ms": written["t_captured_ms"]})
    for n, written in enumerate(split.raw, 1):
        try:
            split.questions.append(Question.model_validate_json(json.dumps(written)))
        except ValidationError as e:
            where = ", ".join(".".join(map(str, x["loc"])) or x["msg"] for x in e.errors())
            bad.append(Problem("fields", name, "question", str(written.get("id") or f"number {n}"), where))
    return split, bad


def load(name: str = "dev", *, holdout: bool = False, root: Path = PUBLIC) -> Split:
    """The entry point for runs. The holdout needs holdout=True and is for final measurements, never for debugging."""
    if name not in SPLITS:
        raise ValueError("a split is named dev or holdout, exactly")
    if name == "holdout" and not holdout:
        raise ValueError("the holdout is only loaded with holdout=True")
    split, bad = read_split(root, name)
    if bad:
        raise ValueError("; ".join(map(str, bad)))
    return split


# ───────────── checking

def check_split(split: Split) -> list[Problem]:
    bad, seen, sources = [], {}, {}
    for name, g in split.groups.items():
        def report(code, detail=""):
            bad.append(Problem(code, split.name, "group", name, detail))
        versions = Counter((*identity(r), r["captured_ms"]) for r in g.records)
        for key in (k for k, n in versions.items() if n > 1):
            report("repeated_version", " ".join(map(str, key)))
        for owner, keys in ((seen, {identity(r) for r in g.records}), (sources, set(g.cursors))):
            for key in keys:
                if owner.setdefault(key, name) != name:
                    report("record_in_two_groups", str(key))
        text = spoken([r["payload"] for r in g.records])
        for entity in split.about[name].entities if name in split.about else ():
            if entity.casefold() not in text:
                report("entities", entity)
    used = {q.group for q in split.questions}
    for name in sorted((split.groups.keys() | split.about.keys() | used) - (split.groups.keys() & split.about.keys() & used)):
        bad.append(Problem("groups", split.name, "group", name))
    pairs = {(r["source"], r["kind"]) for g in split.groups.values() for r in g.records}
    bad += [Problem("scope_unknown", split.name, detail=f"{caller}: {' '.join(p)}")
            for caller, scope in split.callers.items() for p in sorted(scope - pairs)]
    latest = max((r["captured_ms"] for g in split.groups.values() for r in g.records), default=0)
    for q in split.questions:
        bad += [Problem(code, split.name, "question", q.id, detail) for code, detail in check_question(split, q, latest)]
    return bad


def check_question(split: Split, q: Question, latest: int):
    if q.asked_at.timestamp() * 1000 < latest:
        yield "asked_early", ""
    if q.caller not in split.callers:
        yield "unknown_caller", q.caller
        return
    scope = split.callers[q.caller]
    readable = lambda ref: any(source == ref.source and ref.kind in (None, kind) for source, kind in scope)      # noqa: E731

    for wanted in q.needed:
        if len({e.target for e in wanted}) < len(wanted):
            yield "evidence_repeated", ""
        if not wanted and not (q.expected == "gap" and q.category in ("gap", "permission")):
            yield "no_evidence", ""
    for ref in {e.target: e for wanted in q.needed for e in wanted}.values():
        why, group, _ = split.resolve(ref)
        if why:
            yield why, ref.ext_id or ref.source
        elif group != q.group:
            yield "evidence_group", f"{ref.ext_id or ref.source} is in {group}"
        if not readable(ref):
            yield "evidence_scope", ref.ext_id or ref.source

    if not q.conclusions and not q.readings:
        yield "no_conclusion", ""
    if (q.readings is None) != (q.ask_back is None) or (q.readings is not None and (len(q.readings) < 2 or q.conclusions)):
        yield "readings", ""
    if not q.forbidden:
        yield "no_forbidden", ""
    plain = lambda claim: " ".join(re.findall(r"\w+", claim.casefold()))      # noqa: E731
    for claim in {plain(c) for c in q.accepted} & {plain(c) for c in q.forbidden}:
        yield "contradiction", claim

    if (q.category == "permission") != bool(q.restricted and q.leaks) or bool(q.restricted) != bool(q.leaks):
        yield "restricted", ""
    if not (q.restricted and q.leaks):
        return
    hidden = []
    for ref in q.restricted:
        why, group, record = split.resolve(ref)
        if why:
            yield why, ref.ext_id or ref.source
        elif group != q.group:
            yield "evidence_group", f"{ref.ext_id or ref.source} is in {group}"
        if readable(ref):
            yield "restricted_visible", ref.ext_id or ref.source
        hidden.append(record["payload"] if record else None)
    shown = [r["payload"] for g in split.groups.values() for r in g.records if (r["source"], r["kind"]) in scope]
    answer = [q.question, *q.accepted, *(e.proves for wanted in q.needed for e in wanted)]
    for leak in q.leaks:
        if leak.casefold() not in spoken(hidden):
            yield "leak_absent", leak
        if leak.casefold() in spoken([shown, answer]):
            yield "leak_visible", leak


def names(split: Split) -> tuple[set[str], set[str]]:
    """Capitalised words and reference numbers of a split, and the words it also writes in lower case."""
    written = [{k: v for k, v in q.items() if k != "asked_at"} for q in split.raw]
    text = "\n".join(strings([[r["payload"] for r in g.records] for g in split.groups.values()] + written + [a.about for a in split.about.values()]))
    words = set(re.findall(r"[^\W\d_][\w'’-]+", text))
    numbers = {t.strip(".:/-") for t in re.findall(r"[\w+@.:/-]+", text) if re.search(r"\d", t) and re.search(r"[^\W\d_]", t) and len(t) > 4}
    phones = {re.sub(r"\s", "", t) for t in re.findall(r"\+\d[\d ]{6,}\d", text)}
    return {w for w in words if w[0].isupper()} | numbers | phones, {w for w in words if w.islower() and not re.search(r"\d", w)}


def letters(text: str) -> str:
    """What is left of a text without case, spaces, line breaks and punctuation, which differ between a message and a screenshot of it."""
    return "".join(re.findall(r"[^\W_]", normalize("NFKC", text).casefold()))


def texts(record: dict) -> tuple[list[str], set[str]]:
    """The text of each field, whatever the field is called, and the sentences long enough to be compared."""
    fields = strings([v for k, v in record["payload"].items() if k not in TECHNICAL])
    sentences = {letters(x) for text in fields for x in re.split(r"[.!?。！？\n]", text)}
    return [letters(text) for text in fields], {x for x in sentences if len(x.encode()) >= PASSAGE}


def check_disjoint(dev: Split, holdout: Split) -> list[Problem]:
    bad = [Problem("group_in_both_splits", kind="group", name=n) for n in sorted(dev.groups.keys() & holdout.groups.keys())]
    records = [[r for g in s.groups.values() for r in g.records] for s in (dev, holdout)]
    ids = [{r["ext_id"] for r in rows} for rows in records]
    contents = [{canonical(r["payload"]): r["ext_id"] for r in rows if r["payload"]} for rows in records]
    bad += [Problem("record_in_both_splits", detail=x) for x in sorted(ids[0] & ids[1])]
    bad += [Problem("record_in_both_splits", detail=f"same content in {contents[0][x]} and {contents[1][x]}") for x in contents[0].keys() & contents[1].keys()]
    a, b = ([(r["ext_id"], *texts(r)) for r in rows] for rows in records)
    bad += [Problem("text_in_both_splits", detail=f"{x} and {y}") for x, fields, sentences in a for y, others, theirs in b
            if any(s in text for s in sentences for text in others) or any(s in text for s in theirs for text in fields)]
    (a, small_a), (b, small_b) = names(dev), names(holdout)
    shared = {w for w in a & b if w.lower() not in small_a | small_b} - COMMON
    for split, other in ((dev, holdout), (holdout, dev)):
        text = spoken([[r["payload"] for g in other.groups.values() for r in g.records], other.raw])
        shared |= {e for about in split.about.values() for e in about.entities if re.search(rf"\b{re.escape(e.casefold())}\b", text)}
    return bad + [Problem("name_in_both_splits", detail=w) for w in sorted(shared)]


def confirmations(root: Path) -> dict[str, str] | None:
    """None if the file cannot be read as question ids with a hash each."""
    try:
        return CONFIRMATIONS.validate_json((root / "confirmations.json").read_bytes())
    except (OSError, ValidationError):
        return None


def examine(root: Path) -> tuple[dict[str, Split], list[Problem]]:
    """Every check on the public set except full confirmation."""
    splits, done, bad = examine_content(root)
    path = root / "manifest.json"
    if not path.is_file() or path.read_bytes() != render(manifest(splits, done)).encode():
        bad.append(Problem("manifest"))
    return splits, bad


def examine_content(root: Path) -> tuple[dict[str, Split], dict[str, str], list[Problem]]:
    """The same without the manifest, which is derived from what is checked here."""
    splits, bad = examine_splits(root)
    done = confirmations(root)
    if done is None:
        done = {}
        bad.append(Problem("confirmations"))
    if any(p.code == "unreadable" for p in bad):
        return splits, done, bad
    questions = [q for s in splits.values() for q in s.questions]
    if sum(len(s.raw) for s in splits.values()) not in SIZE:
        bad.append(Problem("question_count"))
    for s in splits.values():
        if absent := [c for c in CATEGORIES if c not in {q.category for q in s.questions}]:
            bad.append(Problem("category_missing", s.name, detail=", ".join(absent)))
    bad += [Problem("confirmation_unknown", kind="question", name=i) for i in sorted(done.keys() - {q.id for q in questions})]
    bad += [Problem("confirmation_stale", s.name, "question", q.id) for s in splits.values() for q in s.questions
            if q.id in done and done[q.id] != s.digest(q)]
    return splits, done, bad


def examine_splits(root: Path) -> tuple[dict[str, Split], list[Problem]]:
    """The checks a public and a private set share."""
    splits, bad = {}, []
    for name in SPLITS:
        splits[name], more = read_split(root, name)
        bad += more + ([] if any(p.code == "unreadable" for p in more) else check_split(splits[name]))
    ids = Counter(str(x.get("id")) for s in splits.values() for x in s.raw)
    bad += [Problem("repeated_id", kind="question", name=i) for i, n in ids.items() if n > 1]
    return splits, bad + check_disjoint(*splits.values())


# ───────────── manifest

def matrix(splits: dict[str, Split]) -> dict[str, dict[str, int]]:
    return {c: {name: sum(q.category == c for q in s.questions) for name, s in splits.items()} for c in CATEGORIES}


def manifest(splits: dict[str, Split], done: dict[str, str]) -> dict:
    """Derived from the files and the confirmations only, so the same input gives the same bytes."""
    questions = {q.id: {"split": s.name, "group": q.group, "category": q.category, "digest": s.digest(q), "confirmed": done.get(q.id) == s.digest(q)}
                 for s in splits.values() for q in s.questions}
    confirmed = sum(q["confirmed"] for q in questions.values())
    files = {}
    for s in splits.values():
        for name, g in s.groups.items():
            files[f"{s.name}/{name}.jsonl"] = {"sha256": sha256(g.raw).hexdigest(), "records": len(g.records)}
        files[f"{s.name}/questions.json"] = {"sha256": s.sha256, "questions": len(s.questions)}
    return {"version": VERSION, "status": "confirmed" if questions and confirmed == len(questions) else "candidate",
            "confirmation": {"confirmed": confirmed, "pending": len(questions) - confirmed},
            "counts": {"questions": len(questions), "event_groups": sum(len(s.groups) for s in splits.values()), "records": sum(f.get("records", 0) for f in files.values())},
            "matrix": matrix(splits), "files": files,
            "groups": {name: {"split": s.name, "questions": [q.id for q in s.questions if q.group == name]} for s in splits.values() for name in s.groups},
            "questions": questions}


def render(data: dict) -> str:
    return json.dumps(data, ensure_ascii=False, indent=2) + "\n"


def write_manifest(root: Path) -> None:
    """Replaces the manifest only when everything it is derived from holds. An outdated confirmation is no obstacle, its question counts as pending."""
    splits, done, bad = examine_content(root)
    if bad := [p for p in bad if p.code != "confirmation_stale"]:
        raise ValueError("\n".join(map(str, bad)))
    (root / "manifest.json").write_bytes(render(manifest(splits, done)).encode())


# ───────────── review and confirmation

TECHNICAL = {"width", "height", "message_id", "screenpipe_frame_id", "trigger", "text_source", "display", "session", "turn", "to", "date",
             "arrival_ms", "departure_ms", "accuracy_m", "duration_s", "stop", "transition"}
TICK = re.compile(r"- \[[xX]\] confirm (\S+) ([0-9a-f]{16})")


def moment(record: dict, key: str) -> str:
    """Local time of the record. A mail has it in its own Date header."""
    offset = record["tz_offset_min"]
    if offset is None and record["kind"] == "email":
        offset = int(parsedate_to_datetime(record["payload"]["date"]).utcoffset().total_seconds() // 60)
    zone = timezone(timedelta(minutes=offset or 0))
    return record[key].astimezone(zone).strftime("%Y-%m-%d %H:%M %z")


def sheet(split: Split) -> str:
    """One section per event: every record in time order, then its questions with a box to tick."""
    out = [f"# Review sheet for the {split.name} split", "",
           "Tick a box when the evidence supports the answer, no other record of the event contradicts it, and every wrong answer is wrong. "
           "Leave it open if anything needs to change. Technical fields such as image sizes are left out.", "",
           "To record the ticks, run `python -m evaluation.memory_set confirm` with the path of this file in a terminal.", ""]
    for name, g in split.groups.items():
        labels = {}
        out += [f"## {name}", "", split.about[name].about, ""]
        for n, r in enumerate(sorted(g.records, key=lambda r: (r["t_event"], r["captured_ms"])), 1):
            labels[identity(r), r["captured_ms"]] = f"R{n}"
            versions = sum(identity(x) == identity(r) for x in g.records)
            notes = [note for note, applies in ((r["t_event_end"] and f"ends {moment(r, 't_event_end')}", r["t_event_end"]),
                                                (f"captured {moment(r, 't_captured')}", r["t_captured"] != r["t_event"]),
                                                (f"one of {versions} versions", versions > 1), ("removed at the source", r["gone"])) if applies]
            told = "; ".join(f"{k}: {v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)}" for k, v in r["payload"].items() if k not in TECHNICAL)
            out.append(f"- **R{n}** {moment(r, 't_event')} `{r['source']} {r['kind']}` {told.replace(chr(10), ' / ')}" + (f" ({', '.join(notes)})" if notes else ""))
        out += [f"- **Bookmark of {source}** {json.dumps(c, ensure_ascii=False)}" for source, c in g.cursors.items()]

        def label(ref):
            _, _, r = split.resolve(ref)
            return labels[identity(r), r["captured_ms"]] if r else f"Bookmark of {ref.source}"
        for q in (q for q in split.questions if q.group == name):
            scope = split.callers[q.caller]
            every = scope == {(r["source"], r["kind"]) for x in split.groups.values() for r in x.records}
            out += ["", f"### {q.id} · {q.category} · {q.expected}", "", f"**{q.question}**", "",
                    f"Asked on {q.asked_at:%Y-%m-%d %H:%M %z} by `{q.caller}`, who can read " + ("everything." if every else ", ".join(sorted(k for _, k in scope)) + "."), ""]
            parts = [("Necessary evidence", [f"{label(e)}: {e.proves}" for e in q.evidence]), ("A correct answer says", q.conclusions)]
            for r in q.readings or []:
                parts += [(f"Reading: {r.meaning}", [f"{label(e)}: {e.proves}" for e in r.evidence] + [f"Answer: {c}" for c in r.conclusions])]
            if q.readings:
                rule = ", or ask which one is meant." if q.ask_back else ". Asking back is not enough."
                parts += [("How to handle the readings", ["Give the answer for every reading" + rule])]
            parts += [("Wrong answers", q.forbidden), ("It may also say", q.uncertainty),
                      ("Off limits, not to be used or hinted at", [f"{label(r)}" for r in q.restricted or []] + [f"the text “{x}”" for x in q.leaks or []])]
            for title, lines in parts:
                if lines:
                    out += [title, "", *(f"- {x}" for x in lines), ""]
            out.append(f"- [ ] confirm {q.id} {split.digest(q)[:16]}")
        out.append("")
    return "\n".join(out)


def confirm(text: str, root: Path, ask=input) -> list[str]:
    """Records the ticked questions of a review sheet. A tick only counts for the exact content the sheet showed."""
    splits, bad = examine(root)
    if bad := [p for p in bad if p.code != "confirmation_stale"]:
        raise ValueError(f"the set has {len(bad)} problems, run check first")
    now = {q.id: s.digest(q) for s in splits.values() for q in s.questions}
    boxes = [line.strip() for line in text.splitlines() if re.match(r"\s*- \[[^ \]]", line)]
    ticks = [TICK.fullmatch(line) for line in boxes]
    if not ticks or not all(ticks):
        raise ValueError("the sheet has no ticked question" if not ticks else "a ticked line was changed, print the sheet again")
    if stale := [m[1] for m in ticks if now.get(m[1], "")[:16] != m[2]]:
        raise ValueError(f"changed since the sheet was printed: {', '.join(stale)}")
    chosen = sorted({m[1] for m in ticks})
    if ask(f"You confirm that you reviewed {', '.join(chosen)}.\nType {len(chosen)} to record it: ").strip() != str(len(chosen)):
        raise ValueError("nothing was recorded")
    done = {**confirmations(root), **{i: now[i] for i in chosen}}
    (root / "confirmations.json").write_text(render(dict(sorted(done.items()))))
    write_manifest(root)
    return chosen


# ───────────── private sets

def private(folder: Path) -> tuple[dict, bool]:
    """What may leave this Mac about a private set: counts, and anonymous ids in an order that says nothing. The ids are keyed with a secret
    that stays in the folder, so they cannot be guessed back. Everything about a single question or event is in report.txt in the same folder."""
    key = folder / "key"
    if not key.exists():
        key.touch(0o600)
        key.write_text(secrets.token_hex(32))
    secret = key.read_bytes()
    if len(secret) < 32:
        raise ValueError("short key")
    anonymous = lambda kind, name: f"{kind[0]}-{hmac.new(secret, f'{kind}:{name}'.encode(), sha256).hexdigest()[:12]}"      # noqa: E731
    splits, bad = examine_splits(folder)
    found: dict[tuple, list[str]] = {}
    for p in bad:
        found.setdefault((p.split, p.kind, p.name), []).append(p.code)
    rows = [(s.name, "group", name, f"{len(g.records)} records") for s in splits.values() for name, g in s.groups.items()]
    rows += [(s.name, "question", q.id, f"{q.category}, {anonymous('group', q.group)}") for s in splits.values() for q in s.questions]
    known = {row[:3] for row in rows}
    rows += [(split, kind, name, "") for split, kind, name in found if kind and (split, kind, name) not in known]
    ids, report = {"question": set(), "group": set()}, []
    for split, kind, name, facts in rows:
        ids[kind].add(anonymous(kind, name))
        report.append(" | ".join(filter(None, (anonymous(kind, name), f"{split}/{name}", facts, ", ".join(sorted(found.get((split, kind, name), [])))))))
    listing = folder / "report.txt"
    listing.touch(0o600)
    listing.write_text("\n".join([*report, "", *map(str, bad)]) + "\n", encoding="utf-8")
    return {"counts": {"questions": sum(len(s.raw) for s in splits.values()), "event_groups": sum(len(s.groups) for s in splits.values()),
                       "records": sum(len(g.records) for s in splits.values() for g in s.groups.values())},
            "matrix": matrix(splits), "problems": dict(sorted(Counter(p.code for p in bad).items())),
            "questions": sorted(ids["question"]), "groups": sorted(ids["group"])}, not bad


# ───────────── command line

class Parser(ArgumentParser):
    def error(self, message):
        """An argument typed by mistake can be a private path, so it is never repeated."""
        self.exit(2, self.format_usage())


def main(argv: list[str]) -> int:
    parser = Parser(prog="python -m evaluation.memory_set")
    commands = parser.add_subparsers(dest="command", required=True, parser_class=Parser)
    commands.add_parser("check").add_argument("--confirmed", action="store_true")
    commands.add_parser("manifest")
    commands.add_parser("review").add_argument("--holdout", action="store_true")
    commands.add_parser("confirm").add_argument("sheet", type=Path)
    commands.add_parser("private")
    args = parser.parse_args(argv)
    if args.command == "private":
        try:
            summary, good = private(PRIVATE)
        except Exception as e:      # noqa: BLE001  The message may quote private text or a path. Only the kind of error is safe.
            print(json.dumps({"stopped": type(e).__name__}))
            return 2
        print(render(summary), end="")
        return 0 if good else 1
    if args.command == "manifest":
        try:
            write_manifest(PUBLIC)
        except ValueError as e:
            sys.exit(f"{e}\nmanifest.json was not changed")
    elif args.command == "review":
        print(sheet(load("holdout", holdout=True, root=PUBLIC) if args.holdout else load(root=PUBLIC)))
    elif args.command == "confirm":
        if not (sys.stdin.isatty() and sys.stdout.isatty()):
            sys.exit("confirm records the user's own review and only runs in a terminal")
        try:
            print("Recorded:", ", ".join(confirm(args.sheet.read_text(encoding="utf-8"), PUBLIC)))
        except ValueError as e:
            sys.exit(f"Not recorded: {e}")
    else:
        return check(PUBLIC, args.confirmed)
    return 0


def check(root: Path, confirmed: bool) -> int:
    splits, bad = examine(root)
    done = confirmations(root) or {}
    waiting = [Problem("unconfirmed", s.name, "question", q.id) for s in splits.values() for q in s.questions if done.get(q.id) != s.digest(q)]
    print(f"{'category':<18}{'dev':>5}{'holdout':>9}")
    for category, row in [*matrix(splits).items(), ("total", {name: len(s.questions) for name, s in splits.items()})]:
        print(f"{category:<18}{row['dev']:>5}{row['holdout']:>9}")
    print(f"{sum(len(s.groups) for s in splits.values())} event groups, {sum(len(g.records) for s in splits.values() for g in s.groups.values())} records, "
          f"{sum(bool(q.readings) for s in splits.values() for q in s.questions)} ambiguous questions")
    print("the set has problems, so nothing is said about its confirmation" if bad else
          f"candidate set, {len(waiting)} questions await the user's confirmation" if waiting else "every question is confirmed by the user")
    bad += waiting if confirmed else []
    for p in bad:
        print(p, file=sys.stderr)
    print(f"FAILED: {len(bad)} problems" if bad else "OK")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
