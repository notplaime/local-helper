"""Codex-style session files: an inventory of what they show. It reads invented samples only and delivers nothing (#42).
collectors/session_replay.py delivers what it finds, also from invented samples only (#43).

  inventory(folder, ["aurora.jsonl"], ["/synthetic/aurora"])

Declaration (docs/collector-contract.md, section 2)
  Reads         `SYNTHETIC.tsv` in the folder, then those of the named files that it lists with selected projects only. The folder is
                never listed, and no path found inside a session is opened
  Permission    read access to that folder. Reading real sessions needs the user's `collect` and `retain` decisions for the source
                (docs/authorization.md). This module asks for none, so it must not be pointed at real ones
  Backfill      every line still in the file
  Identity      `id` in the first line names the session. The lines have no id of their own. A line number is a position, not an
                identity, so no `ext_id` is offered here (#27). session_replay.py makes one from the time
  Modification  not followed: every call reads the whole file. session_replay.py stops if a line that it has read is another one
  Deletion      not followed
  Time          `timestamp` of each line. `Z` gives the instant but not the local offset, which is then missing
  Cost          every file it opens in full, in memory
  Upstream      no fixed version. The line types below come from general knowledge of the format and were never compared with a real
                file. That has to be done before a real one is read

Which files are opened
  Each line of `SYNTHETIC.tsv` is a SHA-256, a file name, and every project that has lines in the file, separated by tabs. A file is
  opened only if all its projects are selected. One of several is not enough, because opening it reads the others too.
  The form of every line is checked before any session is opened, also of lines for files that nobody asked for. One in another form, and
  the whole list is refused (bad_allowlist). The form: 64 hex digits in lower case, a name without `/` or NUL that no other line has, and at
  least one project, each an absolute folder without `..` and not `/`. Empty lines are skipped. Nothing else is checked for a file that is
  not opened: it may be missing or have other bytes.
  Whoever made the samples wrote this list, and it holds for exactly these bytes. That is enough for invented files. It is no permission,
  and real sessions have no such list: their project is known only from their content, and it can change on any line. They need a
  check of their own. If the list is wrong, the file has been read by the time its content shows it. Then the file is refused at its first
  line, or the lines outside the selection leave references only.

What is taken from a line, by `type` and `payload.type`. Everything else in a known line is only counted, in `unmapped` (see Event):

  session_meta                                         session    id, cwd
  turn_context                                         turn       cwd
  response_item  message                               message    role, and the text if the role is user or assistant
  event_msg      user_message                          submitted  text: the program noted that it was sent as the user's input
  event_msg      agent_message                         shown      text: the program noted that it showed it as the assistant's
  response_item  reasoning                             reasoning  nothing
  response_item  function_call, custom_tool_call       tool_call  name, call_id. Arguments can name files of other projects
  response_item  function_call_output,                 tool_output  call_id. Output can hold anything the tool could read
                 custom_tool_call_output

Every other line leaves a `Reference`: where it is and why it was not mapped, never a word from it. The order is the order in the
file; times are given as they are, also when they run backwards.

Which values count
  Types, roles, ids, folders, tool names and times count exactly as the file has them. One with a NUL or half a surrogate pair cannot be
  stored, and cleaned it could equal another one: another session, a selected project, the role `user`. So it is missing, or its line is not
  mapped. Only the text of a message is cleaned (client.storable), because nothing is decided by it. The original is where `at` says.
  JSON does not say which value counts if an object has the same field twice. So such a line is not mapped at all, wherever in it the object
  is, and also if the values are equal. It leaves a reference (repeated_field), or as the first line refuses the file (unknown_format).
  The same name in two different objects is no repetition, and JSON inside a text is not looked at.

Which project a line belongs to
  Only `cwd` decides, as the last session_meta or turn_context gave it. `project` is the selected folder that contains it, `cwd` is what
  the file says, often a folder further inside. No other field takes part, whatever paths it holds. This goes by position: a message
  written before the turn_context of its own turn counts under the one before.
  A line with a readable `type` changes the project only if that is session_meta or turn_context, whatever else it says. One that repeats
  `type` may be each type it gives. After a possible turn_context the next lines stay out until a readable one names a selected project,
  after a possible session_meta to the end of the file. A session_meta that repeats a field, but shows its type, its payload and this
  session's id once each, only acts like such a turn_context.
  A line without a readable `type` may have been any line. What it mentions is no evidence, neither for a change nor against one. So the next
  lines stay out (unknown_scope) until a clear session_meta shows this session's id, and then until that line or a later turn_context names a
  selected project. A turn_context alone is not enough, because it names no session.
  A line that is not JSON has no readable `type`, whatever it begins as: the program can stop within a line and later go on without a line
  break, and then the start of another session can hide behind the damage. If the session shows its id only in the first line, one such
  line costs the rest of the file: only references are left.
  Not noticed: lines that are gone as a whole, and damage that still leaves valid JSON.

One message, several lines
  A message can leave a `message` line and a `submitted` or `shown` line. No id connects them. Equal text does not either, since "go" can be
  sent twice. So each line stays an observation of its own, and whoever counts messages must not add the two kinds up.

Whose words
  No line says who wrote a text, so `author` is missing from every text. The role is the side it was sent from: the program itself
  sends instructions under the role `user`. A `submitted` text was sent, but it may be a paste that the program has written out, and
  nothing shows that. `marks` say what a part of a user text looks like, and nothing about who wrote it or the rest.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import stat
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path, PurePosixPath

from local_helper.client import storable
from local_helper.secretary import inputs

ALLOWLIST = "SYNTHETIC.tsv"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
PASTE = re.compile(r"\[Pasted Content \d+ chars\](?: #\d+)?")
SHA = re.compile(r"[0-9a-f]{64}")       # as hexdigest() writes it
ROLES = ("user", "assistant", "developer", "system")
SPOKEN = ("user", "assistant")      # the other two carry the program's instructions
TEXTS = ("input_text", "output_text")       # the content parts that hold a text
SCOPES = ("session_meta", "turn_context")       # these lines say which project the next ones belong to
KINDS = {       # (type, payload.type) → what it is, and the fields taken from it
    ("session_meta", None): ("session", ("id", "cwd")),
    ("turn_context", None): ("turn", ("cwd",)),
    ("response_item", "message"): ("message", ("role", "content")),
    ("event_msg", "user_message"): ("submitted", ("message",)),
    ("event_msg", "agent_message"): ("shown", ("message",)),
    ("response_item", "reasoning"): ("reasoning", ()),
    ("response_item", "function_call"): ("tool_call", ("name", "call_id")),
    ("response_item", "custom_tool_call"): ("tool_call", ("name", "call_id")),
    ("response_item", "function_call_output"): ("tool_output", ("call_id",)),
    ("response_item", "custom_tool_call_output"): ("tool_output", ("call_id",)),
}


class Refused(Exception):
    """The selection is not allowed. Raised before any session is parsed, and nothing is returned for the others either.

    reason: no_selection, bad_project, not_a_name, unreadable_folder, no_allowlist, bad_allowlist, not_listed, unreadable, not_a_plain_file,
    other_bytes."""

    def __init__(self, reason: str, name: str = ""):
        super().__init__(f"{reason}: {name}" if name else reason)
        self.reason, self.name = reason, name


@dataclass(frozen=True)
class Reference:
    """Where a line is. `reason`, when it was not mapped: not_json, incomplete_line, repeated_field, unknown_event, project_not_selected,
    other_session: it follows another session_meta that does not show the same id, or unknown_scope: it follows a line that may have changed the
    project or the session, and nothing readable says whether it did."""

    file: str
    line: int
    offset: int
    length: int
    reason: str | None = None


@dataclass(frozen=True)
class Mark:
    """A range of a user text, in characters, that looks like this: quote, code, or paste, a placeholder whose text is not in the file.
    Each kind is looked for on its own, so a paste can lie inside a quote."""

    kind: str
    start: int
    end: int


@dataclass(frozen=True)
class Part:
    text: str
    marks: tuple[Mark, ...] = ()


@dataclass(frozen=True)
class Event:
    """`missing` names what a line of this kind should show and does not, or not in a usable form.

    `unmapped` counts what it has and was not taken, without saying what: each other field of the line, of its payload and of a content part
    whose text was taken, and as one each text or content part that was not taken. `payload.type` is taken where it decides the kind. On a
    session or a turn it does not, so there it counts."""

    at: Reference
    scope: int      # the line that gave the working folder: the last session_meta or turn_context, this one included
    kind: str
    project: str    # the selected folder that contains it, not the working folder itself
    time: str | None
    t_event_ms: int | None
    tz_offset_min: int | None
    role: str | None = None
    parts: tuple[Part, ...] = ()
    tool: str | None = None
    call_id: str | None = None
    cwd: str | None = None      # as written, on the lines that give it
    unmapped: int = 0
    missing: tuple[str, ...] = ()


@dataclass(frozen=True)
class Session:
    """Every line that is not blank is in `events` or in `references`. A refused file has neither: it was not opened, or only its first
    line was parsed."""

    file: str
    session: str | None = None
    project: str | None = None      # of the first line. Each event has its own
    events: tuple[Event, ...] = ()
    references: tuple[Reference, ...] = ()
    missing: tuple[str, ...] = ()
    refused: str | None = None      # the reason, as in Reference, or unknown_format


def inventory(folder: Path | str, files: Sequence[str], projects: Sequence[str]) -> list[Session]:
    """The selected files, in the order given. All that may be opened are checked before the first one is parsed."""
    names = list(dict.fromkeys(files))
    if not names or not projects:
        raise Refused("no_selection")
    for project in projects:
        if not _is_project(project):
            raise Refused("bad_project", project)
    for name in names:
        if not _is_name(name):
            raise Refused("not_a_name", name)
    found = _read(folder, names, projects)
    return [parse(name, found[name], projects) if name in found else Session(name, refused="project_not_selected") for name in names]


def _is_name(name: str) -> bool:
    return name not in ("", ".", "..") and "/" not in name and "\0" not in name


def _is_project(path: str) -> bool:
    parts = PurePosixPath(path).parts
    return path.startswith("/") and ".." not in parts and len(parts) > 1        # `/` would select every project


# ───────────── Reading: only listed files of selected projects, only their listed bytes ─────────────

def _read(folder: Path | str, names: list[str], projects: Sequence[str]) -> dict[str, bytes]:
    """Without the files that are listed with a project outside the selection. Those are not opened."""
    try:
        root = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as e:
        raise Refused("unreadable_folder") from e
    try:        # everything is opened relative to this folder, so replacing the path meanwhile leads nowhere else
        try:
            listed = _listed(_bytes(root, ALLOWLIST))
        except Refused as e:
            raise Refused("no_allowlist") from e
        except ValueError as e:
            raise Refused("bad_allowlist") from e
        for name in names:
            if name not in listed:
                raise Refused("not_listed", name)
        found = {name: _bytes(root, name) for name in names if all(_project(p, projects) for p in listed[name][1])}
    finally:
        os.close(root)
    for name, data in found.items():
        if hashlib.sha256(data).hexdigest() != listed[name][0]:
            raise Refused("other_bytes", name)
    return found


def _listed(data: bytes) -> dict[str, tuple[str, list[str]]]:
    """File name → SHA-256 and projects. One line in another form makes the whole list unusable (ValueError)."""
    listed = {}
    for line in data.decode().split("\n"):
        if line:
            sha, name, *projects = line.split("\t")
            if not SHA.fullmatch(sha) or not _is_name(name) or name in listed or not projects or not all(map(_is_project, projects)):
                raise ValueError("not a list of samples")
            listed[name] = sha, projects
    return listed


def _bytes(root: int, name: str) -> bytes:
    """One plain file directly in the folder. A symbolic or a hard link can lead to a file outside, and a pipe would wait forever."""
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
    except OSError as e:
        raise Refused("unreadable", name) from e
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise Refused("not_a_plain_file", name)
        with os.fdopen(fd, "rb", closefd=False) as f:
            return f.read()
    except OSError as e:
        raise Refused("unreadable", name) from e
    finally:
        os.close(fd)


# ───────────── Parsing: bytes in, no file access ─────────────

def parse(file: str, data: bytes, projects: Sequence[str]) -> Session:
    lines = _lines(file, data)
    first = next(lines, None)
    item, reason = _load(first[1]) if first else (None, "unknown_format")
    if reason or item["type"] != "session_meta":
        return Session(file, refused="unknown_format")
    if not (project := _project(item["payload"].get("cwd"), projects)):
        return Session(file, refused="project_not_selected")
    session = _word(item["payload"].get("id"))
    scope, here = first[0].line, project
    same = known = True     # `same`: no other session may have begun. `known`: no line that may have been anything since the id was last shown
    events, references = [_event(first[0], item, scope, project)], []
    for at, line in lines:
        item, reason = _load(line)
        if reason:
            types = _types(item)
            if None in types or any(t in SCOPES for t in types):        # it may have named another project or session
                here, known = None, known and None not in types
                same = same and ("session_meta" not in types or _continues(item, session))
            references.append(replace(at, reason=reason))
            continue
        if item["type"] in SCOPES:
            scope, here = at.line, _project(item["payload"].get("cwd"), projects)
            if item["type"] == "session_meta":      # another id, or none: maybe a branch, or lines copied from another session (#44)
                same = same and _continues(item, session)
                known = known or same
        if not here or not same or not known:
            references.append(replace(at, reason="other_session" if not same else "project_not_selected" if known else "unknown_scope"))
        elif event := _event(at, item, scope, here):
            events.append(event)
        else:
            references.append(replace(at, reason="unknown_event"))
    return Session(file, session, project, tuple(events), tuple(references), () if session else ("session",))


def _lines(file: str, data: bytes) -> Iterator[tuple[Reference, bytes]]:
    offset = 0
    for n, line in enumerate(io.BytesIO(data), 1):
        if line.strip():
            yield Reference(file, n, offset, len(line)), line
        offset += len(line)


def _load(line: bytes) -> tuple[object, str | None]:
    """What the line holds, unchanged, and why it cannot be mapped. Without a line break it is still being written. A field that an object
    has more than once holds a tuple of all its values. JSON gives no other tuples, so none of the values is taken for the right one."""
    if not line.endswith(b"\n"):
        return None, "incomplete_line"
    repeated = False

    def fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
        nonlocal repeated
        item = dict(pairs)
        if len(item) == len(pairs):
            return item
        repeated, values = True, {}
        for name, value in pairs:
            values.setdefault(name, []).append(value)
        return {name: v[0] if len(v) == 1 else tuple(v) for name, v in values.items()}

    try:
        item = json.loads(line.decode("utf-8"), object_pairs_hook=fields)
    except (ValueError, RecursionError):
        return None, "not_json"
    if repeated:
        return item, "repeated_field"
    return item, None if isinstance(item, dict) and _word(item.get("type")) and isinstance(item.get("payload"), dict) else "unknown_event"


def _continues(item: object, session: str | None) -> bool:
    """A session_meta that shows this session's id. A type, payload or id that is repeated shows nothing."""
    payload = item.get("payload") if isinstance(item, dict) and item.get("type") == "session_meta" else None
    return session is not None and isinstance(payload, dict) and _word(payload.get("id")) == session


def _types(item: object) -> list[str | None]:
    """What a line that cannot be mapped may be: its own `type`, or each value if that is repeated. None stands for any line at all. A line
    that is not JSON is always that: its beginning does not show what else is in it."""
    types = item.get("type") if isinstance(item, dict) else None
    return [_word(t) for t in (types if isinstance(types, tuple) else (types,))]


def _word(value: object) -> str | None:
    """The value exactly as written, if it is one that can be stored like that."""
    return value if isinstance(value, str) and value.strip() and storable(value) == value else None


def _text(value: object) -> str | None:
    """A text to show, cleaned."""
    return _word(storable(value)) if isinstance(value, str) else None


def _project(folder: object, projects: Sequence[str]) -> str | None:
    """The selected project that contains the folder. Compared as text: the folder is never looked at."""
    path = PurePosixPath(_word(folder) or "")
    inside = [p for p in projects if ".." not in path.parts and path.is_relative_to(PurePosixPath(p))]
    return max(inside, key=lambda p: len(PurePosixPath(p).parts), default=None)


def _time(written: str | None) -> tuple[int | None, int | None]:
    """UTC milliseconds and the local offset in minutes. Nothing is assumed for a time without an offset."""
    try:
        when = datetime.fromisoformat(written or "")
    except ValueError:
        return None, None
    if when.tzinfo is None:
        return None, None
    return (when - EPOCH) // timedelta(milliseconds=1), None if written.endswith("Z") else when.utcoffset() // timedelta(minutes=1)


def _event(at: Reference, item: dict, scope: int, project: str) -> Event | None:
    payload = item["payload"]
    inner = None if item["type"] in SCOPES else _word(payload.get("type"))
    known = KINDS.get((item["type"], inner))
    if not known:
        return None
    kind, fields = known
    written = _word(item.get("timestamp"))
    t, offset = _time(written)
    unmapped = len(payload.keys() - {*fields}) - bool(inner) + len(item.keys() - {"timestamp", "type", "payload"})      # `inner` was taken
    missing = [name for name, value in (("time", written), ("t_event_ms", t), ("tz_offset_min", offset)) if value is None]

    role, parts = None, ()
    if kind in ("message", "submitted", "shown"):       # content: each text, and how many other fields stand next to it
        if kind != "message":
            role = "user" if kind == "submitted" else "assistant"
            content = [(_text(payload["message"]), 0)] if "message" in payload else []
        else:
            role = payload["role"] if payload.get("role") in ROLES else None
            content = [(_text(p.get("text")), len(p.keys() - {"type", "text"})) if isinstance(p, dict) and p.get("type") in TEXTS else (None, 0)
                       for p in payload["content"]] if isinstance(payload.get("content"), list) else []
        texts = [(text, others) for text, others in content if text]
        if role in SPOKEN:
            parts = tuple(Part(text, _marks(text) if role == "user" else ()) for text, _ in texts)
            unmapped += sum(others for _, others in texts)
        unmapped += len(content) - len(parts)
        missing += [name for name, value in (("role", role), ("text", texts)) if not value]
        missing += ["author"] if parts else []
        missing += ["pasted_text"] if any(m.kind == "paste" for p in parts for m in p.marks) else []
    tool, call_id, cwd = (_word(payload.get(f)) if f in fields else None for f in ("name", "call_id", "cwd"))
    missing += [name for name, field, value in (("tool", "name", tool), ("call_id", "call_id", call_id)) if field in fields and not value]
    return Event(at, scope, kind, project, written, t, offset, role, parts, tool, call_id, cwd, unmapped, tuple(missing))


def _marks(text: str) -> tuple[Mark, ...]:
    marks = [Mark(r["kind"], r["start"], r["end"]) for r in inputs.read(text).references]
    marks += [Mark("paste", m.start(), m.end()) for m in PASTE.finditer(text)]
    return tuple(sorted(marks, key=lambda m: (m.start, m.end)))
