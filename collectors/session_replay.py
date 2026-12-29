"""Delivers the invented session files that collectors/codex_sessions.py reads, whole or as they grow (#43).

  sync(client, "mac:example-sessions", folder, "aurora.jsonl", ["/synthetic/aurora"], "2026-12-09")

One call reads one file. A file that cannot be read stops only its own stream.

Declaration (docs/collector-contract.md, section 2)
  Reads         what `inventory` gives for one named file. Nothing else is opened, and no folder is listed
  Permission    `collect` and `retain` for the source, asked before the folder is opened. The file and all its projects must be selected, and
                its exact bytes listed in `SYNTHETIC.tsv`. So this cannot read a real session, whose bytes nobody has listed: a real source needs
                its own check of scope and consent, and that is not decided
  Backfill      every complete line still in the file
  Identity      stream: the file name. Library: the id in the first line. Item: the time of the line and its number among the mapped lines of
                the same kind and time: `1796634003000.0`. Without a usable time it is `untimed.0`. Neither is content, so an erased text
                cannot be guessed from it. Two equal messages are two lines, so they are two items. The number holds only as long as the
                lines before it stay, which is one reason for the next rule
  Modification  none: a session only grows. If a line that was read is changed, moved or gone, the stream stops before it sends anything. No line
                says when it was changed, and two lines of one time could have changed places: a new version would be a guess
  Deletion      none: a line that is missing was not deleted, so nothing is sent
  Time          `timestamp` of the line, also as `t_captured_ms`: the same on every read. Missing or without an offset: 0, and `time_from` says so
  Cost          reads and parses the whole file on every run. Sends only the added lines
  Upstream      as in codex_sessions.py: never compared with a real file

Records     `session.<kind>`, one for each mapped line. Payload:
  session, project, at {file, line, offset, length}, scope (the line that gave the project), missing, unmapped, and if the line has them:
  time (as written), role, cwd, tool, call_id
  text        of a message. Several parts are joined by a line break, and `parts` has the range of each
  title       of a message: the project again, because the search reads titles. So a word of its folder and a period find its messages
  marks       ranges of the text, see Mark
  cut         not all of it fits: `text` holds the first KEEP characters, and the attached file the whole text. `marks` and `parts` are ranges of the
              whole text. `cut` has its length, and if `marks` or `parts` do not fit either, the number of ranges that are missing here
  The order of the lines is `at.line`: times can be equal or run backwards.
  What the parser does not take is not here either: of a tool result or an image only that it is there, and how long its line is.

Bookmark    {"aurora.jsonl": {"offset", "token", "before", "ids", "stuck", "lost", "down"}} and what streams.py adds
  Every complete line before `offset` was accepted, is named in `stuck` with its reason, or is counted in `lost`. None of them is
  sent again, and the place never goes back. The last line waits as long as it has no line break.
  A refusal: delivery.py. A line is passed only if the server lists it or its file is too large. A batch that is too large goes in halves. If one
  line alone fits in no batch, and at any other answer, the run ends at the last place. The next one tries that line again, and those behind it wait.
  before      fingerprint of all that was taken from these lines. The key is the token, as in examples/collectors/append_only.py
  token       fingerprint of the token alone: tells whether `before` can be compared
  ids         fingerprint of their kinds, times and reasons only. It has no key, so it can also be compared after a new pairing

The stream goes on only if the lines before `offset` are the ones that were read:
  same token      `before` is the same. If not, the stream stops with `down`, and nobody can confirm it (streams.py): lines were changed, cut or
                  replaced, or the selection or the parser takes them in another way. It goes on when they are as they were. A file that stays
                  another one can be delivered under a name of its own: its lines are then other items, and those of the old name stay
  another token   the owner confirms the device, and `offset` and `ids` are the same. Whether a text was changed in between is unknown: one entry
                  in `stuck`, `before byte 572`, says so from then on. If one was, the ledger keeps what was read first
Reading again from the start, as section 6 of the contract has it for changed data, needs ids that stay with their items. These do not: after a
change the same time and number can be another line. So it is the case of section 3, a position that cannot be checked, and the stream waits.
If another call moves the stream while this one reads the file, this one stops and writes nothing, not even `down`: what it read may be older.
Another id in the first line is another library: streams.py starts it from the beginning. When the first one returns, it goes on where it was left.
Not noticed: lines that came and went between two runs.
"""

from __future__ import annotations

import hashlib
import hmac
import json
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

from collectors.codex_sessions import Event, Reference, Refused, Session, inventory
from collectors.delivery import PAGE, Item, deliver
from collectors.drain import NotNow
from collectors.streams import Found, Pending, Stream, before_reading, open_stream
from local_helper.client import MAX_PAYLOAD_BYTES, Client, payload_bytes

ACCOUNT = "codex-sessions"      # the files name no account
KEEP = 80_000       # characters: as JSON at most 6 bytes each, so they fit in one payload


@dataclass(frozen=True)
class Line:
    """`event` is None if the line was not mapped. `after`: the place in the bookmark once this line is accounted for."""

    at: Reference
    event: Event | None
    native: str
    after: dict


def _lines(session: Session, key: bytes) -> list[Line]:
    """All complete lines, in the order of the file."""
    out, seen = [], Counter()
    before, ids = hmac.new(key, digestmod="sha256"), hashlib.sha256()
    token = before.hexdigest()[:16]
    for x in sorted([*session.events, *session.references], key=lambda x: (x.at if isinstance(x, Event) else x).offset):
        event, at = (x, x.at) if isinstance(x, Event) else (None, x)
        if at.reason == "incomplete_line":
            break
        native = ""
        if event:
            when = "untimed" if event.t_event_ms is None else str(event.t_event_ms)
            native = f"{when}.{seen[event.kind, when]}"
            seen[event.kind, when] += 1
        before.update(json.dumps(asdict(x)).encode() + b"\n")
        ids.update(json.dumps([event.kind, native] if event else [at.reason]).encode() + b"\n")
        out.append(Line(at, event, native, {"offset": at.offset + at.length, "token": token, "before": before.hexdigest(), "ids": ids.hexdigest()}))
    return out


def _covered(lines: list[Line], place: dict) -> int | None:
    """How many of the lines the place stands for. None: they are not the ones that were read, or nothing shows that they are."""
    if "offset" not in place:
        return 0
    same = ("offset", "before" if place.get("token") == lines[0].after["token"] else "ids")
    return next((n for n, x in enumerate(lines, 1) if all(x.after[k] == place.get(k) for k in same)), None)


def _payload(session: Session, e: Event) -> tuple[dict, str | None]:
    """What the parser took from the line, and the whole text if not all of it fits."""
    payload = {"session": session.session, "project": e.project, "at": {k: v for k, v in asdict(e.at).items() if k != "reason"}, "scope": e.scope,
               "missing": list(e.missing), "unmapped": e.unmapped,
               **{k: v for k in ("time", "role", "cwd", "tool", "call_id") if (v := getattr(e, k)) is not None}}
    if e.t_event_ms is None:
        payload["time_from"] = "unknown"
    if not e.parts:
        return payload, None
    marks, parts, start = [], [], 0
    for part in e.parts:
        marks += [{"kind": m.kind, "start": start + m.start, "end": start + m.end} for m in part.marks]
        parts.append([start, start + len(part.text)])
        start += len(part.text) + 1
    text = "\n".join(p.text for p in e.parts)
    payload |= {"title": e.project, "text": text}
    ranges = {k: v for k, v in (("marks", marks), ("parts", parts if len(parts) > 1 else [])) if v}
    if payload_bytes(payload | ranges) <= MAX_PAYLOAD_BYTES:
        return payload | ranges, None
    payload |= {"text": text[:KEEP], "cut": {"text": len(text), **{k: len(v) for k, v in ranges.items()}}}
    for k, v in ranges.items():       # named as missing until it is there
        fits = payload | {k: v, "cut": {x: n for x, n in payload["cut"].items() if x != k}}
        payload = fits if payload_bytes(fits) <= MAX_PAYLOAD_BYTES else payload
    return payload, text


def _item(stream: Stream, session: Session, line: Line) -> Item:
    """A line, as delivery.py takes it. One that was not mapped has no record, only its reason."""
    key, e = _key(line), line.event
    if not e:
        return Item(key, None, line.at.reason)
    payload, whole = _payload(session, e)
    t = e.t_event_ms or 0
    record = {"source": stream.source, "kind": f"session.{e.kind}", "ext_id": stream.ext_id(line.native), "t_event_ms": t, "t_captured_ms": t,
              **({} if e.tz_offset_min is None else {"tz_offset_min": e.tz_offset_min}), "payload": payload}
    if whole is None:
        return Item(key, record)
    data = whole.encode()
    sha = hashlib.sha256(data).hexdigest()
    return Item(key, {**record, "blobs": [{"sha256": sha, "role": "text", "mime": "text/plain"}]}, files={sha: (data, "text/plain")})


def _key(line: Line) -> str:
    return f"byte {line.at.offset}"


def _deliver(stream: Stream, session: Session, lines: list[Line], today: str) -> dict:
    """From the furthest place that this library was read to. After a return that is where it was left. open_stream has checked all of them."""
    place = max((p for p in (stream.state, *stream.unreached) if "offset" in p), key=lambda p: p["offset"], default={})
    start = _covered(lines, place)
    here = lines[start - 1].after if start else {}
    state = {**here, "stuck": {}, **{k: v for k, v in stream.state.items() if k in ("stuck", "lost")}}
    if here and here["token"] != place.get("token"):
        state["stuck"] = {k: v for k, v in state["stuck"].items() if not k.startswith("before")} | {
            f"before byte {here['offset']}": f"read with another token: whether a text was changed in between is unknown (since {today})"}
    after = {_key(x): x.after for x in lines}

    def settle(state: dict, items: list[Item], _sent: list[Item]) -> dict:
        """The place behind the last line of the batch. Batches go out in the order of the lines, each one after the one before was accepted."""
        return state | (after[items[-1].key] if items else {})

    pages = [lines[n:n + PAGE] for n in range(start, len(lines), PAGE)]
    if not pages or any(stream.state.get(k) != v for k, v in here.items()):       # nothing was added, or the place is written in another way:
        pages.insert(0, [])                                                       # one batch says so, without records
    total = {"new": 0, "same": 0, "refused": 0}
    for page in pages:          # one call each: the records hold every text once more, so only those of one page are built
        receipt = deliver(stream.save, state, [_item(stream, session, x) for x in page], settle, today)
        state = stream.state
        total = {k: total[k] + receipt[k] for k in total}
    return {**receipt, **total}


def sync(client: Client, source: str, folder: Path | str, name: str, projects: Sequence[str], today: str) -> dict:
    """Delivers what was added to one file. Not permitted: UploadError 403, before the folder is opened. Not readable, not selected, or of
    another format: NotNow. Not certain that it is the session and the lines that were read, or another call moved this stream since this one
    began: Pending. What was accepted until then stays, and nothing else is sent. The next call starts from the place that is saved then."""
    before = before_reading(client, source, name)
    try:
        session = inventory(folder, [name], projects)[0]
        why = session.refused or (None if session.session else "no session id")
    except Refused as e:
        session, why = Session(name), e.reason
    lines = [] if why else _lines(session, client.headers["Authorization"].encode())

    def ids_hold(place: dict) -> bool | None:
        return None if _covered(lines, place) is None else True

    try:        # without a library streams.py stops, and writes `down` into an entry that is ours
        stream = open_stream(client, source, name, Found(ACCOUNT, None if why else session.session, ids_hold), today, before=before)
    except Pending as e:
        if why:
            raise NotNow(f"{name}: {why} ({e})") from e
        raise
    return _deliver(stream, session, lines, today)
