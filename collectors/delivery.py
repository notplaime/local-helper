"""Items that are read whole: each one is sent, named in `stuck`, or counted in `lost` (docs/collector-contract.md, section 6).

For keys in any order. A table whose position is the highest id with everything before it settled is collectors/drain.py.
Of the state, only `stuck` ({key: why (since day)}, the reason of the last try and the day it began) and `lost` are changed here. The rest is
the collector's, through `settle`."""

from __future__ import annotations

import math
from collections.abc import Callable
from typing import NamedTuple

from local_helper.client import MAX_PAYLOAD_BYTES, UploadError, payload_bytes, storable

PAGE = 100          # 100 payloads of at most 512 KiB fit in one 64 MiB batch
INT, NUMBER, TEXT = (int, type(None)), (int, float, type(None)), (str, type(None))


class Unknown(ValueError):
    """One item could not be established. The message goes into the bookmark: it names fields, never content."""


class Item(NamedTuple):
    key: str
    record: dict | None             # None: nothing can be sent
    why: str | None = None          # goes into `stuck`, also beside a record that says itself what is unknown
    files: dict[str, tuple[bytes, str | None]] = {}
    entry: list | None = None       # what the bookmark keeps about the delivered item, None when it is gone


def typed(row: dict, kinds: tuple, *names: str) -> None:
    """A value of another type is unknown: not converted, not dropped."""
    for name in names:
        if not isinstance(row[name], kinds) or isinstance(row[name], float) and not math.isfinite(row[name]):
            raise Unknown(f"{name}: unexpected {type(row[name]).__name__}")


def unchanged(record: dict) -> dict:
    """The record, if the ledger can keep all of it as it is. `storable` shows what it cannot keep (NUL, text that is not UTF-8). Nothing is
    cleaned here: the rest would be another text, and it would count as delivered. Call it on the finished record, nothing is added after it."""
    if storable(record) != record:
        raise Unknown(f"{', '.join(k for k, v in record['payload'].items() if storable(v) != v)}: text that cannot be stored unchanged")
    return record


def lose(state: dict, n: int, last: int | str, why: str, today: str, unproven: int = 0) -> dict:
    """Adds to the count and keeps what else is said about earlier losses. With `unknown`, `n` is only the part that was seen, and no later loss
    changes that. Earlier losses without `unproven` say nothing about it, so no 0 is written for them."""
    was = state.get("lost", {"unproven": 0})
    doubt = {"unproven": was.get("unproven", 0) + unproven} if unproven or "unproven" in was else {}
    return {**state, "lost": {**was, "n": was.get("n", 0) + n, "last": last, "why": why, "day": today, **doubt}}


Save = Callable[[list[dict], dict, dict], dict]                     # records, state, files → receipt, all or nothing. `Stream.save` is one
Settle = Callable[[dict, list[Item], list[Item]], dict]             # state, the items of a batch, those that are sent → the state that covers them


def deliver(save: Save, state: dict, items: list[Item], settle: Settle, today: str, page: int = PAGE) -> dict:
    total = {"new": 0, "same": 0, "refused": 0}
    for n in range(0, len(items) or 1, page):           # nothing to send is still one batch: the bookmark, no records
        state, receipt = _batch(save, state, items[n:n + page], settle, today)
        total = {k: total[k] + receipt[k] for k in total}
    return {**total, "stuck": len(state["stuck"]), "lost": state.get("lost", {}).get("n", 0)}


def _batch(save: Save, state: dict, items: list[Item], settle: Settle, today: str) -> tuple[dict, dict]:
    """Records and the bookmark that covers exactly these items take effect together. Refused items go to `stuck` and the
    others are sent again. Only two answers refuse an item: a list of records, and a file that is too large, which the client names
    (`UploadError.blob`). Anything else that is too large is halved. One record that still does not fit ends the run before it: the limit or
    the bookmark beside it may be the reason, and both can change."""
    why = {i.key: i.why for i in items if i.why}
    refused = {i.key: "payload over 512 KiB" for i in items if i.record and payload_bytes(i.record["payload"]) > MAX_PAYLOAD_BYTES}
    while True:
        why |= refused
        sent = [i for i in items if i.record and i.key not in refused]
        settled = {i.key for i in sent} - why.keys()
        stuck = {k: v for k, v in state["stuck"].items() if k not in settled}
        stuck |= {k: f"{v} (since {today})" for k, v in why.items() if not stuck.get(k, "").startswith(f"{v} (since ")}
        now = {**settle(state, items, sent), "stuck": stuck}
        try:
            receipt = save([i.record for i in sent], now, {sha: f for i in sent for sha, f in i.files.items()})
            return now, {k: receipt[k] for k in ("new", "same", "refused")}
        except UploadError as e:
            bad = e.body.get("bad") if e.status == 422 and isinstance(e.body, dict) else None
            if e.status == 413 and (having := [i.key for i in sent if e.blob in i.files]):
                refused |= dict.fromkeys(having, "a file is over the size limit")
            elif e.status == 413 and len(sent) > 1:
                half = len(items) // 2
                state, first = _batch(save, state, items[:half], settle, today)
                state, second = _batch(save, state, items[half:], settle, today)
                return state, {k: first[k] + second[k] for k in first}
            elif bad and bad[0]["line"] > 1:            # line 1 is the batch header
                refused |= {sent[b["line"] - 2].key: b["error"] for b in bad}
            else:                                       # not about single records: nothing was stored, the bookmark did not move
                raise
