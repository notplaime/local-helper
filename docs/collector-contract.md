# Collector contract

A collector reads one kind of source and delivers what it read to the ledger. This page defines what a collector must do, what it may do, and what it must not do, as the contract stands today. The server checks the format, keeps the versions, and answers failures as described here. It cannot see the source, so honest scanning is up to the collector. The [upload protocol](protocol.md) defines the wire format and the payload shape for each kind of data.

A collector is an ordinary program. There is no base class, no registration, and no plugin runtime. Four runnable examples show the four ways to sync:

| Source | Example | Position |
|---|---|---|
| Rows with increasing ids | [monotonic_ids.py](../examples/collectors/monotonic_ids.py) | the highest id read |
| An API queried by time | [time_window.py](../examples/collectors/time_window.py) | the newest item time, read again with an overlap |
| A folder or list that shows only the current state | [snapshot.py](../examples/collectors/snapshot.py) | the list of items present at the last scan, with a fingerprint of each |
| A file that only grows | [append_only.py](../examples/collectors/append_only.py) | a byte offset and a fingerprint of everything before it |

`tests/test_collector_contract.py` runs every JSON block, every row of the failure table, and all four examples against the real service and a test database. [Section 12](#12-where-each-rule-is-checked) lists the test for each rule.

## 1. The rules

A collector **must**:

1. Declare its source before collecting (section 2).
2. Give each item the same `source`, `kind`, and `ext_id` every time it is read (section 3).
3. Send the original content with the time it happened (section 4).
4. Send the bookmark in the same batch as the records it covers, and move on only after a 200 (section 6).
5. Account for every item before the bookmark: accepted, named in `stuck`, or counted in `lost` (section 6).
6. Treat a source it cannot read as unreadable, never as empty (section 9).
7. End with an error when it cannot go on (section 10).

A collector **may**:

| Capability | How |
|---|---|
| Send files | upload them first, each with the name of its source (section 7), then reference them in `blobs`. Needed for content over 512 KiB, the limit for one `payload` |
| Report a deletion at the source | `"gone": true` |
| Give an end time or a local time zone | `t_event_end_ms`, `tz_offset_min` |
| Read several streams | one entry per stream in the bookmark |
| Backfill | section 8 |
| Set items aside and report losses | `stuck`, `down`, and `lost` in the bookmark |
| State what was read | `observed` in the bookmark (section 6) |

A collector **must not**:

- turn a failed or partial scan into deletions
- skip an item without recording it
- summarize, judge, or filter content beyond its declared scope
- put readable content, or a hash of a short text that could be guessed, in `ext_id` or in the bookmark; both survive an erasure. Section 6 shows a fingerprint that is safe
- send an item again under a new identity because it was refused
- write under a source name that another collector uses

## 2. Declare the source

Write these facts at the top of the collector. Each example starts with them.

| Item | What to state |
|---|---|
| Reads | the exact tables, folders, accounts, and fields |
| Permission | what the operating system or the app must allow |
| Backfill | how far back the source can still be read |
| Identity | which id is used, who assigns it, and when it could be reused |
| Modification | whether items change, and how a change is noticed |
| Deletion | what a missing item means |
| Time | which clock and time zone the source uses |
| Cost | what one run reads |
| Upstream | the app or API version it was written for |

`source` is the only place for the device, app, and account: `mac:example-tasks`, `mail:me@example.com`. It allows 1 to 200 characters: ASCII letters, digits, and `_.:@+-/`. Different kinds in one source use different `kind` values. Streams that one process reads can share a source and have separate entries in its bookmark. Two accounts or two copies of a library need separate sources. So do two processes, unless each has streams of its own and all of them replace the bookmark conditionally (section 6).

**`source` is an internal id, not a label.** Choose it once and keep it. Do not build it at run time from a name that can change, such as a shown account name or an e-mail alias. Erasures and permissions limited to a source cover exactly that id.

The mail collector takes it only from `MAIL_SOURCE`. Without that setting it stops before it logs in, asks for a bookmark, or sends anything, also when it imports a folder. It does not build an id from `IMAP_USER`: a renamed account would get another id, and mail that was erased or refused under the first one would come back. That the server has received an id before, or how much, does not prove that it belongs to this mailbox.

To go on with mail that was received before this setting was required, set `MAIL_SOURCE` to the id it has had: `mail:<IMAP_USER>` with the login name used **at that time**, or `mail:import` for folders imported without one. `local-helper status` lists the ids. The position, the erasures, and the permissions then stay in force.

**`MAIL_SOURCE` is taken as it is written.** The collector cannot check which mailbox had which id. If you give mail that was already received another id, its erasures do not reach it. If you give two mailboxes one id, they share a position, and mail of the second one can be skipped.

## 3. Identity

An item is identified by `source`, `kind`, and `ext_id`. The same `ext_id` under another kind or source is another item.

| `ext_id` | Result |
|---|---|
| the source's own stable id | recommended |
| an integer | the same as its decimal string: `12` and `"12"` are one item |
| longer than 500 characters | replaced by its SHA-256 |
| missing, `null`, or empty | computed from `payload`, `gone`, files, and event times |

Without an `ext_id`, two identical items become one record, an edited item becomes a second item, and a deletion cannot be matched to the original. The computed id is a hash of the content and stays after an erasure. Use this only for events that never change. If items can change and one has no id, do not send it: `snapshot.py` stops with `down` when a file directly in its folder is named only `.json`.

A position is not an identity. Byte offsets, row positions, and list indexes change when the source is rewritten.

If the source starts reusing ids, the new items become versions of the old ones. A collector that sends plain ids must stop when it detects this.

This does not apply if every `ext_id` also names the library, such as `<library>:<id>`. The ids of a new library are then new items in the same source. [Browser history](browser-fidelity.md) is planned this way. [collectors/streams.py](../collectors/streams.py) builds such ids. The part before the colon stands for the library and the stream, so two streams of one library that use the same `kind` and the same numbers do not mix. Keep the name of a stream like the source id: under another name its items are new ones.

`streams.py` takes the source, stream, account, library, and item id as the text they are. An id may also be an integer. It converts and cleans nothing: `True`, `1.0`, a list, or text the ledger cannot store unchanged (NUL, a lone surrogate) raises `ValueError`, and nothing is sent. An empty id, source, or stream does the same. The keys of the saved state must be text at every depth, also in `stuck`: in JSON `1` and `"1"` are one key, and one of the two values would be lost.

**Keep the source id** when a library is replaced, an account is renamed, or a device is paired again. Under another id, the same items are not covered by what was erased or refused under the first one.

### When the identity is not certain

`streams.py` keeps the device, the account, and the library in the bookmark entry of each stream and compares them on every run. If something cannot be proven, it raises `Pending` for that stream: nothing is sent and the position stays. Other streams go on.

| The collector finds | What happens |
|---|---|
| no account id, no library mark, ids used again, or a position it cannot check | pending until the source can prove it. Nothing can be confirmed |
| a library that was never used before | read from the start, under the same source |
| a source id the server never received | pending: `new-source` |
| a known source without a position for this stream, and no other stream from this device and account | pending: `new-stream` |
| a position written with another token: another device, or this one paired again | pending: `device`. Whether the account is the same cannot be seen from here |
| the same token, another account | pending: `account` |
| a library that was used before | first checked at the position it was left at. If its ids were used again, or this cannot be told: pending, and nothing can be confirmed. Otherwise pending: `library`, then read from the start again. Until that reading reaches the old position, both positions are checked on every run |
| the source cannot be read, before or after its library was recognized | pending: the reason, which the collector gives to `open_stream` as `unreadable`. The entry stays as it was saved last, with its library and an unused answer from the owner. `down` is added if the entry is this device's own and holds no answer that may be for another run. Another library counts from the first batch of a scan that was read |
| an answer from the owner that is not for this run | pending: the same question. The owner has let another writer continue this stream, or the facts have changed since |

**When a library returns, end one page exactly at each position in `stream.unreached`.** These are the positions the library was left at that the new reading has not reached. The first pages say nothing about the rows after them, so `streams.py` keeps checking the old positions as well. It cannot tell which of two positions lies further. The only proof it accepts is a saved position equal to the old one, compared as JSON without `stuck`, `down`, `lost`, and a valid `observed` (section 6). That save removes the old position from the list. A collector that skips past it stays safe, but the old position is then checked for good, and the stream stops if the source later drops that row. If the library is left again too early, the old and the new position are both kept: at most one more for each return the owner confirmed. `ids_hold` is asked once for each position when the stream is opened, not between the pages of one run.

A new device or a new installation proves neither the same source nor another one, so the owner decides. The message ends with the command to run on the Mac:

```bash
local-helper confirm mac:example-browser history device 0123456789abcdef
```

- The code stands for one question: this token, account, library, stream, and position. If any of them changes, the answer is void. It is used once.
- For each question only the owner's last answer counts. If the owner confirms another writer while the first one is running, its next batch is refused, the answer stays in place, and the other writer can start. If the stream should stay where it was, confirm the question that the first writer then asks.
- A stream without a position may start only if that is still justified when its batch is stored: by the owner's answer, or by another stream of the same device and account in this bookmark. This is checked again before every attempt.
- Confirming `device`, `account`, `library`, or `new-stream` continues the same source, so its erasures and permissions stay in force.
- `new-source` says that this is another source, not a new id for a known one. Erasures and refusals limited to other sources do not reach it. That includes a source that is closed to a device ([authorization](authorization.md)) while the new id would be open to it. The command lists those sources and refuses until each is named with `--outside <source>`. If it is one of them, do not confirm: give the collector its old id.
- Only this command can confirm. It writes `confirmed_by_owner` into the bookmark entry. A batch may carry that value along or drop it. A batch with any other value is refused.

The server compares only ids. It does not look for similar names, accounts, or content.

## 4. Time

| Field | Meaning |
|---|---|
| `t_event_ms` | when it happened, UTC milliseconds. Required, also for a deletion |
| `t_event_end_ms` | when it ended |
| `tz_offset_min` | the local offset from UTC **at that moment**, not at collection time |
| `t_captured_ms` | when the source said it. This orders the versions of an item |
| `created_ms` | in the batch header. Used when a record has no `t_captured_ms`; if both are missing, the server uses its own time |

Choose `t_captured_ms` by the kind of source:

- If items carry their own modification time, use it. Reading an item again then stores nothing.
- If only the current state is visible, use the scan time, and make it later than the previous scan even if the clock was set back.

Local clocks repeat an hour when daylight saving ends. Convert with the offset the source gives; two readings of 01:30 are two different instants. For an all-day item, put the dates in `payload` as `start_day` and `end_day`. If the time is unknown, send `t_event_ms: 0` and write `"time_from": "unknown"` in `payload`, as the mail collector does.

A `t_captured_ms` in the future outranks every correction until one with a later time arrives.

## 5. Versions and repeated delivery

The version with the latest `t_captured_ms` is current. If two are equal, the one that arrived last is current. The order of arrival does not matter otherwise.

- Sending an unchanged item again stores nothing and is counted as `same`.
- A change, a deletion, and a return each add a version. Nothing is overwritten.
- An old version that arrives late takes its place in the history and does not replace the current one.

The [version rules](protocol.md#同一条记录的版本) in the protocol are complete.

A batch is one header line and any number of records:

<!-- example: batch -->
```jsonl
{"local_helper_batch":1,"created_ms":1796810400000,"cursors":{"mac:example-contacts":{"cards":{"scan_ms":1796810400000,"present":{"c-1":1796806800000,"c-2":1796808600000}}}}}
{"source":"mac:example-contacts","kind":"contact","ext_id":"c-1","t_event_ms":1796806800000,"tz_offset_min":0,"t_captured_ms":1796810400000,"payload":{"name":"Ada Example","phone":"555-0101"}}
{"source":"mac:example-contacts","kind":"contact","ext_id":"c-2","t_event_ms":1796808600000,"tz_offset_min":0,"t_captured_ms":1796810400000,"payload":{"name":"Ben Example","phone":"555-0102"}}
```

<!-- example: receipt -->
```json
{"status":"stored","records":2,"new":2,"same":0,"refused":0}
```

A record has only the fields in the [protocol](protocol.md#3-一批记录的格式). An unknown field is refused, so a typing error cannot pass unnoticed. A batch holds at most 64 MiB as sent, 256 MiB unpacked, and 200,000 lines.

A batch takes effect completely or not at all. The same bytes sent again return the first receipt with `"status":"duplicate"` and change nothing, including the bookmark.

## 6. The bookmark

The bookmark is the value under `cursors.<source>` in the batch header.

- The server stores it in the same transaction as the records. After any answer other than 200, it is unchanged.
- There is one per source. A new value replaces the whole old value, so send every stream's entry each time. Without a condition the last writer wins, whichever token or device it uses. Run one process per source, or replace the bookmark conditionally (below).
- A batch with a bookmark and no records is valid. A batch without `cursors` leaves the bookmark as it is. `null` clears it.
- The contents belong to the collector, except for the three names below, `observed` (below), `conditional` (below), and `confirmed_by_owner` (section 3).

Read it back at the start of each run:

<!-- example: exchange -->
```json
{"sources":["mac:example-contacts","mac:never-seen"]}
```

The answer to `POST /v1/exchange` holds `cursor`, `last_received`, `last_event`, and `record_count` for each source, or `null`. `null` has two meanings, and `denied` tells them apart:

- The source is not in `denied`: the server has never seen it. Start from the beginning.
- The source is in `denied`: its bookmark is **withheld** (section 7), and the answer does not say whether there is one. **Do not treat this as an empty bookmark.** End with an error and send nothing. The server keeps the bookmark, and after approval the next run continues exactly there.

If the user closes `mac:example-contacts` to this device, the answer to the question above is this, with the server's time in `server_time_ms`:

<!-- example: withheld -->
```json
{"sources":{"mac:example-contacts":null,"mac:never-seen":null},"denied":[{"source":"mac:example-contacts","activity":"access","party":"dev_example","reason":"revoked"}],"if_cursors":{"mac:never-seen":"new"}}
```

In Python, `saved_bookmark(client.exchange([SOURCE]), SOURCE)` from `local_helper.client` returns the bookmark, `{}` on the first run, and raises for a withheld one. All four examples use it.

### Replace it only if it has not changed

The answer to `/v1/exchange` also holds `if_cursors`: the version of each bookmark it told, also for a source that was never seen or whose bookmark was cleared. A header with `"local_helper_batch":2` sends the versions back:

<!-- example: conditional -->
```jsonl
{"local_helper_batch":2,"created_ms":1796810400000,"cursors":{"mac:example-tasks":{"tasks":{"id":57,"conditional":true}}},"if_cursors":{"mac:example-tasks":"new"}}
```

- Every source in `cursors` needs its version, and version 2 accepts no unknown keys.
- The server compares under the lock that also stores the batch. If one bookmark is no longer the version named, it stores nothing and answers `409` with `bookmark_changed`.
- Then ask again. If another stream's entry changed, merge it and send the batch again. If anything in your own entry changed, including `confirmed_by_owner`, another writer is active or was chosen: stop. Never take the new version without looking at what changed.
- Compare your entry as JSON, not with a loose `==`: `true` is not `1`, and an entry that is `null` is not one that is absent. The server stores numbers without an exponent and without a negative zero, so `1e16` comes back as `10000000000000000`.
- A server whose answer has no `if_cursors` cannot do this. It also refuses version 2, so it can never accept the batch and drop the condition. A stream that needs the guarantee waits for the upgrade. Others are not affected.

In Python, `bookmark_version(answer, SOURCE)` from `local_helper.client` returns the version, or `None` for such a server, and `Client.upload(..., if_cursors={SOURCE: version})` sends it. `streams.py` does all of this. The four examples run as one process per source and do not need it.

**Protect the entry.** Version 1 works as before, so an older collector with an old copy of the bookmark could still put a position back or clear it. To prevent this, write `"conditional": true` into the entry of the stream, as `streams.py` does. From then on, a batch without `if_cursors` must carry that entry unchanged. If it changes or drops the entry, the whole batch is refused with `409` and `bookmark_protected`. The same holds for an entry with an unused `confirmed_by_owner`. Entries and sources without the mark are not affected.

To reset a protected stream on purpose, use the condition too: ask for the bookmark, then send `null`, or the bookmark without that entry, together with its version:

```python
answer = client.exchange([SOURCE])
client.upload([], cursors={SOURCE: None}, if_cursors={SOURCE: bookmark_version(answer, SOURCE)})
```

A reset also removes the mark and the positions of earlier libraries. Stop older collectors of that source first. Do not reset a stream whose ids may have been used again, because nothing is left to check them against.

The server's copy is the reliable one. If a collector also keeps a local copy, it writes that copy after the 200. When the program stops in between, the next run reads the server's bookmark. Continuing from an older bookmark is also safe: the items are sent again and stored once.

**A position is valid only in the data it was made in.** Before continuing, check that the part already read is unchanged. The same id at the same place does not prove that: another item before it may be new, or the item itself may have a newer version. If the part changed, or the collector cannot tell, read from the start again. The ids keep unchanged items from being stored twice. Count what may be gone in `lost`.

`append_only.py` keeps a fingerprint of the bytes it has read and compares it on every run. The key is the device token. The server keeps only a hash of the token, so the bookmark cannot be used to test guesses about an erased text. An item that was added and removed between two runs was never seen, and nothing can report it.

`snapshot.py` keeps such a fingerprint for each card. The card's id is part of it, so an erased card does not show that it was equal to one that is still readable. **The size and modification time of a file do not prove that its content is unchanged.** A program can edit or replace a file and keep both.

Both examples therefore read their whole source on every run, including everything that did not change. They still send only what changed. A collector may skip reading an item only if the source guarantees a mark that changes with every edit, such as a revision number.

Three names have a fixed meaning in every bookmark. Put them inside the entry of the stream they describe:

<!-- example: bookmark -->
```json
{"tasks":{"id":57,"stuck":{"42":"no usable time (since 2026-12-08)"},"down":{"day":"2026-12-09","why":"cannot read the library"},"lost":{"n":3,"last":41,"why":"purged by the app before they were read","day":"2026-12-09"}}}
```

| Name | Meaning | Rule |
|---|---|---|
| `stuck` | items the source still has that were not accepted: `{id: reason}` | try them again while the source can still change them |
| `down` | the stream stands still: since `day`, because of `why` | keep the position; remove it after the next good scan |
| `lost` | items that can no longer be read: how many in total, the last one, why, and the day | keep it. `n` must be an integer and `day` a date. If the total is not known, say so with `unknown` or `unproven` (below) |

`GET /v1/status` shows them as `stuck` and `lost` for the source, and the secretary's health check reports them. Reasons must not quote content.

### State what was read

A collector may add `observed` to the entry of a stream. It is the only input for the coverage a reader sees (`GET /v1/coverage` and the tool `sync.coverage`). It is stored with the bookmark, so it takes effect together with the records of the batch.

<!-- example: observed -->
```json
{"history":{"id":57,"stuck":{"42":"no usable time (since 2026-12-08)"},"observed":{"kind":"example.visit","tried_ms":1796810400000,"result":"read","read_ms":1796810400000,"ranges":[{"from_ms":1796724000000,"to_ms":1796810400000},{"from_ms":1796378400000,"to_ms":1796551200000}],"gaps":[{"from_ms":1796551200000,"to_ms":1796724000000,"state":"pending"},{"from_ms":1796464800000,"to_ms":1796468400000,"state":"lost"}],"reach_ms":1796378400000,"available":120,"fidelity":"partial"}}}
```

| Name | Meaning |
|---|---|
| `kind` | required. The one `kind` this stream delivers |
| `tried_ms` | required. When the last try ended, whether it succeeded or not |
| `result` | required. How it ended: `read` (everything), `partial`, `not_enabled` (switched off at the source), `no_access` (the system or the app refuses), `failed` |
| `read_ms` | when a try last ended with everything read. With `read` it equals `tried_ms`. After a failed try, keep the old value |
| `ranges` | the event times that were read completely, `from_ms` included, `to_ms` excluded. A backfill adds a range |
| `gaps` | event times that are missing: `pending` if the source still has them, `lost` if not. `n` is how many items. Leave it out if that is not known, also if only ids were counted |
| `reach_ms` | the oldest event time the source can still give |
| `available` | how many items the source itself says it has |
| `fidelity` | `full` if every declared field could be read, otherwise `partial` |

- **State only what was seen.** Leave out what the source cannot tell. It is then shown as unknown. Never derive a range from the time of the newest item, and give no `ranges` if the source is not read by event time.
- The last try may be good while an old gap is still open. Keep the gap until it is filled.
- A time in both `ranges` and `gaps` counts as missing.
- Join ranges that touch. An entry holds at most 64 ranges and 64 gaps, and only the names above. Times are integers. The batch is accepted in any case, but an `observed` that breaks these rules is shown as unknown.
- Put it directly in the entry of the stream, next to its `stuck`, `down`, and `lost`. If several streams deliver one kind, each of them states its own `observed`. A bookmark that keeps all streams in one entry states them by name (below).
- **It is not part of the position.** `streams.py` leaves a valid `observed` out when it compares positions, so a later reading at the same place is the same position. An `observed` that breaks these rules, or lies deeper in the state, still counts as part of the position: it may be the collector's own value. A collector that already uses this name for something else keeps working, and its coverage is unknown. What decides who may write is not affected: a changed `observed` is a changed entry.
- It describes the library that is read now. `streams.py` starts a new or returning library without it, and what was stated about an earlier library is not reported. Unless that library returns, a gap that was open there can no longer be filled. Only `lost` still shows it, and its times are gone.
- An entry without `observed` works as before. Its coverage is unknown.

**If the total of a loss is not known, say so:** put `"unknown": true` into `lost`, next to `n`. `n` stays an integer, because older readers need one, but it proves nothing then, not even a smallest number: it may count a whole episode as one, or ids that were never items. `streams.py` sets the mark at every change of library.

**If some of `n` may never have been items,** such as ids without a row, count them in `"unproven"` as well: an integer, 0 if every one is known to be lost. `n` is then only an upper bound. When the library changes, `streams.py` carries `unproven` over unchanged, but no key that the collector added to `lost` itself.

**Keep `unknown` and `unproven` whenever you write `lost` again.** Adding to an unknown total does not make it known.

| `lost` in the entry | Reported `lost_items` |
|---|---|
| absent, `null`, or `{}` | 0: no loss is stated here. A `lost` gap in `observed` is reported on its own |
| `n` above 0, `unknown` absent or `false`, `unproven` absent or 0 | `n`, as the collector stated it |
| `"unknown": true` or `unproven` above 0, whatever `n` is | null: nobody knows how many |
| anything else: `n` is not an integer above 0, `unknown` is not a boolean, `unproven` is not an integer from 0, `lost` is not an object | null: the statement proves no number |

**A number is what the collector stated, not a proof.** A `lost` without `unknown` and `unproven` may be older than they are, or its writer does not know them, and nothing in the entry shows that. `why` is never interpreted, even if it says that more is missing.

**If all streams share one entry**, as in the bookmark of `collectors/screenpipe.py`, `observed` holds one statement for each stream, by the same name as in `late` and `lost`:

<!-- example: observed-shared -->
```json
{"visit_id":57,"mark_id":20,"observed":{"visit_id":{"kind":"example.visit","tried_ms":1796810400000,"result":"read","read_ms":1796810400000,"ranges":[{"from_ms":1796724000000,"to_ms":1796810400000}],"gaps":[{"from_ms":1796731200000,"to_ms":1796734800000,"state":"lost"}]},"mark_id":{"kind":"example.mark","tried_ms":1796810400000,"result":"partial"}},"late":{"mark_id":{"ahead":30,"stuck":{"21":"no usable time (since 2026-12-08)"}}},"lost":{"visit_id":{"n":2,"unknown":true,"last":41,"why":"purged by the app before they were read","day":"2026-12-09"}}}
```

- Each statement is read as if its stream had an entry of its own, with the `stuck` and `down` under its name in `late` and its own `lost`. Write nothing twice. New collectors use one entry per stream.
- `observed` counts as such a map only if it holds nothing but objects and at least one is a valid statement. A broken one next to it is shown as unknown. Otherwise the coverage is unknown.
- A name in `late` or `lost` without a statement is not reported, because its `kind` is not known. If the whole source cannot be read, set `result` in every statement. A `lost` that is not a map by name makes the number unknown for every stream it does not name.
- No stream here can be called `observed`, `late`, or `lost`. Avoid `stuck` and `down`, which `GET /v1/status` reads as problems.
- An entry of `streams.py` is one stream. A map by name in it is the collector's own value: part of the position, and not reported.

The report never shows stream names, positions, item ids, or reasons.

## 7. Authorization

- Each request carries a device token. Delivery needs the `write` scope.
- Each source also needs the user's `collect` and `retain` decisions. This applies to every source that a record or `cursors` names. If one of them is refused, the whole batch is refused.
- A file upload names its source in the header `Local-Helper-Source` and needs the same two decisions.
- A `write` token can deliver records for every source the user allows and for every kind, except those that only this Mac's own programs write: the sources `secretary`, `mac:gateway`, and `local-helper`, and the kinds `gateway.turn`, `push.sent`, `ledger.erase`, and `chat.*`.
- A `write` token cannot read records, files, events, or search. It can read source names, counters, and reported problems (`/v1/status`), but only for sources its device has `access` to.
- It can read the bookmark, count, and last times of a source (`/v1/exchange`) while the source has both `collect` and `retain` and is not closed to its device. Other sources in the same request are answered as usual.
- A source is closed to a device by a `deny` for `access` that covers it, or by a withdrawn or expired `access` decision that names the source or the device. A collector does not need `access`, so having no decision closes nothing.
- A device that a source is closed to cannot replace its bookmark either: a batch with that bookmark is refused as a whole. A batch without `cursors` needs only `collect` and `retain`.
- A device token has no expiry date. It works until its device is revoked.

Permission to collect covers reading the source and delivering it. It does not include permission to analyze the data, show it, or send it anywhere ([ADR 0001](adr/0001-memory-boundary.md)). The user decides each of these separately for each source ([authorization](authorization.md)).

## 8. Live sync and backfill

Live sync continues from the bookmark. A backfill reads an older range again. Both send the same `source`, `kind`, `ext_id`, and `t_captured_ms` for an item, so an overlap stores nothing twice.

A backfill must not move the live position. There are two ways to do this with one bookmark per source:

- Send the batch without `cursors`, or with the live entry unchanged.
- If the backfill needs a position of its own, keep it as a second entry in the same bookmark, written by the same process.

A time window cannot notice an item that is synced, edited, or deleted after the overlap has passed. State the overlap in the declaration, and read the older range again when this can happen.

On the first run, items that the source had already removed are not lost. They were never within reach. State the range in the declaration.

## 9. Four situations that look alike

| | Empty scan | Deleted at the source | Unreadable | Erased by the user |
|---|---|---|---|---|
| What happened | the scan finished and found nothing new | the scan finished and an item is missing, or the source says it was deleted | the source, a part of it, or an item could not be read | the user removed it from the ledger with `local-helper erase` |
| How to tell | every read succeeded | every read succeeded, and the source declares that missing means deleted | a read failed, the listing is partial, or the source is not the one read before | the receipt counts it in `refused` |
| Send | the bookmark, no records | the item with `"gone": true` | the old position with `down`, or `stuck` for one item | the item as usual; the collector cannot know in advance |
| Bookmark | moves on | moves on | keeps its position. If only one item is unreadable, it moves on and names the item | moves on |
| Ledger | unchanged | one more version; older versions stay | unchanged | a row without content |
| Reading | unchanged | the item leaves search; its history stays readable | `/v1/status` lists the problem under `stuck` | the item is not found; its row shows `erased_by` |
| Typical mistake | sending nothing, so an idle source looks stopped | sending `gone` for items that only left the query window | sending `gone` for everything in a folder that was not mounted | sending it again under a new id |

**Empty scan.** The new `scan_ms` is the only trace of the scan:

<!-- example: empty-scan -->
```jsonl
{"local_helper_batch":1,"created_ms":1796814000000,"cursors":{"mac:example-contacts":{"cards":{"scan_ms":1796814000000,"present":{"c-1":1796806800000,"c-2":1796808600000}}}}}
```

If a complete listing has no items at all, every item in the bookmark was deleted. That is the next case, not this one.

**Deleted at the source.** `t_event_ms` is the last known event time. `payload` can be empty:

<!-- example: source-deletion -->
```jsonl
{"local_helper_batch":1,"created_ms":1796817600000,"cursors":{"mac:example-contacts":{"cards":{"scan_ms":1796817600000,"present":{"c-1":1796806800000}}}}}
{"source":"mac:example-contacts","kind":"contact","ext_id":"c-2","t_event_ms":1796808600000,"t_captured_ms":1796817600000,"gone":true,"payload":{}}
```

**Unreadable.** The whole stream could not be read, so the position stays and `down` says why:

<!-- example: unreadable -->
```jsonl
{"local_helper_batch":1,"created_ms":1796821200000,"cursors":{"mac:example-contacts":{"cards":{"scan_ms":1796817600000,"present":{"c-1":1796806800000},"down":{"day":"2026-12-09","why":"cannot list the folder: PermissionError"}}}}}
```

If only one item could not be read, the others are delivered and `stuck` names it. It stays in `present`, because it was listed and therefore exists:

<!-- example: unreadable-item -->
```jsonl
{"local_helper_batch":1,"created_ms":1796824800000,"cursors":{"mac:example-contacts":{"cards":{"scan_ms":1796824800000,"present":{"c-1":1796806800000,"c-3":1796823000000},"stuck":{"c-1":"PermissionError (since 2026-12-09)"}}}}}
{"source":"mac:example-contacts","kind":"contact","ext_id":"c-3","t_event_ms":1796823000000,"tz_offset_min":0,"t_captured_ms":1796824800000,"payload":{"name":"Cleo Example","phone":"555-0103"}}
```

Name the item even if its size and modification time are the ones from the last scan. It may have been edited before it became unreadable. The time of the last status change does not settle this either, because taking away the read permission changes it too. Whether the content changed is unknown until it can be read. If its content then turns out to be the same, it leaves `stuck` and nothing is sent.

**Erased by the user.** After an erasure that covers `c-3`, the source still has the card and the collector sends it again:

<!-- example: erased-resend -->
```jsonl
{"local_helper_batch":1,"created_ms":1796828400000,"cursors":{"mac:example-contacts":{"cards":{"scan_ms":1796828400000,"present":{"c-1":1796806800000,"c-3":1796823000000}}}}}
{"source":"mac:example-contacts","kind":"contact","ext_id":"c-3","t_event_ms":1796823000000,"tz_offset_min":0,"t_captured_ms":1796828400000,"payload":{"name":"Cleo Example","phone":"555-0103"}}
```

<!-- example: erased-receipt -->
```json
{"status":"stored","records":1,"new":0,"same":0,"refused":1}
```

## 10. Failures

After every answer below, nothing from that request is stored and the bookmark is unchanged. Decide by status and `error`; the `detail` text is for people.

| Case | Status | Body | What the collector does |
|---|---|---|---|
| no-answer | none | none | The batch may or may not have been accepted. End with an error. The next run reads the bookmark and continues. Sending the same bytes again is also safe |
| no-token | 401 | `{"detail":"缺少令牌"}` | Stop. A person has to fix the configuration |
| revoked-token | 401 | `{"detail":"令牌无效或已作废"}` | Stop. A person has to pair the device again |
| wrong-scope | 403 | `{"detail":"这个令牌没有 write 权限"}` | Stop. The token is valid but may not deliver |
| not-authorized | 403 | `{"error":"not_authorized","denied":[{"source":"mac:example","activity":"retain","party":"this-machine","reason":"denied"}]}` | End with an error. The token is valid, but the user has not allowed this source. Do not put items in `stuck`. A bookmark with `down` would be refused too. Until approval the next run finds the bookmark withheld (section 6); after it, the run continues from there |
| bookmark-changed | 409 | `{"error":"bookmark_changed","sources":["mac:example"]}` | Only for a batch with `if_cursors`. Ask for the bookmark again, then merge or stop (section 6) |
| bookmark-protected | 409 | `{"error":"bookmark_protected","sources":["mac:example-guarded"]}` | Only for a batch without `if_cursors`. Stop. Another collector protects its entry in this bookmark (section 6). Sending the batch again does not help. Keep the same source id and use a collector that sends the condition. Do not change the id to get around this: only a source that really is another one gets its own id, chosen on purpose and confirmed separately by the owner (section 3) |
| missing-file | 409 | `{"error":"missing_blobs","missing":["<sha256>"]}` | Upload the listed files, then send the same batch again |
| batch-too-large | 413 | `{"detail":"这批太大，请拆小"}` | Send fewer records per batch. One record that does not fit alone may fit later: the bookmark is in the batch too, and the limit can change. End with an error before it, or keep it in `stuck` and try it again on every run |
| no-source | 422 | `{"detail":[{"type":"missing","loc":["header","Local-Helper-Source"],"msg":"Field required"}]}` | Stop. The file upload does not name its source, whatever the size of the file. The collector has a defect or is older than the server |
| file-too-large | 413 | `{"detail":"文件太大"}` | Name the item in `stuck` |
| bad-records | 422 | `{"error":"bad_batch","detail":"第 3 行：缺少 t_event_ms","bad":[{"line":3,"error":"缺少 t_event_ms"}]}` | Move the listed records to `stuck` and send the others. Line 1 is the header, so the first record is line 2 |
| bad-header | 422 | `{"error":"bad_batch","detail":"第 1 行：批次头：cursors 必须是一个对象","bad":[{"line":1,"error":"批次头：cursors 必须是一个对象"}]}` | Stop. The collector has a defect; no record is at fault |
| unreadable-batch | 422 | `{"error":"bad_batch","detail":"压缩数据不完整：最后一帧没有读到结尾","bad":[]}` | The list is empty, so no single record is at fault. If the batch unpacks to more than the limits in section 5, send fewer records. Otherwise stop: the collector has a defect |
| wrong-fingerprint | 422 | `{"error":"hash_mismatch","expected":"<sha256>","actual":"<sha256>"}` | The bytes changed on the way. Send the request again |
| malformed-address | 422 | `{"detail":"指纹必须是 64 位小写十六进制"}` | Stop. The collector has a defect |
| server-error | 500 | `{"detail":"接口出错，原因在 data/logs/api.log"}` | End with an error. The next run continues from the bookmark |

Two answers have the status 413. Only the request that was refused tells them apart: in this repository the client names the file in `UploadError.blob`. That a record has files does not mean that one of them was too large.

Two answers have the status 403. With `error`, the user has not allowed the source. With only `detail`, the token may not write. When a batch is refused as `not_authorized`, `bookmark_changed`, or `bookmark_protected`, the files it references are removed too, unless a stored record uses them. Before the next delivery, ask again which files are missing.

`bad` lists at most 100 lines. After removing them, send the rest and repeat until the batch is accepted. One bad item never blocks the others, and never disappears: it stays in `stuck` until it is accepted, or moves to `lost` when the source no longer has it.

Never skip these silently: a refused record, an unreadable item, a line that cannot be parsed, a gap in the ids after a purge, a source that was replaced, and an item too large to send.

## 11. Erasure

Only the user erases data ([erasure guide](删除.md)). A collector neither triggers an erasure nor works around one.

- An erased row keeps its number, times, `source`, `kind`, and `ext_id`. Its content is gone. The bookmark is not changed by an erasure. This is why neither `ext_id` nor the bookmark may hold content.
- An erasure of a time range stays in force. An item that matches its conditions and whose `t_event_ms` lies in the range is erased again on arrival, whatever its `ext_id`, and counted in `refused`.
- An erasure of a whole errand is by identity. Every later record under that identity is refused, whatever its time.
- `refused` is a success. The batch was accepted and the bookmark moved on. Do not put the item in `stuck` and do not retry it. An overlapping window may contain it again; it stays erased.
- A version whose `t_event_ms` lies outside the range is accepted. If the source changes an item's time, its new version can be readable again.

## 12. Where each rule is checked

Tests without a file name are in `tests/test_collector_contract.py`.

| Rule | Test |
|---|---|
| The JSON on this page | `test_every_json_block_is_run`, `test_four_situations`, `test_reported_problems_are_shown` |
| Declaration (2) | `test_examples_declare_their_source` |
| Source names (2) | `test_identity` |
| Identity (3) | `test_identity`, `test_snapshot_a_file_without_an_identity_stops_the_run` |
| Library, device, and account (3) | `tests/test_stream_identity.py::test_a_new_library_with_the_same_ids_overwrites_nothing`, `tests/test_stream_identity.py::test_replay_adds_no_version`, `tests/test_stream_identity.py::test_an_unknown_library_moves_nothing`, `tests/test_stream_identity.py::test_ids_that_may_have_been_reused_stop_only_their_stream`, `tests/test_stream_identity.py::test_another_account_does_not_inherit_the_position`, `tests/test_stream_identity.py::test_another_device_waits_until_the_first_one_has_stopped`, `tests/test_stream_identity.py::test_a_library_that_returns_is_checked_at_the_position_it_was_left_at`, `tests/test_stream_identity.py::test_an_interrupted_replay_is_still_checked_at_the_old_position`, `tests/test_stream_identity.py::test_a_library_that_is_left_again_before_its_replay_caught_up`, `tests/test_stream_identity.py::test_a_page_that_ends_at_the_old_position_proves_that_the_replay_is_there`, `tests/test_stream_identity.py::test_two_streams_with_one_kind_and_the_same_numbers` |
| A library counts only when it was read (3, 9) | `tests/test_stream_identity.py::test_a_library_counts_only_when_it_was_read`, `tests/test_stream_identity.py::test_an_unreadable_source_leaves_the_entry_of_another_device_alone`, `tests/test_apple_notes.py::test_a_store_that_cannot_be_read_takes_over_no_library`, `tests/test_apple_notes.py::test_a_library_that_was_read_counts_although_its_notes_wait` |
| Text and integers only (3) | `tests/test_stream_identity.py::test_only_text_or_an_integer_is_an_id`, `tests/test_stream_identity.py::test_only_text_names_a_source_a_stream_an_account_or_a_library`, `tests/test_stream_identity.py::test_a_key_that_is_not_text_is_not_saved`, `tests/test_stream_identity.py::test_the_callers_decimal_context_changes_no_position`, and the tests of the same names in `tests/test_stream_identity_ledger.py` |
| The owner's last answer (3) | `tests/test_stream_identity.py::test_the_owner_chooses_another_writer_before_the_batch_leaves`, `tests/test_stream_identity.py::test_the_active_writer_leaves_a_transfer_to_the_one_it_is_for`, `tests/test_stream_identity.py::test_a_new_stream_is_not_admitted_on_a_proof_that_is_gone`, and the tests of the same names in `tests/test_stream_identity_ledger.py` |
| The source id of the mail collector (2) | `tests/test_stream_identity.py::test_a_renamed_mail_account_keeps_its_source`, `tests/test_stream_identity.py::test_a_mail_installation_that_never_set_its_id_names_it_once`, `tests/test_stream_identity.py::test_the_import_id_is_named_as_well`, `tests/test_mail_collector.py::test_a_renamed_account_keeps_its_source` |
| Confirmation and a kept source id (3) | `tests/test_stream_identity.py::test_two_questions_need_two_answers`, `tests/test_stream_identity.py::test_a_token_cannot_confirm`, `tests/test_stream_identity.py::test_which_limits_do_not_reach_a_new_id`, `tests/test_stream_identity.py::test_which_closed_sources_are_named`, `tests/test_stream_identity_ledger.py::test_a_new_id_does_not_reopen_a_closed_source`, `tests/test_stream_identity_ledger.py::test_a_known_erasure_holds_for_a_new_library_and_a_new_id_waits`, `tests/test_stream_identity_ledger.py::test_what_the_command_refuses` |
| Time (4) | `test_time`, `test_window_offsets_and_the_repeated_hour` |
| Fields and limits (5) | `tests/test_batch_checks.py::test_one_bad_record_stores_nothing_and_is_named`, `tests/test_batch_checks.py::test_unpacked_at_most_four_times_the_limit`, `tests/test_batch_checks.py::test_as_many_lines_as_allowed` |
| Versions (5) | `tests/test_versions.py::test_rules`, `test_backfill_keeps_the_live_position_and_the_current_version` |
| A position in changed data (6) | `test_append_a_changed_file_is_read_again_although_the_last_line_is_where_it_was`, `test_append_replaced_during_a_run`, `test_append_the_fingerprint_needs_the_token`, `test_snapshot_a_change_that_keeps_size_and_time`, `test_snapshot_the_fingerprint_needs_the_token` |
| Bookmark (6) | `test_bookmark`, `test_reported_problems_are_shown`, `test_lost_needs_a_number_and_a_day` |
| What was read (6) | `test_observed`, `test_observed_in_a_shared_entry`, `tests/test_coverage.py::test_streams_that_share_one_entry`, `tests/test_coverage.py::test_what_is_no_group_states_nothing`, `tests/test_coverage.py::test_an_entry_of_streams_py_is_one_stream`, `tests/test_coverage.py::test_the_example_on_the_page`, `tests/test_coverage.py::test_what_breaks_the_rules_is_unknown`, `tests/test_coverage.py::test_a_loss_that_is_not_counted_is_unknown`, `tests/test_coverage.py::test_a_mark_that_is_no_boolean_proves_no_number`, `tests/test_coverage.py::test_an_unproven_count_that_is_not_zero_proves_no_number`, `tests/test_coverage.py::test_a_new_library_keeps_what_was_unproven`, `tests/test_coverage.py::test_an_unknown_total_stays_unknown_only_while_the_mark_is_kept`, `tests/test_coverage.py::test_a_library_that_was_left_says_nothing`, `tests/test_coverage.py::test_a_stream_or_a_mailbox_may_have_any_name`, `tests/test_coverage.py::test_a_statement_is_not_part_of_the_position`, `tests/test_coverage.py::test_what_a_collector_keeps_under_that_name_stays_a_position`, `tests/test_coverage.py::test_a_heartbeat_of_another_writer_is_still_noticed` |
| Conditional bookmark (6) | `test_a_conditional_bookmark`, `tests/test_stream_identity.py::test_two_streams_of_one_token_interleave`, `tests/test_stream_identity.py::test_a_change_of_type_is_a_change`, `tests/test_stream_identity.py::test_an_entry_that_is_null_is_not_one_that_is_absent`, `tests/test_stream_identity.py::test_an_older_server_stops_only_these_streams`, `tests/test_stream_identity_ledger.py::test_a_refused_batch_leaves_nothing`, `tests/test_stream_identity_ledger.py::test_writers_that_wait_for_the_ledger_together`, `tests/test_stream_identity_ledger.py::test_a_failed_transaction_can_be_repeated`, `tests/test_stream_identity_ledger.py::test_the_condition_does_not_replace_the_permission` |
| Protected entry and reset (6) | `test_a_conditional_bookmark`, `tests/test_stream_identity.py::test_a_protected_stream_is_not_replaced_without_a_condition`, `tests/test_stream_identity.py::test_an_unused_answer_is_not_replaced_without_a_condition`, `tests/test_stream_identity_ledger.py::test_a_protected_stream_is_not_replaced_without_a_condition` |
| Withheld bookmark (6, 7) | `test_a_withheld_bookmark`, `test_every_example_stops_at_a_withheld_bookmark_and_continues_there`, `test_every_example_stops_when_the_source_is_closed_during_a_run`, `tests/test_authorization.py::test_explicit_revocation_stops_source_delivery`, `tests/test_authorization.py::test_one_withheld_bookmark_among_others`, `tests/test_authorization.py::test_when_a_source_is_closed_to_its_collector`, `tests/test_authorization.py::test_lifting_a_general_refusal_lets_collectors_continue` |
| Authorization (7) | `test_what_a_write_token_can_do`, `tests/test_authorization.py::test_no_durable_copy_when_collection_or_retention_is_withdrawn`, `tests/test_authorization.py::test_one_refused_source_refuses_the_whole_batch`, `tests/test_authorization.py::test_a_file_must_say_whose_it_is` |
| Backfill (8) | `test_backfill_keeps_the_live_position_and_the_current_version`, `test_window_backfill` |
| Four situations (9) | `test_four_situations`, `test_snapshot_failed_scan_is_not_a_deletion`, `test_snapshot_a_locked_card_may_have_changed` |
| Failures (10) | `tests/test_delivery.py::test_only_the_refused_file_or_a_listed_record_is_a_reason_to_go_on_without_an_item`, `tests/test_session_replay.py::test_a_line_that_fits_in_no_batch_waits_for_the_server_and_is_not_passed`, `test_failure_table`, `test_every_example_sets_one_refused_item_aside`, `test_every_example_stops_when_the_whole_batch_is_refused`, `test_no_answer_at_all`, `test_interrupted_at_every_batch`, `test_killed_before_the_answer`, `tests/test_authorization.py::test_a_file_uploaded_before_the_refusal_goes_with_it` |
| Erasure (11) | `test_erased_items_stay_erased`, `tests/test_erase.py::test_only_versions_inside_the_window` |
| Increasing ids | `test_ids_gaps_a_bad_row_and_a_purge`, `test_ids_too_large_is_set_aside`, `test_ids_started_again_stops`, `test_ids_unreadable_library` |
| Time window | `test_window_overlap_edits_and_late_items`, `test_window_a_bad_item_and_a_bad_answer` |
| Snapshot | `test_snapshot_add_change_delete_return`, `test_snapshot_sends_only_other_content`, `test_snapshot_interrupted_before_a_repaired_card`, `test_snapshot_interrupted_between_changed_cards` |
| Growing file | `test_append_sends_only_the_added_lines`, `test_append_half_a_line_and_a_line_that_cannot_be_read`, `test_append_a_file_without_one_readable_line`, `test_append_rotation_truncation_and_replacement`, `test_append_rotated_by_copying`, `test_append_interrupted_after_a_change`, `test_append_an_error_after_a_rotation_counts_nothing_twice`, `test_append_two_files_and_a_missing_one`, `test_append_read_error_in_the_middle_keeps_the_position` |
| Limits (13) | `tests/test_stream_identity.py::test_limit_a_reset_ends_the_protection`, `tests/test_stream_identity.py::test_limit_a_mail_source_changed_on_purpose`, `test_four_situations`, `test_lost_needs_a_number_and_a_day`, `test_ids_a_library_that_looks_the_same`, `test_bookmark`, `test_what_a_write_token_can_do`, `test_erased_items_stay_erased` |

## 13. What the current contract cannot express

| Limit | Story |
|---|---|
| A report with `down` updates `last_received` like a good scan does. Only `observed` (section 6) shows when the source was last read successfully and which times were read. No collector in this repository states it yet, so their coverage is unknown | [#29](https://github.com/shabi640/local-helper/issues/29) |
| `GET /v1/status` and the health check show only the `n` of a `lost`, not `unknown` or `unproven` (section 6), so there it reads like the whole number. The health check does not announce a loss with `n` 0 | none yet |
| A `lost` without `unknown` and `unproven` cannot show whether its `n` is exact, and coverage reports that `n` (section 6). In this repository `streams.py` sets `unknown` at a change of library, and `append_only.py` when a file was replaced, where it counts everything unknown as one. What stays when another loss is counted depends on the writer. `lose` in `collectors/delivery.py` keeps `unknown` and adds the caller's `unproven` to the earlier one. If no loss was stated before, it also writes an `unproven` of 0: every one is known to be lost. An earlier `lost` without `unproven` gets no 0, because nothing shows that its `n` was exact. `append_only.py` keeps `unknown` but not `unproven`. `collectors/drain.py`, `collectors/git_history.py`, `monotonic_ids.py`, `time_window.py`, and `snapshot.py` keep neither, so a total that was unknown or only an upper bound then reads as a number. `collectors/drain.py` and `monotonic_ids.py` also count the ids of rows that were removed unread, including ids that were never used, without `unproven` | [#29](https://github.com/shabi640/local-helper/issues/29) |
| No field names the library an id belongs to. Unless `ext_id` names it (section 3), a replacement goes unnoticed if its ids continue past the bookmark and the row at the bookmark looks the same or is missing. Its rows up to the bookmark are then never read | [#27](https://github.com/shabi640/local-helper/issues/27) |
| The protection is written in the bookmark. An entry without `conditional`, or one that was reset, can be overwritten by any writer without a condition. A writer that does send the condition can replace every entry of the source, so it has to follow section 6 itself | [#27](https://github.com/shabi640/local-helper/issues/27) |
| After a reset, or if a library mark is not unique, ids that were used again cannot be noticed: the earlier position is gone, and the server does not compare content | [#27](https://github.com/shabi640/local-helper/issues/27) |
| An erasure limited to a source does not follow the data to another source id. `streams.py` asks before it starts a new one, and the mail collector does not invent one, but the server accepts any new id from a collector that does not ask, and from a mail collector whose `MAIL_SOURCE` was changed on purpose | [#27](https://github.com/shabi640/local-helper/issues/27), [#32](https://github.com/shabi640/local-helper/issues/32) |
| A token is not tied to a source. Any `write` token can deliver for every source the user allows, and can read and set its bookmark unless the source is closed to its device, whichever device wrote it. If the user allows `*`, that includes the bookmarks of the three sources that belong to this Mac's own programs ([limits](authorization.md#limits)) | none yet |
| `refused` is a count and does not name the records. Each new delivery of an item in an erased range adds an erased row and an erasure entry to the ledger, so an overlapping window repeats this on every run | [#35](https://github.com/shabi640/local-helper/issues/35) |
