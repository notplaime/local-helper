# Lineage: what an output was made from

`local_helper/lineage.py` answers three questions. It only reads, and it calls no model.

| Call | Answer |
|---|---|
| `trace(conn, docs)` | for each document: the record versions it was made from, and by which program, prompt, and model |
| `pieces(conn, docs)` | its rows in full text, vectors, and events: which characters each one holds, and where they came from |
| `affected(conn, seqs)` | the outputs made from these record versions, and separately those that cannot be ruled out |

A document is named as in search results: `(source_id, kind, ext_id)`. A record version is `records.seq`. A version never changes, so its number also fixes its content.

Three things look alike and are not the same:

| | What it says | Used as |
|---|---|---|
| A record version | this content was read | an input |
| The record that an index row names | which record to open for this row | an input, except for a day |
| A citation, such as `f1「ZHANG」` in an errand | this line was quoted, but not always from which version | the version it names, or the one that was given to the model, otherwise a gap |

A day's rows name the record its first hour begins with. If that hour failed, none of its text went into the day. So the inputs of a day come from its `inputs` alone.

Nothing calls this module yet. No route, tool, or command returns a lineage.

## Where the answer comes from

| Output | Evidence |
|---|---|
| Screen segment | `screen_segments.frame_seqs` |
| Screen description | `screen_descriptions.inputs`: the frames, the image files, the video records they came from, and earlier frames that text was left out for |
| Hour or day summary | `screen_summaries.inputs`: everything behind the text the model was given, down to frames, memos, recordings, and video records |
| Transcript | `voice_transcripts.record_seq` and `audio_sha256` |
| Errand document | the records it is written from again, and the remembered lines those records say they used: `memory_reads` and `cites` |
| Remembered fact, habit, reminder, message from the assistant | the sources in its record (`seen`) |
| Everything else in full text, vectors, or events | the record its row names |

`inputs` is new (`sql/037`). It is written in the same statement as the text.

**When a number in a row counts.** Any row can be damaged, and a number in it can be that of any record. It is an input only if the program can have written it there. This is one rule for every table, and the ledger decides:

| Row | The record has to be |
|---|---|
| Transcript | a version of the memo it is named after |
| Row in an index | a version of the record it is named after, or for a derived text, one it is named by: the first frame, the memo, a record of the errand, a frame or memo of the hour |
| Segment, description | for each number in `frame_seqs`: a frame of the same source, all within one ten minutes and in order of time, and the first gives the row its name |

A column that is not a flat list of positive numbers names no record at all, for example `{5,NULL}` or `{{5,6}}`, which `bigint[]` can hold. `describe.flat()` checks this before anything is sorted or looked up.

If one number does not fit, none of the row's numbers is an input, and there is a `not_recorded` gap. It stands for what the row can have been made from: any version of the memo or record of that name, or any frame of the segment's time. If the frames fit but do not reach from the start of the row to its end, they are inputs, and the same gap says that others are missing.

Whoever sees such a row sees every record it can name, because they have the same source. So the answer is the same for every caller, and does not tell whether a wrong number belongs to a hidden record or to none.

**What an hour is given.** A text goes into the prompt of an hour only if its row holds together, and the same check decides whether what it was made from counts:

| Text | The hour is given it when | Otherwise |
|---|---|---|
| Description | it has a `what` (`summary._described`), as for the index and for its own lineage | none of its text is given. If `details` are left without a `what`, that is a gap like a description without usable `inputs`. One that only failed is no gap |
| Transcript | its source, name, and time are those of the record that `record_seq` names, and that record is a memo (`voice.MATCH`). `secretary/memos.py` has the same rule | it is not given, and the gap can stand for any record of that hour. An hour with nothing else is not written |

A description with a `what` and without usable `inputs` is still given, as before: most were written before `sql/037`. The hour then has the gap. A day takes over the gaps of its hours.

**When `inputs` counts.** `describe.recorded()` checks the row by itself, then `describe.possible()` compares it with the ledger. Both are used by `trace()`, `pieces()`, and `affected()`, and when an hour or day is written from earlier texts. For the row by itself, all of these must hold:

- It has the shape that `describe.Stored` declares: every field, no other field, and entries of the right types. A record number is from 1 to 2⁶³ − 1. A part of a text begins at 0 or later and has at least one character.
- Its time is the time of the row's text.
- It does not contradict itself. Every record named in `files`, `cut`, `left_out`, or `memo_prompt` is in `seqs`, and every image's file is in `files`. Every memo in `memo_prompt` has exactly one recording in `files`: its text is the transcript of that recording. `seqs`, `files`, `cut`, and `gaps` are exactly as `describe.inputs()` writes them: sorted, nothing twice, and at most one entry in `cut` for each record. Two entries for one record say different things, and neither is chosen. An image that is not from a video has position 0.
- It does not contradict its row. The frames of a description and the first record of an hour are in `seqs`, and the images are those in `image_seqs`. Each image is of one of the description's own frames in `frame_seqs`. A description has no `gaps`: it is written from records, not from another text. A summary has no images.

`inputs` holds only numbers. The place of a number says what the record has to be, and the ledger has to say the same:

| Place | Description | Hour | Day |
|---|---|---|---|
| in `memo_prompt` | nothing | a memo | nothing |
| the video of an image | a video record | no images | no images |
| any other with a file in `files` | a frame | a frame or a video record | a frame, a video record, or a memo |
| any other without one | a frame | a frame | a frame |
| in `left_out` | nothing | a frame | nothing |
| in `cut` | a frame | a frame or a memo | a frame or a memo |

So a memo or a video record always comes with its file, an hour names every memo next to its prompt, and a mail is never an input. If `files` does not name the file, it makes no difference whether the ledger still has it. Two more things are compared:

- **Time.** A memo began in the time the text is about. A frame is from that time, from the hour before it (its text was shown already), or from the ten minutes after it (its segment went on). The time of a video record is not compared: its collector writes it, and it need not cover every frame. For the same reason `affected()` does not look for a video record at its own time, but at the time of each frame that its `payload.frames` lists. If that list is gone or names no frame in the ledger, any time is possible.
- **Source.** All records of a description have one source. A video record is only used for the picture of a frame, so a frame of the same source is there as well.

A record that this caller cannot see, or that does not exist, is not compared. It leaves a `hidden` gap, as everywhere else.

Otherwise all of `inputs` counts as unknown (`not_recorded`), and so does the part it played in an hour or day written from it later. Other documents in the same call are not affected. The missing record is not filled in: if one is missing, others can be too.

**Memos.** An hour written with memos keeps `memo_prompt`: the version of the prompt for memos, together with the numbers of the memos it was given. So the record cannot say that a memo was used without saying which one. `trace()` shows only the version.

An empty `seqs` can be right for a day. If all its hours failed and no frames were counted, no text of a record went in.

**Errands.** A step notes which versions of a remembered line the model was given (`memory_reads`), and quotes the lines it used (`cites`). `errand.recalled()` reads both from the records that are in the document now.

- A version that was given is an input, and so is everything that version came from.
- A citation with `created_ms` and `changed_ms` names one version. The line and both times have to fit it. If no earlier version fits, there is a `lost` gap. If a time is missing or is not a whole number, there is an `unclear` gap. Another version with the same line is not taken instead.
- A citation without times stands for the version in `memory_reads` that has this line. If there is none and several earlier versions have the line, none of them is listed. There is a `version` gap for each record that only some of them would bring in. What they all share is listed.
- A citation that does not fit takes nothing away from what `memory_reads` or another citation shows.
- `basis` says what a box was filled from, and so what `cites` has to hold:

| `basis` | `cites` |
|---|---|
| `about_me`, `habit` | one remembered line for each id in `source`, and no other: `source` is a list of ids, at least one, and `numbered()` in `errand/gate.py` writes one citation for each. A record cited by its number does not stand in for a line |
| `found`, in older steps | at least one, and each names a record |
| `said`, `page`, `guess`, or none | no record has to be named. His words or the page can be quoted. A guess that mentions an id is not searched for it |

- If `cites` does not hold that, there is an `unclear` gap. What is named still counts. The ids in `source` are only compared, never looked up: they do not say which version was used.
- A record without the field `cites` cites nothing, as when a page was opened or a box was denied. If the field is there and is not a list, there is an `unclear` gap.
- `cites` can also name a record by its number, as steps did before `memory_reads`. That record is an input if its number is lower than that of the step. A step cannot have found itself or a later record, even when another step of the errand is later still. Such a number, or one that is not a number, is not listed and leaves an `unclear` gap.
- A citation with a line and a number names one version. If the version of that number does not have that line, neither counts, and there is a `lost` gap.
- What a cited number brings with it depends on the record:

| The number is that of | What else counts |
|---|---|
| a remembered fact, habit, reminder, or message from the assistant | everything that version came from, by the same proof as for a remembered line |
| the same, but erased | an `erased` gap: what it came from is gone with it |
| any other record the assistant wrote | an `unclear` gap: it does not say what it came from. `consent.found_in` has the same rule |
| a record of an errand | a `used` gap: the number stands for the whole errand document, which is not followed further |
| a frame or a memo | a `used` gap for frames, memos, and videos within about a day: segments, descriptions, transcripts, hours, and days are found by this number too |
| anything else, such as a mail, a note, or something he said | nothing: the record is all there is |
| no record this caller can see | a `hidden` gap that can stand for any earlier record. It is the same for a hidden record and for none |
- If a record of the errand does not note what was read, or had tools without limits, the document has an `unclear` gap. `consent.errand_sources` applies the same rule before anything is sent out. It does not look at the times in a citation: it counts every earlier version with the same line. It does not look at a record number in a citation either: steps that have one do not note what was read, so they are unclear there too. And it does not compare `cites` with `basis` and `source`, see [Limits](#limits).

**What the assistant kept.** All of `seen` counts, or none of it. It counts when:

- It has the shape that `consent.pack()` writes. Some old messages have `[]` there.
- Its numbers and times can be looked up and added to: a record number of 64 bits, a turn of 32 bits, a time with a zone that is not within days of the year 1 or the end of 9999. This is checked before any query.
- Everything in `used` fits the record it names. An entry gives a kind, a number, and a time, and the three have to describe one record that is older than the memory. If one is wrong, nobody can tell which.

Otherwise the memory has one `unclear` gap and no inputs, so `affected()` lists it under `unresolved` for every earlier record. Other documents in the same call are not affected.

A memory that used another memory also lists everything that one came from, with its marks: `consent.recalled()` and `consent.given()` write both. If something is missing, what is listed still counts, and the `unclear` gap says that it is not all. The missing source is not filled in, because more can be missing. Each memory is compared with those it names itself, by number or by name. In a chain, it names all of them, so this is enough and nothing is followed further. It does not matter when each source was used, and a memory can list more than the one it used.

A kind in `used` is often not the kind of the record. The number is the one that the index row has:

| Used | Record it names | Time |
|---|---|---|
| Screen segment, description | its first frame | that of the frame |
| Hour, day | a frame or a memo of that time, or no number | the start of the hour or the day |
| Transcript | the memo | that of the memo |
| Errand document | a record written into it | that of the errand's first record |
| Calendar entry | the entry | its own, or midnight where the reader is |
| Remembered line | the line | its own, also as milliseconds |
| Anything else | a record of that kind | its own |

A name can also have no record: a memo, a turn, an errand, a line he typed. The record can still be on its way, so this is not a contradiction. Any record of that kind is then possible.

**Characters.** `spans` are positions in the frame's original text, or in a memo's transcript. No `spans` means all of the text was used. An empty `spans` means none of it was: only the time and window counted, or the frame is the reason a repeated line was left out. Parts can overlap: a day combines its hours, and two hours can have been given different parts of one memo.

**Where a piece lies.** `Piece.span` counts characters of the text that the index was given: the title, a line break, and the body, or only the body if there is no title. The two indexes count from different places:

| Row | Position in |
|---|---|
| `search_docs` | that text as it is |
| `chunks` | that text without the white space at both ends. `vectors.split_chunks` strips it before it cuts |

For a note with the text `"\n  abc"`, the row in `search_docs` has the span (0, 6). Its chunk is `abc` with the span (0, 3), which is `text.strip()[0:3]`, not `text[0:3]`. The offset is not stored, so to find a chunk in the original text, add the length of the white space that the text begins with.

**Files.** A file counts as evidence only while the record it was read from still lists it. That is checked in the ledger, not on the disk.

**Rows in an index.** A row of a remembered fact has the sources of the version it holds, even if a newer version came from somewhere else. A row of a segment, description, summary, transcript, or errand has the document's sources only when its text matches and its index has nothing left to read there. Otherwise it has a `stale` gap and lists only the record it names, or for a day, none.

## When something is not known

The lineage then has a gap. It never just lists fewer inputs.

- `complete` is false, and `within(sources)` is false for every set of sources. So a gap cannot be used to grant access.
- A gap says what it can stand for: kinds, a source, a record, a time. `affected()` lists the output under `unresolved` when a changed record fits.

| Gap | Meaning |
|---|---|
| `not_recorded` | the text, or a text it was written from, has no usable `inputs`: never recorded, left from an earlier text, incomplete, of another shape, or contradictory. Or its row names a record that it cannot have been made from |
| `file` | a file that was read is no longer attached to the record it was read from |
| `used` | a memory names a segment, a summary, or an errand, not every record behind it. Or an errand cites a number that can stand for such a text |
| `version` | the record is known, but not which version was read, or whether it was read at all. Without a record in the gap, only the kind is known |
| `unclear` | the assistant noted that it could not tell, or what it noted cannot be read, contradicts the ledger, or leaves out what a memory it used came from. Or an errand does not cite the lines it says it used |
| `lost` | a source was erased, or an errand names a version or a line that is not in the ledger, or a line together with the times of another version |
| `stale` | an index row that is not known to hold the document as it is now |
| `hidden` | an input this caller cannot see, or that does not exist. With a scope, the answer is the same for both |
| `erased` | the content of an input was erased |
| `no_output` | there is no such document for this caller |

## After a change

```python
old = lineage.earlier(conn, [new_seq])     # the versions the new one came after
hit = lineage.affected(conn, old)
```

- `made_from` is exact: each of these used one of the versions. That a day's row in an index names a version is not enough. If the row is stale, the day is in `unresolved`.
- `made_from` lists outputs, not the record that changed. A mail is listed as well when an index has a row of that version, because the row is an output. A row that names a record of another name does not count. A remembered line has no row, so only what used it is listed.
- `unresolved` lists the others that could have, with the gaps that leave it open.
- `behind` names projectors that still have something to process. Their rows can hold older text.
- `settled` is true when `unresolved` and `behind` are both empty. Only then is `made_from` the whole answer.

## Permissions

Lineage decides no permission. Inside `authorization.enter` it sees only what that caller may see ([authorization](authorization.md)). A record out of sight is answered like one that does not exist.

A `hidden` gap gives no number, name, source, time, or count. A memory that used an hour or a day names it only if the caller may see every source with a screen frame or memo in that time, the rule that already decides whether a summary is shown. Otherwise the gap can stand for any record, so `affected()` lists the memory under `unresolved` instead of dropping it.

An errand that used a remembered line gets the same `hidden` gap for a caller who may not see what the assistant remembers. The line itself can have come from a record that caller does see.

A contradiction is only reported to a caller who can see the record. For anyone else the memory has the same `hidden` gap as for any record out of sight, because more would tell that the record exists. It is not complete, but `affected()` does not list it for a record that this caller does see. Only a call without a scope finds every contradiction.

A number that is not older than the memory is the exception. It is wrong whether or not there is such a record, so every caller gets `unclear`.

`within()` compares names of sources. It does not say whether those sources are permitted now.

## Limits

- Summaries and descriptions written before the upgrade stay unknown until they are written again. The upgrade rewrites none of them.
- The check of `inputs` finds contradictions, not every omission. If a record or file is missing and no other field or column checked above names it, the lineage looks complete. A day has no `memo_prompt`, so a memo missing from its `seqs`, `files`, and `cut` alike is not noticed.
- A wrong number passes if that record could have been an input in the same place: another frame or memo of the same time, an older version of the same one, or another video record of the same source. So does a part beyond the end of the text. If there is no such record, the answer has a `hidden` gap.
- A day does not say which of its files are memos, so a memo there is only held to the time of the day.
- The same holds for the other rows: another frame between the first and the last of a segment passes, and so does an older version of the right memo or record. A message from the screen is named by its words, so its row in an index is only held to the kind and the source, and if the number is wrong, `affected()` does not find it from the right message.
- What a memory lists is compared with the memories it used, not with an errand it used. If it leaves out a line that the errand was given, its `used` gap stands only for the records of the errand. It is not complete either way.
- `consent.errand_sources` does not notice that a citation is missing. If a step lists `f1` in `source`, and neither `cites` nor `memory_reads` names it, the lineage has an `unclear` gap, and that function still returns the errand as one with known sources. The gate writes no such step.
- A number in a citation does not say whether the frame itself or a text found by it was read. So an errand that cites a frame or a memo by number is never complete.
- An hour written next to a damaged row in `screen_segments` keeps the first frame of that segment, by which it was found, and says that others of its time are missing. It only notices a column that is no list of numbers. If the list can be read but has lost a frame, the segment's own lineage has a gap and the hour does not.
- If a memory that was used has been erased, there is nothing left to compare. The one that used it has an `erased` gap, and what it lists is taken as it is.
- A text from before `sql/037` is in `unresolved` for a video record that holds a frame of its time, also when its picture came from another file. For a video record that was erased, or has no list of frames, every such text of any time is listed: descriptions of the same source, and all hours and days.
- A later version that adds a field to `inputs` has to add it to `describe.Stored`. Until then its rows count as unknown.
- A day written before one of its hours was damaged keeps its own `inputs`, and they still count.
- A gap in one step of an errand can stand for any record before the errand's last one. `affected()` can then list the errand under `unresolved` for a record that is later than that step.
- A record that arrives later is not an input of what was written before it. The projectors notice that a summary is out of date by its `basis`, as before.
- `inputs` describes the run that wrote the text. A rebuild can record other inputs, for example an earlier frame that had not arrived the first time.
- A changed earlier frame makes `affected()` list a description, but no projector writes that description again because of it.
- When a prompt was too long and only listed the longest segments, the frames of the others are still inputs. They are listed in `left_out`.
- When Screenpipe's video file is replaced after an erase, descriptions of its other frames get a `file` gap: the file they were written from is gone.
- `affected()` looks at everything the assistant remembered, and at every errand, after the oldest version asked about, so asking about a very old record takes longer. Errands from before `memory_reads` are then all in `unresolved`.
- An errand document does not list the web pages that were saved with the errand, only the quotes its steps took from them.
- A stale row is looked for only where it can change the answer for a day. For other documents, `behind` says that a row can hold older text.
- For each changed frame, memo, or video record, `affected()` traces every summary within about a day of it, usable `inputs` or not, and every segment and description near it. Asking about records from many days at once reads many of them. So does asking about a video record whose frames are not known.

## Going back

**Do not run the program from before `sql/037` on the upgraded database.** The migration rebuilds no table and changes no view or projector version, but this combination is not supported.

**Why reads fail.** The tables now have `inputs`, the views in `public_visible` do not. The older summary code reads with `SELECT *`. When one connection runs the same prepared query first on the table and then, inside `authorization.enter`, on the view, PostgreSQL refuses it: `cached plan must not change result type`. The current code names its columns.

This was reproduced on PostgreSQL 18 with synthetic data, the actual older summary module, and `prepare_threshold=0`: `_HOURS_OF` failed on going from full to scoped reads. The current code passes the same control. The control does not cover other queries of the older program. By default psycopg prepares a query only after several runs, so a short trial without the error proves nothing.

An older process that is still running when the migration is applied is the same combination. Stop every service before `local-helper migrate`, and start only the current version afterwards. The older program does not notice a newer migration, so nothing stops it from starting.

**What is known about older writes.** Only this is tested: a row that got a new text and a new time but kept its old `inputs` counts as unknown. The test makes that change in SQL and does not run the older program. `describe.recorded()` compares the row's time with the one inside `inputs`. It treats a row without `inputs` the same way, and `trace()` reports both as `not_recorded`. This keeps old evidence from being taken for the new text. It does not make the older program safe to run.

**Planning a return.** There is no automatic downgrade. Dropping the columns is not a way back.

1. Stop all services and collectors. Keep the upgraded database and files unchanged.
2. The operator picks a complete backup from before the upgrade, and reviews what was recorded, erased, or withdrawn since. None of that is in the backup.
3. Restore it, database and files together, into a separate empty environment with the older version. Follow [After restoring a backup](authorization.md#after-restoring-a-backup) before starting any service.
4. The operator checks the result and decides whether to switch. Without such a backup, stay on the current version.

## Check it

```bash
python -m pytest --noconftest -q tests/test_lineage.py        # no database
python -m pytest -q tests/test_lineage_archive.py             # the isolated test database
```

The second file needs the database from the [offline verification guide](../README.md#offline-verification). Both use synthetic data and fake models only.
