"""What a backup reads from PostgreSQL itself (Refs #22): the views, functions and triggers of migration 036, the dictionary's copy,
and which lines of an erased batch may survive.

Only on the disposable test database of testdb.py. Whatever a test changes in tables and views happens in one transaction that is
rolled back: testdb.fresh compares only the schema public, so a changed public_visible would stay for the tests after it.
The rows of the batch test are made by the real ingest and the real erase, in the environment of conftest.py, which empties them.
test_backup.py holds the same rules without a database.
"""

from __future__ import annotations

import io
import json
import os
import re
import shutil
import subprocess
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import pytest
import testdb
from conftest import ms
from psycopg.rows import dict_row
from test_erase_sealed import put, wipe
from testdb import DSN

from local_helper import authorization, backup, erase, handfile, ingest

STOP = "CREATE TRIGGER permissions_append_only BEFORE {when} ON permissions FOR EACH STATEMENT {only} EXECUTE FUNCTION decisions_append_only()"
DROP = "DROP TRIGGER permissions_append_only ON permissions"
GONE, EXTRA, ALTERED = "MISSING_INVENTORY_VIEW", "UNKNOWN_INVENTORY_VIEW", "AUTHORIZATION_GUARD_MISMATCH"


def captured(*changes: str) -> backup.DatabaseSnapshot:
    """What the provider reads after these statements, which are then undone."""
    with psycopg.connect(DSN, row_factory=dict_row) as conn, conn.transaction(force_rollback=True):
        for statement in changes:
            conn.execute(statement)
        return backup.PostgresSnapshotProvider(DSN)._read_snapshot(conn, datetime.now(timezone.utc))


class Desk:
    """An empty archive, five hand-edited files and a destination. The database is the only real thing here."""

    def __init__(self, root: Path):
        self.root, self.dest = root, root / "destination"
        for folder in ("archive", "docs", "repo", "destination"):
            (root / folder).mkdir()
        self.files = {slot: root / "docs" / f"{slot}.md" for slot, _, _ in backup.HANDFILE_SLOTS}
        for slot in ("about_me", "habits", "dictionary"):
            self.write(slot, 0)
        self.common = dict(destination=self.dest, sources=backup.BackupSources(root / "archive", self.files), repo_root=root / "repo", min_overhead_bytes=4096,
                           protection=backup.ProtectionConfig(volume_probe=lambda _: backup.VolumeEncryptionStatus(True, "synthetic")))

    def write(self, slot: str, version: int) -> None:
        self.files[slot].write_text(f"# synthetic\n\n{handfile.mark(version)}\n", encoding="utf-8")
        os.utime(self.files[slot], (1, 1))

    def run(self, backup_id: str, snapshot: backup.DatabaseSnapshot) -> backup.BackupReport:
        """Everything a backup does with this snapshot, except that the dump is a stand-in."""
        class Provider:
            def capture(self, prepare, consume_dump):
                prepare(snapshot)
                consume_dump(io.BytesIO(b"synthetic dump"))
                return snapshot
        return backup.create_backup(backup_id=backup_id, snapshot_provider=Provider(), **self.common)

    def current(self) -> tuple[bool, str | None]:
        report = backup.verify_backup(self.dest, repo_root=self.root / "repo")
        return report.ok, report.backup_id

    def content(self) -> dict[str, bytes]:
        return {str(p.relative_to(self.dest)): p.read_bytes() for p in sorted(self.dest.rglob("*")) if p.is_file() and p.name != ".lock" and "failed" not in p.parts}


@pytest.fixture()
def desk(tmp_path):
    testdb.fresh(DSN)
    return Desk(tmp_path)


def test_a_migrated_database_has_exactly_the_listed_objects(desk):
    snap = captured()
    assert snap.schema_version == 37
    views, guards = backup._authorization_ddl(37)
    assert [f"{s}.{v}" for s, v in snap.views] == views == [f"public_visible.{v}" for v in sorted(authorization.SCOPED)]
    assert list(snap.guards) == guards
    assert desk.run("bk-a", snap).state == "verified" and desk.current() == (True, "bk-a")


@pytest.mark.parametrize("changes", [
    ("DROP VIEW public_visible.chunks", "SELECT scope_chunks()"),       # the projector does this when the vectors change their size
    ("ALTER TABLE permissions ENABLE ALWAYS TRIGGER permissions_append_only",),
])
def test_what_still_enforces_the_decisions_is_accepted(desk, changes):
    assert desk.run("bk-a", captured(*changes)).state == "verified"


@pytest.mark.parametrize("code, changes", [
    *((GONE, (f"DROP VIEW public_visible.{v} CASCADE",)) for v in authorization.SCOPED),
    (EXTRA, ("ALTER VIEW public_visible.chunks RENAME TO chunk",)),
    (EXTRA, ("ALTER VIEW public_visible.chunks RENAME TO public_visible_chunks", "ALTER VIEW public_visible.public_visible_chunks SET SCHEMA public")),
    (EXTRA, ("CREATE VIEW public_visible.extra AS SELECT 1 AS x",)),
    (EXTRA, ("CREATE MATERIALIZED VIEW public_visible.extra AS SELECT 1 AS x",)),
    (ALTERED, ("CREATE OR REPLACE VIEW public_visible.records AS SELECT * FROM public.records",)),
    (ALTERED, (DROP,)),
    (ALTERED, ("ALTER TABLE permissions DISABLE TRIGGER permissions_append_only",)),
    (ALTERED, ("ALTER TABLE destinations DISABLE TRIGGER destinations_append_only",)),
    (ALTERED, ("ALTER TABLE permissions ENABLE REPLICA TRIGGER permissions_append_only",)),
    (ALTERED, ("ALTER TRIGGER permissions_append_only ON permissions RENAME TO other",)),
    (ALTERED, (DROP, STOP.format(when="UPDATE", only=""))),
    (ALTERED, (DROP, STOP.format(when="UPDATE OF party OR DELETE OR TRUNCATE", only=""))),
    (ALTERED, (DROP, STOP.format(when="UPDATE OR DELETE OR TRUNCATE", only="WHEN (false)"))),
    (ALTERED, ("CREATE OR REPLACE FUNCTION decisions_append_only() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'",)),
    (ALTERED, ("CREATE OR REPLACE FUNCTION summary_sources(level text, day date, t_start timestamptz, t_end timestamptz) RETURNS text[] LANGUAGE sql STABLE"
               " AS $$SELECT '{}'::text[]$$",)),
    (ALTERED, ("DROP FUNCTION scope_chunks()",)),
    (ALTERED, ("ALTER FUNCTION scope_chunks() SET SCHEMA public_visible",)),
    (ALTERED, ("CREATE FUNCTION scope_chunks(x integer) RETURNS integer LANGUAGE sql AS 'SELECT 1'",)),
])
def test_a_missing_or_disabled_guard_never_becomes_a_verified_backup(desk, code, changes):
    good = captured()
    assert desk.run("bk-a", good).state == "verified"
    before = desk.content()
    rep = desk.run("bk-b", captured(*changes))
    assert (rep.state, rep.error_code, rep.known_good_backup_id, rep.known_good_preserved) == ("failed", code, "bk-a", True)
    assert desk.content() == before and desk.current() == (True, "bk-a")
    assert captured().guards == good.guards                    # the change is undone, and the next attempt succeeds
    assert desk.run("bk-c", good).state == "verified"


def test_the_dictionary_is_compared_with_the_mark_of_its_copy(desk):
    ledger = ("INSERT INTO devices (device_id, name, platform) VALUES ('dev_x', 'x', 'server')",
              "INSERT INTO records (source_id, kind, ext_id, device_id, t_event, t_captured, payload, content_sha256, batch_sha256)"
              " SELECT 's', 'k', g::text, 'dev_x', now(), now(), '{}', g::text, 'b' FROM generate_series(1, 90) g")

    def copied(text: str) -> backup.DatabaseSnapshot:
        return captured(*ledger, f"INSERT INTO dictionary_copy (text) VALUES ('{text}')")

    top = copied("").ledger_max_seq
    whole = f"SYNTHETIC_NAME\n{handfile.mark(top)}\n"
    # Each capture takes new sequence numbers. The marks are judged against the first one's.
    for n, (text, version, code) in enumerate((
        (whole, top, None), (whole, 1, "HANDFILE_VERSION_REGRESSION"), (whole, top - 1, "HANDFILE_VERSION_REGRESSION"), (whole, top + 1, "HANDFILE_VERSION_MISMATCH"),
        (f"SYNTHETIC_NAME\n{handfile.mark(1)}\n", top, None), ("SYNTHETIC_NAME", top, "DICTIONARY_COPY_INVALID"), (whole * 2, top, "DICTIONARY_COPY_INVALID"),
        (f"{handfile.mark(top + 1)}", top, "DICTIONARY_COPY_INVALID"),
    )):
        desk.write("dictionary", version)
        snap = replace(copied(text), ledger_max_seq=top)
        assert "SYNTHETIC_NAME" not in repr(snap)
        rep = desk.run(f"bk-{n}", snap)
        assert (rep.state, rep.error_code) == ("failed" if code else "verified", code), (text, version)
        assert "SYNTHETIC_NAME" not in json.dumps(rep.to_dict())
        assert desk.current() == (True, "bk-4" if n >= 4 else "bk-0")


@pytest.mark.parametrize("suffix", [".jsonl", ".jsonl.zst", ".jsonl.gz"])
def test_a_rewritten_batch_is_matched_version_by_version(env, monkeypatch, suffix):
    """The queries on real rows, written by ingest and emptied by an erase. test_backup.py has more cases, on a ledger in memory.

    Frames go black by the real rules too. Only the encoder is replaced: every file is said to have two frames, and a new one is named by its content.
    """
    monkeypatch.setattr(erase.video, "count", lambda mp4: 2)
    monkeypatch.setattr(erase.video, "black_frames", lambda mp4, black: repr(sorted(black)).encode() + mp4)
    at = ms("2026-12-01T08:00:00")

    def line(ext_id: str, text: str, captured: int = 0, event: int = at) -> bytes:
        return ingest.canonical({"source": "iphone:notes", "kind": "note", "ext_id": ext_id, "t_event_ms": event, "t_captured_ms": at + captured,
                                 "payload": {"text": text}, "blobs": []}) + b"\n"

    def pack(*lines: bytes) -> bytes:
        return ingest._compress(b'{"local_helper_batch":1}\n' + b"".join(lines), suffix)

    files: dict[str, bytes] = {}

    def uploaded(data: bytes) -> str:
        """Its fingerprint. Every such file is uploaded before each batch."""
        files[ingest.sha256_hex(data)] = data
        return ingest.sha256_hex(data)

    def video(ext_id: str, *frames: tuple[str, int], file: str = "", captured: int = 0, name: str = "", beside: bool = False) -> bytes:
        """A video that lists these frames: the time of each, and at which index it is.

        Its file is named by its own fingerprint, or as given. beside: another file comes before it, and that name has the fingerprint too.
        """
        sha = uploaded(f"synthetic video {ext_id} {file}".encode())
        blobs = [{"sha256": sha, "role": "original", "mime": "video/mp4", "name": name or f"{sha}.mp4"}]
        if beside:
            blobs.insert(0, {"sha256": uploaded(f"synthetic index {ext_id}".encode()), "role": "index", "mime": "application/octet-stream", "name": f"{sha}.json"})
        times = [ms(f"2026-12-01T{t}:00") for t, _ in frames]
        return ingest.canonical({"source": "mac:screen", "kind": "screen.video", "ext_id": ext_id, "t_event_ms": times[0], "t_event_end_ms": times[-1],
                                 "t_captured_ms": times[0] + captured, "blobs": blobs,
                                 "payload": {"frames": [{"ext_id": f"monitor_3-{when}", "timestamp": f"2026-12-01T{t}:00+00:00", "offset_index": n}
                                                        for when, (t, n) in zip(times, frames)]}}) + b"\n"

    foo, f_o, y, y_other, y_bar = line("x", "foo"), line("x", "fOo", 2), line("y", "fOo"), line("y", "foO"), line("y", "bar", 3)
    again = line("x", "foo", 5)
    gone = line("z", "erased", event=at + 3_600_000)      # an hour later: the only note in the erased window
    dark, light = ("09:30", 0), ("10:30", 1)              # one frame inside the erased window, and one after it
    clip, clip_1, film = video("clips", ("12:00", 0)), video("clips", ("12:00", 1)), video("film", dark, light)
    batches = {      # what arrives, in this order: its lines, and by what else its archive could be replaced
        "earlier": ([y], [], []),
        "versions": ([foo, f_o, gone], [[f_o, foo]], [[foo, foo], [f_o, f_o], [foo], [foo, y], []]),
        "repeat": ([foo, y, y_bar, gone], [[y_bar]], [[foo, y_other, y_bar], [foo, y], [foo, y, f_o]]),
        "again": ([again, line("w", "synthetic"), gone], [], [[again], [y, line("w", "synthetic")], [f_o, line("w", "synthetic")]]),
        # This video came before the erase, which wrote a new version of it and left the one that came. The others came after it.
        "cut": ([video("cut", dark, light), gone], [], [[video("cut", dark, ("10:30", 2))], []]),
        "video": ([video("clip", ("12:00", 0)), gone], [], [[video("clip", ("12:00", 1))], []]),
        "videos": ([clip, clip_1, gone], [[clip_1, clip]], [[clip, clip], [clip], [clip, video("clips", ("12:00", 2))]]),
        "blackened": ([film, gone], [], [[video("film", dark, ("10:30", 2))], [video("film", dark, light, file="other")],
                                         [video("film", dark, light, name="other.mp4")], [video("film", dark)], []]),
        "no longer listed": ([video("film", light, captured=5), gone], [], [[film], [video("film", ("10:30", 2), captured=5)]]),
        "unlisted": ([video("hidden", ("10:05", 1)), gone], [], [[video("hidden", ("10:05", 0))], []]),
        "beside": ([video("pair", dark, light, beside=True), gone], [], [[video("pair", dark, ("10:30", 2), beside=True)], [video("pair", dark, light)], []]),
    }
    raws = {name: pack(*lines) for name, (lines, _, _) in batches.items()}
    # Each later copy of the erased line is an exact repeat, so it has no row of its own either.
    for name, raw in raws.items():
        for data in files.values():
            env.w.put_blob(data, "video/mp4")      # the file of a blackened video is dropped on arrival, and the next batch may need it again
        assert put(env, raw)["refused"] == 0
        if name == "cut":
            wipe(env, "2026-12-01T09:00:00", "2026-12-01T10:00:00", source="mac:screen")
    wipe(env, "2026-12-01T09:00:00", "2026-12-01T10:00:00", source="iphone:notes")

    marks = {name: env.scalar("SELECT payload->'frames' FROM records WHERE batch_sha256 = %s AND kind = 'screen.video'", ingest.sha256_hex(raws[name]))
             for name in ("blackened", "no longer listed", "unlisted", "beside")}
    assert {name: [(f["offset_index"], f.get("erased", False)) for f in frames] for name, frames in marks.items()} == {
        "blackened": [(0, True), (1, False)], "no longer listed": [(1, False), (0, True)], "unlisted": [(1, False)], "beside": [(0, True), (1, False)]}
    assert env.scalar("SELECT count(*) FROM erase_files WHERE from_key IS NOT NULL") == 4      # cut, film (twice the same file), hidden and pair

    with psycopg.connect(DSN, row_factory=dict_row) as conn:
        rows = {r["batch_sha256"]: backup.BatchRecord(r["batch_sha256"], r["object_key"], r["byte_size"], r["received"], r["required"])
                for r in conn.execute(backup._BATCHES_SQL).fetchall()}
        archived = {sha: env.ctx.blobs.get_bytes(row.object_key) for sha, row in rows.items()}      # with what the erases wrote themselves

        def problems(changed: dict[str, bytes]) -> dict[str, str | None]:
            now = {**archived, **changed}
            return {b.batch_sha256: problem for b, _, problem, _ in backup.check_batches(conn, [rows[sha] for sha in now], lambda b: now[b.batch_sha256])}

        assert set(problems({}).values()) == {None}
        for name, (lines, lawful, unlawful) in batches.items():
            sha = ingest.sha256_hex(raws[name])
            survivors = [x for x in lines if x != gone]
            assert ingest._decompress(archived[sha], None)[0] == ingest._decompress(pack(*survivors), None)[0]
            for keep, sound in [*((k, True) for k in lawful), *((k, False) for k in unlawful), *([(lines, False)] if gone in lines else [])]:
                found = problems({sha: pack(*keep)})
                assert (found.pop(sha) is None) is sound, (name, keep)
                assert set(found.values()) == {None}, (name, keep)       # the other batches are judged by their own rows


@pytest.mark.skipif(not (shutil.which("pg_dump") and shutil.which("pg_restore")), reason="PostgreSQL's client programs are not on PATH")
@pytest.mark.parametrize("scope", ["authoritative", "full"])
def test_the_dump_itself_holds_what_the_manifest_lists(desk, scope):
    """The whole path with the real pg_dump. The dump is read back as SQL text, so no second database is needed."""
    rep = backup.create_backup(backup_id="bk-real", snapshot_provider=backup.PostgresSnapshotProvider(DSN), db_scope=scope, **desk.common)
    assert (rep.state, rep.schema_version) == ("verified", 37), rep.error_summary
    assert desk.current() == (True, "bk-real")
    run = desk.dest / "verified/bk-real"
    script = subprocess.run(["pg_restore", "--file=-", str(run / backup.DB_RELPATH)], capture_output=True, text=True, check=True).stdout
    inventory = json.loads((run / "manifest.json").read_text())["inventory"]
    assert len(inventory["ddl_views_noted"]) == 19 and len(inventory["ddl_guards"]) == 24
    for view in inventory["ddl_views_noted"]:
        assert f"CREATE VIEW {view} AS" in script
    for name in ("decisions_append_only()", "scope_chunks()", "summary_sources("):
        assert f"CREATE FUNCTION public.{name}" in script
    for table in ("permissions", "destinations"):
        assert f"CREATE TRIGGER {table}_append_only BEFORE" in script and f"DISABLE TRIGGER {table}_append_only" not in script
    assert "COPY public.synonyms " in script and ("COPY public.search_docs " in script) is (scope == "full")
    # The column of 037 comes back with its table, its content only with the table's data, and no scoped view shows it.
    for table in ("screen_descriptions", "screen_summaries"):
        assert re.search(rf"CREATE TABLE public\.{table} \([^;]*\binputs jsonb\b", script)
        assert bool(re.search(rf"COPY public\.{table} \([^)]*\binputs\b", script)) is (scope == "full")
    shown = re.findall(r"CREATE VIEW public_visible\.\w+ AS[^;]*;", script)
    assert len(shown) == 19 and not [v for v in shown if re.search(r"\binputs\b", v)]
