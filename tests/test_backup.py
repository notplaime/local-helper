"""Focused deterministic offline tests for Story #22 protected backup (Refs #22).

Uses only Python stdlib with disposable synthetic fixtures strictly inside a
temporary directory under the isolated workspace. Never touches host files,
real volumes, credentials, live databases, or external services.
"""

from __future__ import annotations

import errno
import hashlib
import io
import json
import os
import plistlib
import re
import shutil
import sqlite3
import stat
import tempfile
import unicodedata
import unittest
from contextlib import closing, contextmanager, redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from functools import partial
from itertools import zip_longest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import psycopg

from local_helper import authorization, backup, cli, erase, handfile, ingest
from local_helper.blobstore import BlobStore, Offline, blob_key
from local_helper.config import PATHS

WORKSPACE_ROOT = Path(__file__).resolve().parent.parent
DOC_PATH = WORKSPACE_ROOT / "docs" / "backup-inventory.md"
SQL_DIR = WORKSPACE_ROOT / "local_helper" / "sql"

CANARY_PRIVATE_SEG = "CANARY_PRIVATE_ALICE_HOME"
CANARY_TEXT = "CANARY_SYNTH_ORIGINAL_DIARY_TEXT_4321"
CANARY_EMAIL = "CANARY_SYNTH_MAIL_bob@private.invalid"
CANARY_PEM = (
    "-----BEGIN PRIVATE KEY-----\n"
    "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQSynthetic\n"
    "-----END PRIVATE KEY-----\n"
)


BATCH_HEADER = b'{"local_helper_batch":1}\n'


def _record_line(ext_id: str, body: str = "synthetic", **more) -> bytes:
    return ingest.canonical({"source": "synthetic", "kind": "note", "ext_id": ext_id, "t_event_ms": 1, "t_captured_ms": 1, "payload": {"body": body}, **more}) + b"\n"


def _video_line(frames: dict[str, int], file: str = "1", name: str = "", **more) -> bytes:
    """A video in this file that lists these frames: which one is at which index. The file is named by its own fingerprint, or as given."""
    return _record_line("f", kind="screen.video", payload={"frames": [{"ext_id": x, "offset_index": n} for x, n in frames.items()]},
                        blobs=[{"sha256": file * 64, "role": "original", "name": name or f"{file * 64}.mp4"}], **more)


class _Ledger:
    """What check_batches and erase._without_erased ask the database, answered from memory for synthetic batches.

    Lines are stored by ingest's rules: a new version, an unchanged one noted in record_seen, or an exact repeat without any row.
    The rules that decide and rewrite are the real ones. The SQL text itself runs only in the coordinator's PostgreSQL suite.
    """

    def __init__(self) -> None:
        self.rows: list[dict] = []
        self.seen: list[tuple[str, dict, datetime | None]] = []
        self.tombstones: set[tuple[str, str, str]] = set()
        self.batches: dict[str, tuple[str, int, int]] = {}
        self.files: dict[str, bytes] = {}
        self.made: list[tuple[str, str]] = []      # erase_files: the file of a blackened video, and the file it was made from

    @staticmethod
    def _content(r: dict) -> str:
        return _sha256_bytes(repr([r["payload"], r["gone"], r["t_event"], r["t_event_end"], r["tz_offset_min"], sorted(map(repr, r["blobs"]))]).encode())

    def _stored(self, r: dict, dark: tuple[str, ...]) -> dict:
        """What ingest keeps of a line: the line itself, or a video whose erased frames erase.black_incoming made black.

        dark: the erased frames, and the files with an erased frame that no version lists. The new file is only a fingerprint here.
        """
        if r["kind"] != "screen.video" or r["gone"]:
            return r
        listing = erase._listing([r, *(o for o in self.rows if not o["erased"] and (o["source_id"], o["kind"], o["ext_id"]) == ingest.identity(r))])
        hit, old = {spot for spot in listing if spot[0] in dark}, self._original(r)["sha256"]
        if not hit and old not in dark:
            return r
        frames = erase._blackened(r["payload"]["frames"], listing, hit)
        assert not all(f.get("erased") for f in frames), "ingest refuses a video that has no other frame"
        self.made.append((_sha256_bytes(repr((old, sorted(hit))).encode()), old))
        return self._redone(r, frames, self.made[-1][0])

    @staticmethod
    def _original(r: dict) -> dict | None:
        """The one file that erase.black_incoming replaces: the first original. A video that is gone has none."""
        return next((b for b in r["blobs"] if b["role"] == "original"), None)

    def _redone(self, r: dict, frames: list[dict], new: str) -> dict:
        """The video with these frames, and the fingerprint of a new file on its original. Nothing else about its files changes."""
        old = self._original(r)
        return {**r, "payload": {**r["payload"], "frames": frames}, "blobs": [{**b, "sha256": new} if b is old else b for b in r["blobs"]]}

    def receive(self, raw: bytes, dark: tuple[str, ...] = ()) -> str:
        """Take in one batch. dark: see _stored."""
        batch, sha = ingest.parse_batch(raw, 1 << 20), _sha256_bytes(raw)
        for r in batch.records:
            r = self._stored(r, dark)
            row = {"source_id": r["source"], "kind": r["kind"], "ext_id": r["ext_id"], "t_event": r["t_event"], "t_captured": r["t_captured"],
                   "gone": r["gone"], "payload": r["payload"], "content": self._content(r), "batch": sha, "erased": False}
            same = [o for o in self.rows if not o["erased"] and all(o[k] == row[k] for k in ("source_id", "kind", "ext_id", "content"))]
            if any(o["t_captured"] == row["t_captured"] for o in same):
                continue
            if same:
                self.seen.append((sha, same[-1], row["t_captured"]))
            else:
                self.rows.append(row)
        self.batches[sha] = (f"inbox/2026/12/{sha}{batch.suffix}", len(raw), len(batch.records))
        self.files[sha] = raw
        return sha

    def erase(self, which, *, tombstone: bool = False) -> None:
        """Empty the chosen versions and rewrite every archive with the erase's own function."""
        for row in [r for r in self.rows if which(r)]:
            row.update(erased=True, gone=True, payload={}, content="erased")
            if tombstone:
                self.tombstones.add((row["source_id"], row["kind"], row["ext_id"]))
        self.files = {sha: erase._without_erased(self, raw) for sha, raw in self.files.items()}

    def _archived(self, sha: str) -> list[dict]:
        return [r for r in self.rows if r["batch"] == sha] + [r for batch, r, _ in self.seen if batch == sha]

    def record(self, sha: str) -> backup.BatchRecord:
        """The batches row, with the counts that backup._BATCHES_SQL takes."""
        gone = {(r["source_id"], r["kind"], r["ext_id"], r["t_event"]) for r in self.rows if r["erased"]}
        required = [r for r in self._archived(sha) if not r["erased"] and (r["source_id"], r["kind"], r["ext_id"]) not in self.tombstones
                    and (r["source_id"], r["kind"], r["ext_id"], r["t_event"]) not in gone]
        key, size, received = self.batches[sha]
        return backup.BatchRecord(sha, key, size, received, len(required))

    def execute(self, sql: str, params) -> "_Answer":
        ids = set(zip(*params[2:5] if sql == backup._LINE_VERSIONS_SQL else params[:3]))
        rows = [r for r in self.rows if (r["source_id"], r["kind"], r["ext_id"]) in ids]
        if sql == backup._LINE_VERSIONS_SQL:
            lines = [dict(zip(("source", "kind", "ext_id", "t_event", "t_event_end", "tz_offset_min", "t_captured", "gone", "payload", "blobs"), line))
                     for line in zip(*params[2:])]
            return _Answer([{"version": self._version({**x, "payload": x["payload"].obj, "blobs": x["blobs"].obj}, params[0])} for x in lines])
        if "FROM tombstones" in sql:
            return _Answer([dict(zip(("source_id", "kind", "ext_id"), i)) for i in ids & self.tombstones])
        if sql == backup._LIVE_SQL:
            return _Answer([r for r in rows if not r["erased"]])
        assert "erased_by IS NOT NULL" in sql, sql
        return _Answer([r for r in rows if r["erased"]])

    def _version(self, line: dict, batch: str) -> str | None:
        """The live version that a line is: the one with its content, or for a video stored blackened the one that _is_blackened proves."""
        same = [r for r in self.rows if (r["source_id"], r["kind"], r["ext_id"], r["t_event"]) == (line["source"], line["kind"], line["ext_id"], line["t_event"])]
        live, content = [r for r in same if not r["erased"]], self._content(line)
        if any(r["content"] == content for r in live):
            return content
        if line["kind"] != "screen.video" or any(r["erased"] and r["batch"] == batch and r["t_captured"] == line["t_captured"] for r in same):
            return None
        times = lambda r: {r["t_captured"]} | {t for _, seen, t in self.seen if seen is r}      # noqa: E731
        return next((r["content"] for r in sorted(live, key=lambda r: r["batch"] != batch) if line["t_captured"] in times(r) and self._is_blackened(line, r)), None)

    def _is_blackened(self, line: dict, version: dict) -> bool:
        """The line has the version's content once it gets the version's marks and a file that was made from its original."""
        frames = [{**(own or kept), "erased": True} if kept and kept.get("erased") else own
                  for own, kept in zip_longest(line["payload"].get("frames", []), version["payload"].get("frames", []))]
        original = self._original(line)
        return original is not None and any(self._content(self._redone(line, frames, new)) == version["content"]
                                            for new, old in self.made if old == original["sha256"])

    def cursor(self, name: str) -> "_Answer":
        return _Answer([], self)


class _Answer(list):
    def __init__(self, rows, ledger: _Ledger | None = None):
        super().__init__(rows)
        self.ledger = ledger

    def fetchall(self) -> list[dict]:
        return list(self)

    def __enter__(self) -> "_Answer":
        return self

    def __exit__(self, *_) -> None:
        pass

    def execute(self, sql: str, params) -> None:
        assert sql == backup._ARCHIVED_SQL and self.ledger is not None
        self[:] = [{**r, "batch_sha256": sha, "content_sha256": r["content"], "live": not r["erased"]} for sha in sorted(params[0]) for r in self.ledger._archived(sha)]


def _applied(schema_version: int) -> tuple[int, ...]:
    """What a real database records: the scripts that exist (there is no 012, 015 or 027), plus this version when it is ahead of this checkout."""
    return tuple(sorted({v for v in backup._sql_scripts(SQL_DIR) if v <= schema_version} | {schema_version}))


def _catalog_036() -> tuple[tuple[tuple[str, str], ...], tuple[str, ...]]:
    """(views, guards) as the catalog reports them after migration 036, worked out from the script's own text and not from backup's list.

    Whether PostgreSQL answers the same is tested on a real database in test_backup_database.py.
    """
    script = (SQL_DIR / "036_authorizations.sql").read_text("utf-8")
    values = {"visible": "public_visible", "own": "public", "quote_ident(current_schema())": "public",
              "readable": "'local_helper.sources'", "analyzed": "'local_helper.analyzed'"}
    views, guards = [], []
    for loop, literals, arguments in re.findall(
            r"(?:FOREACH t IN ARRAY ARRAY\[([^\]]*)\] LOOP\s*)?EXECUTE format\(((?:\s*'(?:[^']|'')*')+),([^;]*)\);", script):
        template = "".join(re.findall(r"'((?:[^']|'')*)'", literals)).replace("''", "'")
        for t in re.findall(r"'(\w+)'", loop) or [""]:
            given = iter([{**values, "t": t}[a.strip()] for a in arguments.split(",")])
            sql = re.sub(r"%[sI]", lambda _: next(given), template)
            if made := re.match(r"CREATE VIEW public_visible\.(\w+) AS (.*)", sql):
                views.append(("public_visible", made[1]))
                facts = {*re.findall(r"'(local_helper\.\w+)'", made[2]), *re.findall(r"\bpublic(?:_visible)?\.\w+", made[2])}
                guards.append(f"view public_visible.{made[1]}: {' '.join(sorted(facts))}")
    for name, taken, given, plpgsql, parsed in re.findall(
            r"CREATE FUNCTION (\w+)\((.*?)\) RETURNS (\S+) LANGUAGE (?:plpgsql AS \$\$(.*?)\$\$;|sql STABLE\s+BEGIN ATOMIC(.*?)END;)", script, re.S):
        reads = {f"public.{t}" for t in re.findall(r"(?:FROM|JOIN) (\w+)", parsed)} - {"public.spans"}      # spans: the function's own WITH
        guards.append(f"function public.{name}({taken.replace('timestamptz', 'timestamp with time zone')}) returns {given}: "
                      + (" ".join(sorted(reads)) or _sha256_bytes(plpgsql.encode())))
    for name, table, function in re.findall(
            r"CREATE TRIGGER (\w+) BEFORE (?:UPDATE OR DELETE OR TRUNCATE) ON (\w+)\s+FOR EACH STATEMENT EXECUTE FUNCTION (\w+)\(\);", script):
        guards.append(f"trigger {name} on public.{table}: enabled every-change public.{function} public.{table}")
    return tuple(sorted(views)), tuple(sorted(guards))


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _seed_statement(script: str) -> str:
    start = script.index("INSERT INTO synonyms")
    return script[start:script.index(";", start) + 1]


def _written_by_001() -> tuple[tuple[str, str], ...]:
    """The synonym pairs that migration 001 writes, told by a database engine that runs the statement and not by backup's reading of it."""
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE synonyms (term, alt, PRIMARY KEY (term, alt))")
        db.execute(_seed_statement((SQL_DIR / "001_schema.sql").read_text("utf-8")))
        return tuple(db.execute("SELECT term, alt FROM synonyms ORDER BY term, alt"))


SEEDS = _written_by_001()


class _FakeClock:
    def __init__(self, start: datetime | None = None):
        self.current = start or datetime(2026, 12, 29, 10, 0, 0, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.current

    def advance(self, seconds: int) -> datetime:
        self.current = self.current + timedelta(seconds=seconds)
        return self.current


class _StrictFreezeGuard:
    """Context-manager freeze guard whose active flag is strictly tied to enter/exit."""

    def __init__(self, *, activate_on_enter: bool = True):
        self._activate_on_enter = activate_on_enter
        self._active = False
        self.entered = False
        self.exited = False

    @property
    def active(self) -> bool:
        return self._active

    def drop(self) -> None:
        self._active = False

    def __enter__(self) -> "_StrictFreezeGuard":
        self.entered = True
        self._active = self._activate_on_enter
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._active = False
        self.exited = True


class _SyntheticSnapshotProvider:
    """Deterministic in-memory snapshot provider for offline tests."""

    def __init__(self, snapshot: backup.DatabaseSnapshot, dump_bytes: bytes):
        self.snapshot = snapshot
        self.dump_bytes = dump_bytes
        self.dump_plan: backup.DbDumpPlan | None = None

    def capture(self, prepare, consume_dump) -> backup.DatabaseSnapshot:
        self.dump_plan = prepare(self.snapshot)
        consume_dump(io.BytesIO(self.dump_bytes))
        return self.snapshot


def _verified_volume_probe(_: Path) -> backup.VolumeEncryptionStatus:
    return backup.VolumeEncryptionStatus(encrypted=True, mechanism="synthetic-apfs-encrypted")


def _tree(root: Path, *, folders: bool = False) -> dict[str, bytes | None]:
    """Every file below root with its content, except the lock that each operation holds. folders=True: really everything."""
    found: dict[str, bytes | None] = {}
    for base, subs, names in os.walk(root):
        rel = os.path.relpath(base, root)
        for name in (*names, *subs) if folders else (n for n in names if n != ".lock"):
            path = f"{base}/{name}"
            if os.path.isfile(path):
                with open(path, "rb") as fp:
                    found[os.path.normpath(f"{rel}/{name}")] = fp.read()
            elif folders:
                found[os.path.normpath(f"{rel}/{name}")] = None
    return dict(sorted(found.items()))


def _flip_single_byte(path: Path, offset: int = 0) -> None:
    buf = bytearray(path.read_bytes())
    assert len(buf) > offset
    buf[offset] ^= 0x01
    path.write_bytes(bytes(buf))


def _section_slice(doc_body: str, heading: str) -> str:
    m = re.search(rf"^###\s+{re.escape(heading)}.*?(?=^###\s+|^##\s+|\Z)", doc_body, re.MULTILINE | re.DOTALL)
    assert m is not None, f"missing section {heading}"
    return m.group(0)


def _strip_auth_rows_from_section_21(doc_body: str) -> str:
    sec_21 = _section_slice(doc_body, "2.1 A 类")
    cleaned_lines = [
        ln for ln in sec_21.splitlines()
        if not re.match(r"^\|\s*`(permissions|destinations)`\s*\|", ln)
    ]
    cleaned = "\n".join(cleaned_lines) + ("\n" if sec_21.endswith("\n") else "")
    return doc_body.replace(sec_21, cleaned, 1)


def _inject_md_rows(doc_body: str, heading: str, rows: list[str]) -> str:
    sec = _section_slice(doc_body, heading)
    sec_lines = sec.splitlines()
    last_row = max(i for i, ln in enumerate(sec_lines) if ln.startswith("|"))
    updated = sec_lines[: last_row + 1] + rows + sec_lines[last_row + 1 :]
    new_sec = "\n".join(updated) + ("\n" if sec.endswith("\n") else "")
    return doc_body.replace(sec, new_sec, 1)


def _build_normalized_035_and_036_docs(raw_doc_text: str, out_dir: Path) -> tuple[Path, Path]:
    """Derive clean 035 (29 A) and 036 (31 A, no duplicates) inventory docs from either pre- or post-#107 text."""
    base_035 = _strip_auth_rows_from_section_21(raw_doc_text)
    if not re.search(r"^###\s+2\.4 与 #32", base_035, re.MULTILINE):
        reserve_block = (
            "\n### 2.4 与 #32（PR #107，迁移 036）\n\n"
            "| 对象 | 归类 |\n|---|---|\n"
            "| `permissions` | **A 类** |\n"
            "| `destinations` | **A 类** |\n"
            "| `public_visible` 里的 19 个视图、`summary_sources()`、`scope_chunks()`、`decisions_append_only()` 和两个触发器 | DDL |\n"
        )
        base_035 = base_035.replace("## 3.", reserve_block + "\n## 3.", 1)
    doc_035 = out_dir / "inventory_035.md"
    doc_035.write_text(base_035, encoding="utf-8")

    doc_036_text = _inject_md_rows(
        base_035,
        "2.1 A 类",
        [
            "| `permissions` | `036` | synthetic 036 Class A |",
            "| `destinations` | `036` | synthetic 036 Class A |",
        ],
    )
    doc_036 = out_dir / "inventory_036.md"
    doc_036.write_text(doc_036_text, encoding="utf-8")
    return doc_035, doc_036


def _build_normalized_sql(base_sql_dir: Path, out_dir: Path) -> list[Path]:
    """One SQL dir for each supported version: 035 (53 tables), 036 and 037 (55 tables)."""
    dirs = [out_dir / f"sql_{version:03}" for version in (35, 36, 37)]
    for version, sql_dir in zip((35, 36, 37), dirs):
        sql_dir.mkdir(parents=True)
        for number, script in backup._sql_scripts(base_sql_dir).items():
            if number <= version:
                shutil.copy2(script, sql_dir / script.name)
    return dirs


def _make_base_tables(contract: backup.InventoryContract, schema_version: int) -> tuple[tuple[str, str], ...]:
    a_no_036 = contract.class_a_tables - backup.AUTH_TABLES_036
    tables = set(a_no_036 | contract.class_b_tables | contract.class_d_tables)
    if schema_version >= 36:
        tables |= backup.AUTH_TABLES_036
    return tuple(sorted(("public", t) for t in tables))


class _PowerCut(BaseException):
    """Nothing of the run gets to clean up after this."""


class ProtectedBackupTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix=".tmp_test_backup_", dir=str(WORKSPACE_ROOT))
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name) / CANARY_PRIVATE_SEG
        self.repo_root = self.root / "repo"
        self.archive_dir = self.root / "archive"
        self.docs_dir = self.root / "docs"
        self.secretary_dir = self.root / "secretary"
        self.dest_dir = self.root / "explicit_destination"
        self.norm_dir = self.root / "normalized_contracts"
        for d in (self.repo_root, self.archive_dir / "tmp", self.docs_dir, self.secretary_dir, self.dest_dir, self.norm_dir):
            d.mkdir(parents=True, exist_ok=True)

        self.doc_035, self.doc_036 = _build_normalized_035_and_036_docs(DOC_PATH.read_text("utf-8"), self.norm_dir)
        self.sql_035, self.sql_036, self.sql_037 = _build_normalized_sql(SQL_DIR, self.norm_dir)
        # 037 has the tables of 036, so the same inventory covers both.
        self.layouts = ((35, self.doc_035, self.sql_035), (36, self.doc_036, self.sql_036), (37, self.doc_036, self.sql_037))
        self.contract_035 = backup.load_inventory_contract(self.doc_035)
        self.contract_036 = backup.load_inventory_contract(self.doc_036)
        self.protection = backup.ProtectionConfig(
            mode="encrypted-volume",
            volume_probe=_verified_volume_probe,
        )
        self.clock = _FakeClock()
        self.sources, self.snapshot, self.dump_bytes = self._build_synthetic_fixture(schema_version=35)

    def _write_stable_file(self, path: Path, content: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        past = os.path.getmtime(path) - 10.0
        os.utime(path, (past, past))

    def _seal(self, *shas: str) -> tuple[backup.BatchRecord, ...]:
        """Put these batches of the ledger into the archive as they are now, and return their rows."""
        records = tuple(self.ledger.record(sha) for sha in shas)
        for bt in records:
            self._write_stable_file(self.archive_dir / bt.object_key, self.ledger.files[bt.batch_sha256])
        return records

    def _build_synthetic_fixture(
        self,
        *,
        schema_version: int = 35,
        pending: backup.PendingQueues | None = None,
        extra_tables: tuple[tuple[str, str], ...] = (),
        extra_views: tuple[tuple[str, str], ...] = (),
        synonym_pairs: tuple[tuple[str, str], ...] = SEEDS,
        include_optional_handfiles: bool = True,
        snapshot_at_utc: str = "2026-12-29T10:00:00Z",
    ) -> tuple[backup.BackupSources, backup.DatabaseSnapshot, bytes]:
        blob1_data = f"blob-1:{CANARY_TEXT}:frame".encode("utf-8")
        blob2_data = b"\x00\x01\x02synthetic-binary-blob\xff" * 64
        blob3_data = b""
        b1_sha, b2_sha, b3_sha = _sha256_bytes(blob1_data), _sha256_bytes(blob2_data), _sha256_bytes(blob3_data)
        self._write_stable_file(self.archive_dir / blob_key(b1_sha), blob1_data)
        self._write_stable_file(self.archive_dir / blob_key(b2_sha), blob2_data)
        self._write_stable_file(self.archive_dir / blob_key(b3_sha), blob3_data)

        # What an erase really leaves: the ledger empties one of two versions, and the archive loses exactly that line.
        ledger = self.ledger = _Ledger()
        batch_shas = [ledger.receive(BATCH_HEADER + _record_line("kept-1", CANARY_TEXT)),
                      ledger.receive(ingest._compress(BATCH_HEADER + _record_line("kept-2") + _record_line("erased-2", "x" * 400), ".jsonl.zst"))]
        ledger.erase(lambda r: r["ext_id"] == "erased-2")
        batches = self._seal(*batch_shas)

        about_path = self.docs_dir / "关于我.md"
        habits_path = self.docs_dir / "我的习惯.md"
        dict_path = self.docs_dir / "词典.md"
        checklist_path = self.docs_dir / "检查清单.md"
        rules_path = self.docs_dir / "删除规则.md"

        self._write_stable_file(about_path, f"# 关于我\n- {CANARY_TEXT} ^f1\n\n{handfile.mark(4)}\n".encode("utf-8"))
        self._write_stable_file(habits_path, f"# 我的习惯\n- 合成习惯 ^h1\n\n{handfile.mark(2)}\n".encode("utf-8"))
        self._write_stable_file(dict_path, f"# 词典\n## 人物\n- 合成代号\n\n{handfile.mark(90)}\n".encode("utf-8"))
        if include_optional_handfiles:
            self._write_stable_file(checklist_path, "# 检查清单\n\n## 清单\n".encode("utf-8"))
            self._write_stable_file(rules_path, "# 删除规则\n\n## 只删图\n".encode("utf-8"))
        else:
            checklist_path.unlink(missing_ok=True)
            rules_path.unlink(missing_ok=True)

        # Synthetic Class C secrets (MUST NEVER be copied or leaked).
        ohttp_key = self.secretary_dir / "ohttp-1-20261201T000000Z.pem"
        apns_key = self.secretary_dir / "apns-sandbox.p8"
        self._write_stable_file(ohttp_key, CANARY_PEM.encode("utf-8"))
        self._write_stable_file(apns_key, CANARY_PEM.encode("utf-8"))
        self._write_stable_file(self.root / ".env", b"LOCAL_HELPER_CLOUD_KEY=CANARY_CLOUD_SECRET_000\n")

        sources = backup.BackupSources(
            blob_dir=self.archive_dir,
            handfiles={
                "about_me": about_path,
                "habits": habits_path,
                "dictionary": dict_path,
                "checklist": checklist_path,
                "erase_rules": rules_path,
            },
            secretary_dir=self.secretary_dir,
            apns_key_files=(apns_key,),
            errand_dir=self.root / "errand",
        )

        views, guards = _catalog_036() if schema_version >= 36 else ((), ())

        contract = self.contract_036 if schema_version >= 36 else self.contract_035
        base_tables = _make_base_tables(contract, schema_version) + extra_tables
        dump_bytes = f"PGDMP-SYNTHETIC-V{schema_version}:{CANARY_TEXT}".encode("utf-8")

        snapshot = backup.DatabaseSnapshot(
            schema_version=schema_version,
            applied_migrations=_applied(schema_version),
            base_tables=base_tables,
            views=(*views, *extra_views),
            guards=guards,
            pending=pending or backup.PendingQueues(),
            ledger_max_seq=120,
            ledger_record_count=95,
            latest_erase_seq=88,
            tombstones_count=2,
            erase_scopes_count=1,
            erased_blobs_count=3,
            synonym_pairs=synonym_pairs,
            sources_count=1,
            sources_cursors_digest=backup.sources_cursors_digest(
                [{"source_id": f"mail:{CANARY_EMAIL}", "record_count": 42, "cursor": {"uid": 100}}]
            ),
            auth_baseline=backup.AuthBaseline(
                devices_count=2,
                revoked_devices_count=1,
                tokens_count=3,
                revoked_tokens_count=1,
                tool_access_count=1,
                permissions_max_seq=17 if schema_version >= 36 else None,
                permissions_count=5 if schema_version >= 36 else None,
                destinations_max_seq=9 if schema_version >= 36 else None,
                destinations_count=2 if schema_version >= 36 else None,
            ),
            blobs=(
                backup.BlobRecord(b1_sha, len(blob1_data)),
                backup.BlobRecord(b2_sha, len(blob2_data)),
                backup.BlobRecord(b3_sha, len(blob3_data)),
            ),
            batches=batches,
            check_batches=partial(backup.check_batches, ledger),
            snapshot_at_utc=snapshot_at_utc,
            memory_export_versions={"chat.fact": 4, "chat.habit": 2},
            dictionary_copy_marks=(90,),
            estimated_dump_bytes=len(dump_bytes),
        )
        return sources, snapshot, dump_bytes

    def _run_backup(self, **overrides) -> backup.BackupReport:
        kwargs = dict(
            destination=self.dest_dir,
            sources=self.sources,
            snapshot_provider=_SyntheticSnapshotProvider(self.snapshot, self.dump_bytes),
            protection=self.protection,
            repo_root=self.repo_root,
            inventory_doc=self.doc_035,
            sql_dir=self.sql_035,
            min_overhead_bytes=4096,
            clock=self.clock,
        )
        kwargs.update(overrides)
        return backup.create_backup(**kwargs)

    # ───────────── Dual 035 & 036 Compatibility (No Hardcoded 29, No Skips) ─────────────

    def test_inventory_contract_exercises_both_035_and_036_and_live_checkout(self) -> None:
        # 1. Normalized 035 contract (always 29 A, 19 B, 5 D, reserved 036 in §2.4).
        self.assertEqual(len(self.contract_035.class_a_tables), 29)
        self.assertEqual(len(self.contract_035.class_b_tables), 19)
        self.assertEqual(len(self.contract_035.class_d_tables), 5)
        self.assertIn("synonyms", self.contract_035.class_a_tables)
        self.assertEqual(self.contract_035.reserved_036_class_a, {"permissions", "destinations"})

        # 2. Normalized 036 contract (always 31 A, 19 B, 5 D, zero duplicate rows).
        self.assertEqual(len(self.contract_036.class_a_tables), 31)
        self.assertEqual(len(self.contract_036.class_b_tables), 19)
        self.assertEqual(len(self.contract_036.class_d_tables), 5)
        self.assertTrue({"permissions", "destinations", "synonyms"} <= self.contract_036.class_a_tables)

        # 3. Re-normalizing an already-036 (#107) inventory doc produces ZERO duplicate rows!
        re_norm_dir = self.root / "renorm_from_107"
        re_norm_dir.mkdir()
        re_035, re_036 = _build_normalized_035_and_036_docs(self.doc_036.read_text("utf-8"), re_norm_dir)
        self.assertEqual(len(backup.load_inventory_contract(re_035).class_a_tables), 29)
        self.assertEqual(len(backup.load_inventory_contract(re_036).class_a_tables), 31)

        # 4. Unmodified live checkout DOC_PATH + SQL_DIR (works on 035 main, incoming #107 036, or partial overlay!).
        live_contract = backup.load_inventory_contract(DOC_PATH)
        live_max_ver, live_sql_tables = backup._sql_dir_tables(SQL_DIR)
        self.assertIn(live_max_ver, backup.SUPPORTED_SCHEMA_VERSIONS)
        self.assertEqual(len(live_contract.class_b_tables), 19)
        self.assertEqual(len(live_contract.class_d_tables), 5)
        self.assertIn(len(live_contract.class_a_tables), (29, 31))
        live_doc_tables = live_contract.class_a_tables | live_contract.class_b_tables | live_contract.class_d_tables
        live_all_known = live_doc_tables | live_contract.reserved_036_class_a
        self.assertTrue(live_sql_tables <= live_all_known)
        self.assertTrue((live_doc_tables - live_sql_tables) <= backup.AUTH_TABLES_036)
        self.assertTrue((live_sql_tables - live_doc_tables) <= live_contract.reserved_036_class_a)
        classified_paths = (
            live_contract.class_a_env_vars
            | live_contract.class_b_env_vars
            | live_contract.class_c_env_vars
            | live_contract.class_d_env_vars
        )
        self.assertTrue(set(PATHS) <= classified_paths)

        # Exercise every supported schema against unmodified live DOC_PATH + SQL_DIR: a backup before `migrate` meets newer scripts.
        for live_ver, exp_inc in ((35, 29), (36, 31), (37, 31)):
            live_src, live_snap, live_dump = self._build_synthetic_fixture(schema_version=live_ver)
            live_prov = _SyntheticSnapshotProvider(live_snap, live_dump)
            bid = f"bk-live-checkout-{live_ver}"
            live_rep = self._run_backup(
                backup_id=bid,
                sources=live_src,
                snapshot_provider=live_prov,
                inventory_doc=DOC_PATH,
                sql_dir=SQL_DIR,
            )
            self.assertEqual(live_rep.state, "verified", live_rep.error_summary)
            assert live_prov.dump_plan is not None
            self.assertEqual(len(live_prov.dump_plan.included_tables), exp_inc)
            self.assertTrue(
                backup.verify_backup(
                    self.dest_dir,
                    backup_id=bid,
                    protection=self.protection,
                    inventory_doc=DOC_PATH,
                    repo_root=self.repo_root,
                ).ok
            )

    def test_035_and_036_authoritative_and_full_matrix_unconditionally(self) -> None:
        # A. 035 doc + 035 DB (authoritative = 29 included / 24 excluded-data; pending screenpipe_ranges recorded).
        snap_sp = replace(self.snapshot, pending=backup.PendingQueues(screenpipe_ranges=3))
        prov_35a = _SyntheticSnapshotProvider(snap_sp, self.dump_bytes)
        rep_35a = self._run_backup(backup_id="bk-035-auth", snapshot_provider=prov_35a, db_scope="authoritative")
        self.assertEqual(rep_35a.state, "verified", rep_35a.error_summary)
        assert prov_35a.dump_plan is not None
        self.assertEqual(len(prov_35a.dump_plan.included_tables), 29)
        self.assertEqual(len(prov_35a.dump_plan.excluded_data_tables), 24)
        self.assertIn("synonyms", prov_35a.dump_plan.included_tables)
        self.assertTrue(any("pending_screenpipe_ranges=3" in n for n in rep_35a.notices))

        mf_35a = json.loads((self.dest_dir / "verified" / "bk-035-auth" / "manifest.json").read_text("utf-8"))
        self.assertFalse(mf_35a["consistent_point"]["destination_revalidation_required"])
        rewritten = [b for b in mf_35a["inventory"]["batches"] if b["rewritten_after_erase"]]
        self.assertEqual(len(rewritten), 1)
        self.assertLess(rewritten[0]["snapshot_byte_size"], rewritten[0]["recorded_byte_size"])

        # B. 035 doc + 035 DB (full = 48 included / 5 D excluded-data).
        prov_35f = _SyntheticSnapshotProvider(self.snapshot, self.dump_bytes)
        rep_35f = self._run_backup(backup_id="bk-035-full", snapshot_provider=prov_35f, db_scope="full")
        self.assertEqual(rep_35f.state, "verified", rep_35f.error_summary)
        assert prov_35f.dump_plan is not None
        self.assertEqual(len(prov_35f.dump_plan.included_tables), 48)
        self.assertEqual(len(prov_35f.dump_plan.excluded_data_tables), 5)

        # C. 035 doc (pre-#107) + 036 DB (permissions/destinations reserved in §2.4, public_visible views).
        src_36, snap_36, dump_36 = self._build_synthetic_fixture(schema_version=36)
        prov_pre = _SyntheticSnapshotProvider(snap_36, dump_36)
        rep_pre = self._run_backup(
            backup_id="bk-036-pre",
            sources=src_36,
            snapshot_provider=prov_pre,
            inventory_doc=self.doc_035,
            sql_dir=self.sql_035,
        )
        self.assertEqual(rep_pre.state, "verified", rep_pre.error_summary)
        assert prov_pre.dump_plan is not None
        self.assertEqual(len(prov_pre.dump_plan.included_tables), 31)
        self.assertTrue({"permissions", "destinations"} <= set(prov_pre.dump_plan.included_tables))
        mf_pre = json.loads((self.dest_dir / "verified" / "bk-036-pre" / "manifest.json").read_text("utf-8"))
        self.assertTrue(mf_pre["consistent_point"]["destination_revalidation_required"])
        self.assertEqual(mf_pre["consistent_point"]["auth_baseline"]["permissions_max_seq"], 17)
        self.assertEqual(mf_pre["consistent_point"]["auth_baseline"]["destinations_max_seq"], 9)
        self.assertEqual(mf_pre["inventory"]["ddl_views_noted"], [f"public_visible.{v}" for v in sorted(authorization.SCOPED)])
        self.assertEqual((len(mf_pre["inventory"]["ddl_guards"]), mf_35a["inventory"]["ddl_guards"]), (24, []))

        # D. 036 doc (post-#107) + 036 DB (both authoritative=31/24 and full=50/5).
        prov_36a = _SyntheticSnapshotProvider(snap_36, dump_36)
        rep_36a = self._run_backup(
            backup_id="bk-036-post-auth",
            sources=src_36,
            snapshot_provider=prov_36a,
            inventory_doc=self.doc_036,
            sql_dir=self.sql_036,
            db_scope="authoritative",
        )
        self.assertEqual(rep_36a.state, "verified", rep_36a.error_summary)
        assert prov_36a.dump_plan is not None
        self.assertEqual(len(prov_36a.dump_plan.included_tables), 31)
        self.assertEqual(len(prov_36a.dump_plan.excluded_data_tables), 24)
        self.assertTrue(
            backup.verify_backup(
                self.dest_dir, backup_id="bk-036-post-auth", protection=self.protection,
                inventory_doc=self.doc_036, repo_root=self.repo_root,
            ).ok
        )

        prov_36f = _SyntheticSnapshotProvider(snap_36, dump_36)
        rep_36f = self._run_backup(
            backup_id="bk-036-post-full",
            sources=src_36,
            snapshot_provider=prov_36f,
            inventory_doc=self.doc_036,
            sql_dir=self.sql_036,
            db_scope="full",
        )
        self.assertEqual(rep_36f.state, "verified", rep_36f.error_summary)
        assert prov_36f.dump_plan is not None
        self.assertEqual(len(prov_36f.dump_plan.included_tables), 50)
        self.assertEqual(len(prov_36f.dump_plan.excluded_data_tables), 5)

        # E. 036 doc (post-#107) + 035 DB (backward compat against an un-migrated 035 DB).
        prov_36_on_35 = _SyntheticSnapshotProvider(self.snapshot, self.dump_bytes)
        rep_36_on_35 = self._run_backup(
            backup_id="bk-035-with-036-doc",
            snapshot_provider=prov_36_on_35,
            inventory_doc=self.doc_036,
            sql_dir=self.sql_036,
        )
        self.assertEqual(rep_36_on_35.state, "verified", rep_36_on_35.error_summary)
        assert prov_36_on_35.dump_plan is not None
        self.assertEqual(len(prov_36_on_35.dump_plan.included_tables), 29)

    def test_unknown_or_unsupported_inventory_never_silently_succeeds(self) -> None:
        _, snap_unk_tbl, dump_b = self._build_synthetic_fixture(
            schema_version=35, extra_tables=(("public", "rogue_unclassified_table"),)
        )
        self.assertEqual(
            self._run_backup(backup_id="bk-unk-tbl", snapshot_provider=_SyntheticSnapshotProvider(snap_unk_tbl, dump_b)).error_code,
            "UNKNOWN_INVENTORY_TABLE",
        )

        _, snap_nonpub, _ = self._build_synthetic_fixture(
            schema_version=36, extra_tables=(("public_visible", "rogue_base_table"),)
        )
        self.assertEqual(
            self._run_backup(backup_id="bk-nonpub", snapshot_provider=_SyntheticSnapshotProvider(snap_nonpub, dump_b)).error_code,
            "UNKNOWN_INVENTORY_TABLE",
        )

        # Premature public_visible view on 035 OR unknown view on 036 -> rejected.
        _, snap_view_35, _ = self._build_synthetic_fixture(schema_version=35, extra_views=(("public_visible", "records"),))
        self.assertEqual(
            self._run_backup(backup_id="bk-view-35", snapshot_provider=_SyntheticSnapshotProvider(snap_view_35, dump_b)).error_code,
            "UNKNOWN_INVENTORY_VIEW",
        )
        _, snap_view_36, _ = self._build_synthetic_fixture(schema_version=36, extra_views=(("public", "rogue_view"),))
        self.assertEqual(
            self._run_backup(backup_id="bk-view-36", snapshot_provider=_SyntheticSnapshotProvider(snap_view_36, dump_b)).error_code,
            "UNKNOWN_INVENTORY_VIEW",
        )

        for bad_ver in (34, 38):
            snap_bad = replace(self.snapshot, schema_version=bad_ver, applied_migrations=tuple(range(1, bad_ver + 1)))
            self.assertEqual(
                self._run_backup(backup_id=f"bk-ver-{bad_ver}", snapshot_provider=_SyntheticSnapshotProvider(snap_bad, dump_b)).error_code,
                "UNSUPPORTED_SCHEMA_VERSION",
            )

        _, snap_36, _ = self._build_synthetic_fixture(schema_version=36)
        snap_part_36 = replace(snap_36, base_tables=tuple(t for t in snap_36.base_tables if t != ("public", "destinations")))
        self.assertEqual(
            self._run_backup(backup_id="bk-part-36", snapshot_provider=_SyntheticSnapshotProvider(snap_part_36, dump_b)).error_code,
            "MISSING_INVENTORY_TABLE",
        )

        # Build misclassified doc from normalized doc_035 so permissions is ONLY in Class B (not duplicated!).
        bad_doc = self.root / "bad_inventory_auth_in_b.md"
        bad_doc.write_text(
            _inject_md_rows(self.doc_035.read_text("utf-8"), "2.2 B 类", ["| `permissions` | `036` | wrong | wrong |"]),
            encoding="utf-8",
        )
        self.assertEqual(self._run_backup(backup_id="bk-bad-doc", inventory_doc=bad_doc).error_code, "INVENTORY_CONTRACT_ERROR")

    def _reseal_version(self, raw: str, version: object, **point: object) -> backup.VerifyReport:
        """What verification says of this manifest while it claims another schema version, with every hash in order."""
        doc = json.loads(raw)
        if type(version) is int:
            doc["consistent_point"]["applied_migrations"] = [*(v for v in doc["consistent_point"]["applied_migrations"] if v < version), version]
        doc["consistent_point"].update(schema_version=version, **point)
        self._reseal(doc)
        seen = self._verify("bk-a")
        self._reseal(json.loads(raw))
        return seen

    def test_a_version_means_the_same_to_creation_and_to_verification(self) -> None:
        self.assertEqual(backup.SUPPORTED_SCHEMA_VERSIONS, {35, 36, 37})
        decided = {"permissions_max_seq", "permissions_count", "destinations_max_seq", "destinations_count"}
        for version, doc_path, sql_dir in self.layouts:
            self._restore_media({})
            src, snap, dump = self._build_synthetic_fixture(schema_version=version)

            def _create(changed: backup.DatabaseSnapshot, backup_id: str, inventory: Path = doc_path) -> backup.BackupReport:
                return self._run_backup(backup_id=backup_id, sources=src, inventory_doc=inventory, sql_dir=sql_dir,
                                        snapshot_provider=_SyntheticSnapshotProvider(changed, dump))

            self.assertEqual(_create(snap, "bk-a").state, "verified")
            raw = (self.dest_dir / "verified/bk-a/manifest.json").read_text("utf-8")
            point = json.loads(raw)["consistent_point"]
            self.assertEqual((point["schema_version"], point["destination_revalidation_required"], decided & point["auth_baseline"].keys()),
                             (version, version >= 36, decided if version >= 36 else set()))
            self.assertTrue(self._reseal_version(raw, version).ok)

            # A version without rules is unknown to both, whichever known layout it comes with.
            for unknown in (34, 38, 99):
                with self.subTest(version, unknown=unknown):
                    rep = _create(replace(snap, schema_version=unknown, applied_migrations=(*(v for v in snap.applied_migrations if v < unknown), unknown)), f"bk-{unknown}")
                    self.assertEqual((rep.error_code, rep.known_good_backup_id), ("UNSUPPORTED_SCHEMA_VERSION", "bk-a"))
                    self.assertEqual(self._reseal_version(raw, unknown).error_code, "UNSUPPORTED_SCHEMA_VERSION")
            for junk in (str(version), CANARY_TEXT, None, True, float(version)):
                with self.subTest(version, junk=junk):
                    seen = self._reseal_version(raw, junk)
                    self.assertFalse(seen.ok)
                    self.assertNotIn(CANARY_TEXT, json.dumps(seen.to_dict()))

            # One supported layout under the number of another one.
            for other in (36, 37) if version == 35 else (35,):
                with self.subTest(version, claims=other):
                    rep = _create(replace(snap, schema_version=other, applied_migrations=_applied(other)), f"bk-other-{other}")
                    self.assertEqual(rep.error_code, "MISSING_INVENTORY_TABLE" if other >= 36 else "UNKNOWN_INVENTORY_TABLE")
                    self.assertFalse(self._reseal_version(raw, other).ok)
                    self.assertFalse(self._reseal_version(raw, other, destination_revalidation_required=other >= 36).ok)

            # Each fact that belongs to the version counts by itself.
            changes: list[tuple[str, dict]] = [("L1_MISSING_REVALIDATION_FLAG", {"destination_revalidation_required": version < 36})]
            for key in sorted(decided):
                baseline = {k: v for k, v in point["auth_baseline"].items() if k != key} if version >= 36 else {**point["auth_baseline"], key: 0}
                changes.append(("MANIFEST_INVALID", {"auth_baseline": baseline}))
            for code, change in changes:
                with self.subTest(version, change=change):
                    self.assertEqual(self._reseal_version(raw, version, **change).error_code, code)

        # An inventory that does not put the two tables in Class A covers 035 and nothing newer, for both sides.
        text = self.doc_035.read_text("utf-8")
        reserved = _section_slice(text, "2.4 与 #32")
        silent = self.root / "inventory_without_036.md"
        silent.write_text(text.replace(reserved, reserved.replace("A 类", "待定")), encoding="utf-8")
        self.assertEqual(_create(snap, "bk-silent", silent).error_code, "INVENTORY_CONTRACT_ERROR")
        self.assertEqual(backup.verify_backup(self.dest_dir, inventory_doc=silent, repo_root=self.repo_root).error_code, "INVENTORY_CONTRACT_ERROR")
        self.assertTrue(self._verify().ok)
        self.assertEqual(self._run_backup(backup_id="bk-035", inventory_doc=silent).state, "verified")

    # ───────────── What enforces the decisions of migration 036 ─────────────

    def _altered_036(self) -> list[tuple[str, tuple, tuple, str]]:
        """(what is wrong, the views, the guards, what create reports) for databases that say 036 without having what it creates."""
        views, guards = _catalog_036()
        view, without = ("public_visible", "records"), tuple(v for v in views if v[1] != "records")
        by_name = {g.split(":")[0]: g for g in guards}
        records, maker = by_name["view public_visible.records"], by_name["function public.scope_chunks() returns void"]
        trigger, stop = by_name["trigger permissions_append_only on public.permissions"], by_name["function public.decisions_append_only() returns trigger"]

        def _without(guard: str, *instead: str) -> tuple[str, ...]:
            return (*(g for g in guards if g != guard), *instead)

        gone, extra, altered = "MISSING_INVENTORY_VIEW", "UNKNOWN_INVENTORY_VIEW", "AUTHORIZATION_GUARD_MISMATCH"
        return [
            ("no views at all", (), guards, gone), ("one view gone", without, guards, gone),
            ("renamed, same count", (*without, ("public_visible", "record")), guards, extra), ("other schema", (*without, ("public", "records")), guards, extra),
            ("only the prefix fits", (*without, ("public", "public_visible_records")), guards, extra),
            ("one too many", (*views, ("public_visible", "extra")), guards, extra), ("listed twice", (*views, view), guards, extra),
            ("one twice for another", (*without, without[0]), guards, extra),
            ("no guards", views, (), altered), ("trigger gone", views, _without(trigger), altered),
            ("trigger disabled", views, _without(trigger, trigger.replace("enabled", "disabled")), altered),
            ("trigger that skips changes", views, _without(trigger, trigger.replace("every-change", "some-changes")), altered),
            ("trigger renamed", views, _without(trigger, trigger.replace("permissions_append_only", "other")), altered),
            ("trigger calls something else", views, _without(trigger, trigger.replace("decisions_append_only", "harmless")), altered),
            ("one trigger twice, the other gone", views, _without(trigger, by_name["trigger destinations_append_only on public.destinations"]), altered),
            ("function gone", views, _without(maker), altered), ("function in another schema", views, _without(maker, maker.replace("public.", "other.")), altered),
            ("second function of that name", views, (*guards, maker.replace("()", "(x integer)")), altered),
            ("function that stops nothing", views, _without(stop, stop.replace("acf8544e", "00000000")), altered),
            ("view without its limit", views, _without(records, "view public_visible.records: public.records"), altered),
        ]

    def _verified(self, version: int):
        """A verified backup of this version at an empty destination, and how to make the next one."""
        _, doc_path, sql_dir = self.layouts[version - 35]
        self._restore_media({})
        src, snap, dump = self._build_synthetic_fixture(schema_version=version)

        def _run(changed: backup.DatabaseSnapshot, **more) -> backup.BackupReport:
            return self._run_backup(**{"sources": src, "inventory_doc": doc_path, "sql_dir": sql_dir,
                                       "snapshot_provider": _SyntheticSnapshotProvider(changed, dump), **more})
        self.assertEqual(_run(snap, backup_id="bk-a").state, "verified")
        return snap, _run

    def test_036_and_037_must_have_exactly_the_views_functions_and_triggers_of_036(self) -> None:
        views, guards = _catalog_036()
        self.assertEqual((len(views), len(guards)), (19, 19 + 3 + 2))
        for version in (36, 37):
            self.assertEqual(backup._authorization_ddl(version), ([f"{s}.{v}" for s, v in views], list(guards)))
        self.assertEqual(backup._authorization_ddl(35), ([], []))
        self.assertLessEqual({v for _, v in views}, set(authorization.SCOPED))       # the names that scoped reads look for

        for version in (36, 37):
            snap, run = self._verified(version)
            kept = _tree(self.dest_dir)
            for n, (label, seen_views, seen_guards, code) in enumerate(self._altered_036()):
                with self.subTest(label, version=version):
                    rep = run(replace(snap, views=seen_views, guards=seen_guards), backup_id=f"bk-{n}")
                    self.assertEqual((rep.state, rep.error_code, rep.known_good_backup_id, rep.known_good_preserved), ("failed", code, "bk-a", True))
                    self.assertTrue({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")} == kept, "the previous backup changed")

        # 035 has none of these objects. One that is there anyway is not explained by its migrations.
        early = replace(self.snapshot, guards=guards[:1])
        self.assertEqual(self._run_backup(backup_id="bk-early", snapshot_provider=_SyntheticSnapshotProvider(early, self.dump_bytes)).error_code,
                         "AUTHORIZATION_GUARD_MISMATCH")

    def test_a_manifest_must_list_exactly_what_enforces_the_decisions(self) -> None:
        for version in (36, 37):
            self._verified(version)
            raw = (self.dest_dir / "verified/bk-a/manifest.json").read_text("utf-8")
            for label, views, guards, _ in self._altered_036():
                with self.subTest(label, version=version):        # every recorded hash is in order, only the statement is wrong
                    doc = json.loads(raw)
                    doc["inventory"].update(ddl_views_noted=[f"{s}.{v}" for s, v in views], ddl_guards=list(guards))
                    self._reseal(doc)
                    self.assertEqual([i.code for i in self._verify().issues], ["L1_AUTHORIZATION_DDL_MISMATCH"])
            self._reseal(json.loads(raw))
            self.assertTrue(self._verify().ok, self._verify().issues)

    def test_037_is_backed_up_by_the_rules_of_036_and_038_by_none(self) -> None:
        """037 may share the rules of 036 only while it adds nothing but a column to Class B tables. No later number is taken for it."""
        script, column = re.sub(r"--[^\n]*", "", (SQL_DIR / "037_inputs.sql").read_text("utf-8")), r"ALTER TABLE (\w+)\s+ADD COLUMN inputs jsonb;"
        changed = set(re.findall(column, script))
        self.assertEqual((re.sub(column, "", script).strip(), changed), ("", {"screen_descriptions", "screen_summaries"}))
        self.assertLessEqual(changed, self.contract_036.class_b_tables)

        _, run_036 = self._verified(36)
        src, snap, dump = self._build_synthetic_fixture(schema_version=37)

        def _run(backup_id: str, seen: backup.DatabaseSnapshot = snap, sql_dir: Path = self.sql_037, **more) -> backup.BackupReport:
            return run_036(seen, backup_id=backup_id, sources=src, sql_dir=sql_dir, snapshot_provider=_SyntheticSnapshotProvider(seen, dump), **more)

        def _read(rel: str) -> dict:
            return json.loads((self.dest_dir / rel).read_text("utf-8"))

        before = _read("verified/bk-a/manifest.json")
        for scope, included in (("authoritative", 31), ("full", 31 + 19)):
            with self.subTest(scope):
                rep = _run(f"bk-{scope}", db_scope=scope)
                self.assertEqual((rep.state, rep.schema_version), ("verified", 37), rep.error_summary)
                manifest, head = _read(f"verified/bk-{scope}/manifest.json"), _read("current.json")
                self.assertEqual([d["schema_version"] for d in (manifest["consistent_point"], _read(f"verified/bk-{scope}/state.json"), head)], [37] * 3)
                self.assertEqual((head["backup_id"], len(manifest["inventory"]["tables_included"])), (f"bk-{scope}", included))
                self.assertEqual(changed & {*manifest["inventory"]["tables_included"]}, changed if scope == "full" else set())       # `inputs` goes where its table goes
                for part, key in (("inventory", "ddl_views_noted"), ("inventory", "ddl_guards"), ("consistent_point", "auth_baseline"),
                                  ("consistent_point", "destination_revalidation_required")):
                    self.assertEqual(manifest[part][key], before[part][key])
                for backup_id in (None, "bk-a", f"bk-{scope}"):        # the copy from before the upgrade still reads
                    self.assertTrue(self._verify(backup_id).ok, backup_id)

        kept = _tree(self.dest_dir)
        newer = self.root / "sql_038"
        shutil.copytree(self.sql_037, newer)
        (newer / "038_synthetic.sql").write_text("ALTER TABLE screen_summaries ADD COLUMN more jsonb;\n", encoding="utf-8")
        later = replace(snap, schema_version=38, applied_migrations=(*snap.applied_migrations, 38))
        for n, (label, seen, sql_dir) in enumerate((("the database", later, self.sql_037), ("the scripts", snap, newer), ("both", later, newer))):
            with self.subTest(newer=label):
                rep = _run(f"bk-{n}", seen, sql_dir)
                self.assertEqual((rep.state, rep.error_code, rep.known_good_backup_id, rep.known_good_preserved),
                                 ("failed", "UNSUPPORTED_SCHEMA_VERSION", "bk-full", True))
                self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, kept)

    # ───────────── Single Verified Encrypted-Volume Protection Path ─────────────

    def test_single_verified_encrypted_volume_protection_and_unknown_modes_fail_closed(self) -> None:
        # 1. Unknown / removed bespoke protection modes MUST fail closed on create.
        for bad_mode in ("aead-aes256-gcm", "openssl-aes256-cbc-hmac", "none", "custom", ""):
            rep = self._run_backup(
                backup_id=f"bk-badprot-{len(bad_mode)}",
                protection=backup.ProtectionConfig(mode=bad_mode, volume_probe=_verified_volume_probe),
            )
            self.assertEqual(rep.state, "failed")
            self.assertEqual(rep.error_code, "UNSUPPORTED_PROTECTION")

        # 2. Missing volume_probe MUST fail closed (never silently probes host volumes!).
        rep_no_probe = self._run_backup(backup_id="bk-noprobe", protection=backup.ProtectionConfig(mode="encrypted-volume"))
        self.assertEqual(rep_no_probe.state, "failed")
        self.assertEqual(rep_no_probe.error_code, "VOLUME_PROTECTION_UNVERIFIED")

        # 3. Unencrypted, unknown mechanism, or failing probe MUST fail closed.
        def _boom(_: Path) -> backup.VolumeEncryptionStatus:
            raise RuntimeError("probe error")

        for label, probe in (
            ("unenc", lambda _: backup.VolumeEncryptionStatus(False, "unencrypted-apfs")),
            ("unknown-mech", lambda _: backup.VolumeEncryptionStatus(True, "unknown")),
            ("blank-mech", lambda _: backup.VolumeEncryptionStatus(True, "   ")),
            ("crash", _boom),
        ):
            r = self._run_backup(backup_id=f"bk-vol-{label}", protection=backup.ProtectionConfig(mode="encrypted-volume", volume_probe=probe))
            self.assertEqual(r.state, "failed")
            self.assertEqual(r.error_code, "UNPROTECTED_DESTINATION")

        # 4. Verified encrypted volume succeeds and passes both probed and standalone L1/L2 verification.
        rep_ok = self._run_backup(backup_id="bk-encvol-ok")
        self.assertEqual(rep_ok.state, "verified", rep_ok.error_summary)
        v_probed = backup.verify_backup(
            self.dest_dir, backup_id="bk-encvol-ok", protection=self.protection,
            inventory_doc=self.doc_035, repo_root=self.repo_root,
        )
        self.assertTrue(v_probed.ok, v_probed.issues)
        self.assertTrue(v_probed.volume_verified)
        self.assertEqual(v_probed.files_checked, 11)

        v_standalone = backup.verify_backup(
            self.dest_dir, backup_id="bk-encvol-ok", inventory_doc=self.doc_035, repo_root=self.repo_root
        )
        self.assertTrue(v_standalone.ok, v_standalone.issues)
        self.assertFalse(v_standalone.volume_verified)
        self.assertTrue(any("volume_encryption_not_reprobed" in n for n in v_standalone.notices))

        # 5. Unknown protection passed to verify_backup OR tampered inside manifest fails closed.
        v_bad_arg = backup.verify_backup(
            self.dest_dir,
            backup_id="bk-encvol-ok",
            protection=backup.ProtectionConfig(mode="custom-enc", volume_probe=_verified_volume_probe),
            inventory_doc=self.doc_035,
            repo_root=self.repo_root,
        )
        self.assertFalse(v_bad_arg.ok)
        self.assertEqual(v_bad_arg.error_code, "UNSUPPORTED_PROTECTION")

        clone = self.root / "clone_bad_prot_manifest"
        shutil.copytree(self.dest_dir, clone)
        vdir = clone / "verified" / "bk-encvol-ok"
        mf = json.loads((vdir / "manifest.json").read_text("utf-8"))
        mf["protection"] = {"mode": "aead-aes256-gcm"}
        new_mf_bytes = backup._canonical_json(mf) + b"\n"
        (vdir / "manifest.json").write_bytes(new_mf_bytes)
        (vdir / "manifest.sha256").write_text(_sha256_bytes(new_mf_bytes) + "\n", encoding="utf-8")
        v_tampered = backup.verify_backup(clone, backup_id="bk-encvol-ok", inventory_doc=self.doc_035, repo_root=self.repo_root)
        self.assertFalse(v_tampered.ok)
        self.assertEqual(v_tampered.error_code, "UNSUPPORTED_PROTECTION")

        # 6. Pure synthetic plist parser check (zero diskutil execution on host volumes!).
        st_fv = backup.parse_diskutil_encryption_plist(plistlib.dumps({"FileVault": True, "Encryption": False}))
        self.assertEqual(st_fv, backup.VolumeEncryptionStatus(True, "filevault"))
        # Hardware "encrypted at rest" with FileVault off is not protection by a passphrase (diskutil(8)).
        st_rest = backup.parse_diskutil_encryption_plist(plistlib.dumps({"FileVault": False, "Encryption": True}))
        self.assertEqual(st_rest, backup.VolumeEncryptionStatus(False, "encrypted-at-rest-without-filevault"))
        st_plain = backup.parse_diskutil_encryption_plist(plistlib.dumps({"FileVault": False, "Encryption": False}))
        self.assertFalse(st_plain.encrypted)
        st_str = backup.parse_diskutil_encryption_plist(plistlib.dumps({"FileVault": "Yes", "Encryption": "No"}))
        self.assertFalse(st_str.encrypted)
        st_bad = backup.parse_diskutil_encryption_plist(b"not-a-plist")
        self.assertFalse(st_bad.encrypted)

    def _overview(self) -> dict:
        return backup.inspect_destination(self.dest_dir, repo_root=self.repo_root)

    def _run_losing_disk(self, backup_id: str, stage: str = "after_current_replace", *, once: bool = False, crash: bool = False, head_stuck: bool = False) -> backup.BackupReport:
        """A backup whose destination folder cannot be synced from this stage on. once: only the next time. head_stuck: nor current.json replaced."""
        real_sync, real_replace, lost, fired = backup.sync, os.replace, [False], [0]

        def _hook(name: str, _d: Path) -> None:
            if name == stage:
                lost[0] = True
                if crash:
                    raise OSError(errno.EIO, "synthetic crash")

        def _sync(path: str | Path) -> None:
            if lost[0] and Path(path).resolve() == self.dest_dir.resolve():
                lost[0], fired[0] = not once, fired[0] + 1
                raise OSError(errno.EIO, "synthetic sync failure")
            real_sync(path)

        def _replace(src, dst, **kwargs) -> None:
            if lost[0] and head_stuck and dst == "current.json":
                raise OSError(errno.EROFS, "synthetic read-only volume")
            real_replace(src, dst, **kwargs)

        with mock.patch.object(backup, "sync", _sync), mock.patch.object(os, "replace", _replace):
            rep = self._run_backup(backup_id=backup_id, on_stage=_hook)
        self.assertTrue(fired[0], "the injected failure did not trigger")
        self.assertEqual(rep.state, "failed")
        return rep

    def test_one_shot_sync_error_after_current_replace_rolls_back_to_previous_head(self) -> None:
        for previous in (None, "bk-a"):       # the first backup ever, and one with a good head
            with self.subTest(previous=previous):
                if previous:
                    self.assertEqual(self._run_backup(backup_id=previous).state, "verified")
                rep = self._run_losing_disk(f"bk-after-{previous}", once=True)
                self.assertEqual((rep.error_stage, rep.known_good_backup_id, rep.known_good_preserved, rep.recovery_required), ("publish", previous, True, False))
                overview = self._overview()
                self.assertEqual((overview["current"] or {}).get("backup_id"), previous)
                self.assertEqual((overview["recovery_required"], overview["verified"]), (False, [previous] if previous else []))
                self.assertIn(f"bk-after-{previous}", overview["failed"])
                self.assertFalse((self.dest_dir / "publish.json").exists())
                self.assertEqual(self._verify().ok, previous is not None)

    def test_persistent_sync_error_after_current_replace_marks_ambiguous_and_recovers_on_restart(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        rep = self._run_losing_disk("bk-b")
        # The way back could not be made durable, so the report must not say that the good backup is current.
        self.assertEqual((rep.error_code, rep.known_good_preserved, rep.recovery_required, rep.known_good_backup_id), ("PUBLICATION_AMBIGUOUS", False, True, "bk-a"))
        self.assertTrue((self.dest_dir / "publish.json").is_file())

        # After a restart with a healthy disk, everything that relies on the head refuses until it is recovered.
        overview = self._overview()
        self.assertEqual((overview["head_status"], overview["recovery_required"]), ("ambiguous", True))
        self.assertEqual([overview["publication_pending"][k] for k in ("backup_id", "previous_backup_id")], ["bk-b", "bk-a"])
        self.assertEqual((self._verify().error_code, self._verify("bk-b").error_code), ("PUBLICATION_AMBIGUOUS", "PUBLICATION_AMBIGUOUS"))
        blocked = self._run_backup(backup_id="bk-blocked")
        self.assertEqual((blocked.error_code, blocked.recovery_required), ("PUBLICATION_AMBIGUOUS", True))
        by_id = self._verify("bk-a")
        self.assertTrue(by_id.ok and any("publication_pending" in n for n in by_id.notices), by_id.issues)

        rec = self._recover("rollback")
        self.assertEqual((rec["ok"], rec["status"], rec["active_backup_id"], rec["recovery_required"]), (True, "rolled_back", "bk-a", False))
        overview = self._overview()
        self.assertEqual((overview["head_status"], overview["current"]["backup_id"], overview["verified"], overview["failed"]), ("ok", "bk-a", ["bk-a"], ["bk-b"]))
        self.assertTrue(self._verify().ok)
        self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

        # The head itself is stuck at the failed run: the report still says so, and rollback mends it.
        rep = self._run_losing_disk("bk-d", head_stuck=True)
        self.assertEqual(json.loads((self.dest_dir / "current.json").read_text("utf-8"))["backup_id"], "bk-d")
        self.assertEqual((rep.error_code, rep.known_good_preserved, rep.recovery_required), ("PUBLICATION_AMBIGUOUS", False, True))
        self.assertEqual(self._verify().error_code, "PUBLICATION_AMBIGUOUS")
        self.assertEqual(self._recover("rollback")["active_backup_id"], "bk-c")
        self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-c"))

    def test_interrupted_publication_completes_only_when_the_new_run_is_whole(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        self.assertEqual(self._run_losing_disk("bk-b", "after_promote_move", crash=True).error_code, "PUBLICATION_AMBIGUOUS")
        dump = self.dest_dir / "verified/bk-b/payload/db/snapshot.pgdump"
        _flip_single_byte(dump)
        before = _tree(self.dest_dir)
        with self.assertRaises(backup.BackupFailure) as cm:
            self._recover("complete")
        self.assertEqual(cm.exception.code, "PUBLICATION_CANNOT_COMPLETE")
        self.assertEqual(_tree(self.dest_dir), before)
        _flip_single_byte(dump)
        done = self._recover("complete")
        self.assertEqual((done["status"], done["active_backup_id"]), ("completed", "bk-b"))
        self.assertFalse((self.dest_dir / "publish.json").exists())
        self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-b"))

    # ───────────── Orphans in writing/: foreign and symlinked paths are never touched ─────────────

    def test_orphan_reconciliation_fails_closed_and_retains_foreign_unproven_and_symlinked_paths(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        writing, outside = self.dest_dir / "writing", self.root / "outside"
        (outside / "payload").mkdir(parents=True)
        (outside / "payload" / "precious.txt").write_bytes(b"PRECIOUS-EXTERNAL-DATA")

        def _job(name: str, files: dict[str, bytes], **state) -> Path:
            for rel, data in files.items():
                (writing / name / "payload" / rel).parent.mkdir(parents=True, exist_ok=True)
                (writing / name / "payload" / rel).write_bytes(data)
            (writing / name / "payload").mkdir(parents=True, exist_ok=True)
            (writing / name / "state.json").write_text(json.dumps({
                "backup_format_version": 1, "managed_by": backup.MANAGED_BY, "destination_fingerprint": backup._destination_fingerprint(self.dest_dir.resolve()),
                "backup_id": name, "state": "writing", **state}), encoding="utf-8")
            return writing / name

        plants = {
            "a folder without state.json": lambda: (_job("not-a-job", {"unrelated.txt": b"KEEP"}) / "state.json").unlink(),
            "a symlink to a folder elsewhere": lambda: (writing / "bk-link").symlink_to(outside),
            "a symlink inside a real job": lambda: (_job("bk-inner", {}) / "payload" / "db").symlink_to(outside),
            "a job of another destination": lambda: _job("bk-other", {"db/snapshot.pgdump": b"KEEP"}, destination_fingerprint="0" * 16),
            "a stray file": lambda: (writing / "notes.txt").write_bytes(b"KEEP"),
        }
        for label, plant in plants.items():
            with self.subTest(label):
                shutil.rmtree(writing, ignore_errors=True)
                writing.mkdir()
                plant()
                before, outer = _tree(self.dest_dir, folders=True), _tree(outside, folders=True)
                with self.assertRaises(backup.BackupFailure) as cm:
                    backup.reconcile_interrupted(self.dest_dir, repo_root=self.repo_root)
                self.assertEqual(cm.exception.code, "FOREIGN_WRITING_ENTRY")
                rep = self._run_backup(backup_id="bk-blocked")
                self.assertEqual((rep.error_code, rep.known_good_backup_id, rep.known_good_preserved), ("FOREIGN_WRITING_ENTRY", "bk-a", True))
                self.assertEqual(self._overview()["unknown_writing_entries"], 1)
                self.assertEqual((_tree(self.dest_dir, folders=True), _tree(outside, folders=True)), (before, outer))

        # Control: a real orphan is moved to failed/. Without a manifest nobody can say whose its files are, whatever they are called, so all go along.
        shutil.rmtree(writing)
        files = {"db/snapshot.pgdump": b"half-written", "db/.part-abc123": b"temp-part", "unrelated.txt": b"KEEP"}
        _job("bk-orphan", files, stage="write_db", started_at_utc="2026-12-29T09:50:00Z")
        (_job("bk-empty", {}) / "payload/db").mkdir()
        self.assertEqual(backup.reconcile_interrupted(self.dest_dir, repo_root=self.repo_root), ("bk-empty", "bk-orphan"))
        self.assertEqual((list(writing.iterdir()), self._in_run("failed/bk-orphan")), ([], {f"payload/{rel}": data for rel, data in files.items()}))
        self.assertEqual((self._overview()["failed"], self._overview()["failed_with_payload"]), (["bk-empty", "bk-orphan"], ["bk-orphan"]))       # folders alone are nothing to keep
        self.assertTrue((self.dest_dir / "failed/bk-orphan/failure_report.json").is_file())

    # ───────────── Conservative Snapshot Coordinate & Freeze Through Verification ─────────────

    def test_snapshot_time_is_conservative_and_deletion_freeze_held_through_verification(self) -> None:
        # 1. Clock advances +600s during copy/verify; intervening delete at 10:01:00Z!
        fake_clock = _FakeClock(datetime(2026, 12, 29, 10, 0, 0, tzinfo=timezone.utc))
        snap_slightly_later = replace(self.snapshot, snapshot_at_utc="2026-12-29T10:00:02Z")
        freeze = _StrictFreezeGuard()
        observed_freeze_at_stage: dict[str, tuple[bool, bool]] = {}

        def _stage_observer(stage_name: str, _d: Path) -> None:
            observed_freeze_at_stage[stage_name] = (freeze.active, freeze.exited)
            if stage_name == "write_blobs":
                fake_clock.advance(300)  # 10:05:00Z (well after intervening 10:01:00Z delete/revocation)
            elif stage_name == "write_manifest":
                fake_clock.advance(180)  # 10:08:00Z
            elif stage_name == "before_verify":
                fake_clock.advance(120)  # 10:10:00Z

        rep = self._run_backup(
            backup_id="bk-online-coord",
            mode="online",
            deletion_freeze=freeze,
            snapshot_provider=_SyntheticSnapshotProvider(snap_slightly_later, self.dump_bytes),
            on_stage=_stage_observer,
            clock=fake_clock,
        )
        self.assertEqual(rep.state, "verified", rep.error_summary)
        self.assertTrue(freeze.entered and freeze.exited)

        # Deletion freeze MUST remain active through before_verify and ONLY exit before promotion!
        for stg in ("consistent_point", "write_db", "write_blobs", "write_batches", "write_handfiles", "write_manifest", "before_verify"):
            self.assertEqual(observed_freeze_at_stage[stg], (True, False), f"freeze not active at {stg}")
        self.assertEqual(observed_freeze_at_stage["before_promote"], (False, True))

        # Conservative snapshot_at_utc MUST equal min(10:00:02Z, 10:00:00Z) = 10:00:00Z (< 10:01:00Z delete)!
        intervening_delete_utc = "2026-12-29T10:01:00Z"
        mf = json.loads((self.dest_dir / "verified" / "bk-online-coord" / "manifest.json").read_text("utf-8"))
        cur = json.loads((self.dest_dir / "current.json").read_text("utf-8"))
        self.assertEqual(mf["consistent_point"]["snapshot_at_utc"], "2026-12-29T10:00:00Z")
        self.assertEqual(cur["snapshot_at_utc"], "2026-12-29T10:00:00Z")
        self.assertEqual(rep.snapshot_at_utc, "2026-12-29T10:00:00Z")
        self.assertLess(mf["consistent_point"]["snapshot_at_utc"], intervening_delete_utc)
        self.assertEqual(cur["verified_at_utc"], "2026-12-29T10:10:00Z")

        # 2. If DB snapshot_at_utc is EARLIER than guard_entered (09:59:50Z < 10:10:00Z), keep the earlier 09:59:50Z!
        snap_earlier = replace(self.snapshot, snapshot_at_utc="2026-12-29T09:59:50Z")
        rep_early = self._run_backup(
            backup_id="bk-early-coord",
            snapshot_provider=_SyntheticSnapshotProvider(snap_earlier, self.dump_bytes),
            clock=fake_clock,
        )
        self.assertEqual(rep_early.state, "verified", rep_early.error_summary)
        self.assertEqual(rep_early.snapshot_at_utc, "2026-12-29T09:59:50Z")

        # 3. Dropping freeze right at before_verify MUST fail closed (DELETION_FREEZE_LOST) and preserve bk-early-coord!
        freeze_drop = _StrictFreezeGuard()

        def _drop_at_verify(stage_name: str, _d: Path) -> None:
            if stage_name == "before_verify":
                freeze_drop.drop()

        rep_lost = self._run_backup(
            backup_id="bk-freeze-lost",
            mode="online",
            deletion_freeze=freeze_drop,
            on_stage=_drop_at_verify,
        )
        self.assertEqual(rep_lost.state, "failed")
        self.assertEqual(rep_lost.error_code, "DELETION_FREEZE_LOST")
        self.assertEqual(rep_lost.known_good_backup_id, "bk-early-coord")
        self.assertEqual(
            self._overview()["current"]["backup_id"],
            "bk-early-coord",
        )

        # 4. Missing or inactive freeze guard fails closed; post-snapshot files ignored; source mutation caught.
        self.assertEqual(self._run_backup(backup_id="bk-nofreeze", mode="online").error_code, "DELETION_FREEZE_REQUIRED")
        self.assertEqual(
            self._run_backup(backup_id="bk-inactive-freeze", mode="online", deletion_freeze=_StrictFreezeGuard(activate_on_enter=False)).error_code,
            "DELETION_FREEZE_REQUIRED",
        )

        extra_data = b"concurrent-post-snapshot-blob"
        extra_sha = _sha256_bytes(extra_data)

        def _write_post_snap(stage_name: str, _d: Path) -> None:
            if stage_name == "write_blobs":
                self._write_stable_file(self.archive_dir / blob_key(extra_sha), extra_data)

        rep_conc = self._run_backup(
            backup_id="bk-online-ignore-extra", mode="online", deletion_freeze=_StrictFreezeGuard(), on_stage=_write_post_snap
        )
        self.assertEqual(rep_conc.state, "verified", rep_conc.error_summary)
        mf_conc = json.loads((self.dest_dir / "verified" / "bk-online-ignore-extra" / "manifest.json").read_text("utf-8"))
        self.assertNotIn(f"blob:{extra_sha}", {a["artifact_id"] for a in mf_conc["artifacts"]})

    # ───────────── Byte-for-Byte Handfiles, Zero-Byte Dump, Schema Reconstruction Plan ─────────────

    def test_handfile_preserves_utf8_bom_and_crlf_byte_for_byte_and_rejects_truncated_utf8(self) -> None:
        # 1. Exact reproducer: 5-byte UTF-8 BOM handfile (3-byte BOM + 2 ASCII bytes = 5 bytes, NOT 2 bytes!).
        bom_5_bytes = b"\xef\xbb\xbfok"
        self.assertEqual(len(bom_5_bytes), 5)
        checklist_path = self.docs_dir / "检查清单.md"
        self._write_stable_file(checklist_path, bom_5_bytes)

        # 2. Versioned handfile with UTF-8 BOM AND CRLF (\r\n) line endings preserved byte-for-byte!
        bom_crlf_about = (
            b"\xef\xbb\xbf# \xe5\x85\xb3\xe4\xba\x8e\xe6\x88\x91\r\n"
            b"- synthetic line ^f1\r\n\r\n"
            + handfile.mark(4).encode("utf-8")
            + b"\r\n"
        )
        about_path = self.docs_dir / "关于我.md"
        self._write_stable_file(about_path, bom_crlf_about)

        rep = self._run_backup(backup_id="bk-bom-crlf")
        self.assertEqual(rep.state, "verified", rep.error_summary)

        vdir = self.dest_dir / "verified" / "bk-bom-crlf"
        backed_checklist = (vdir / "payload" / "handfiles" / "checklist.md").read_bytes()
        backed_about = (vdir / "payload" / "handfiles" / "about_me.md").read_bytes()
        self.assertEqual(len(backed_checklist), 5)
        self.assertEqual(backed_checklist, bom_5_bytes)
        self.assertEqual(backed_about, bom_crlf_about)

        mf = json.loads((vdir / "manifest.json").read_text("utf-8"))
        hf_by_slot = {h["slot"]: h for h in mf["inventory"]["handfiles"]}
        self.assertEqual(hf_by_slot["checklist"]["plaintext_bytes"], 5)
        self.assertEqual(hf_by_slot["checklist"]["plaintext_sha256"], _sha256_bytes(bom_5_bytes))
        self.assertEqual(hf_by_slot["about_me"]["version"], 4)
        self.assertEqual(hf_by_slot["about_me"]["plaintext_bytes"], len(bom_crlf_about))
        self.assertEqual(hf_by_slot["about_me"]["plaintext_sha256"], _sha256_bytes(bom_crlf_about))

        # 3. Truncated UTF-8 multi-byte sequence and embedded NUL byte MUST fail closed!
        self._write_stable_file(checklist_path, b"# broken\xe4\xb8")
        rep_trunc = self._run_backup(backup_id="bk-hf-trunc-utf8")
        self.assertEqual(rep_trunc.state, "failed")
        self.assertEqual(rep_trunc.error_code, "HANDFILE_UNREADABLE")

        self._write_stable_file(checklist_path, b"# nul\x00byte")
        rep_nul = self._run_backup(backup_id="bk-hf-nul")
        self.assertEqual(rep_nul.state, "failed")
        self.assertEqual(rep_nul.error_code, "HANDFILE_UNREADABLE")

    def test_dictionary_must_have_reached_the_version_of_its_copy_in_the_database(self) -> None:
        path = self.docs_dir / "词典.md"
        text = "# 词典\n## 人物\n- 合成代号\n\n"

        def _run(bid: str, marks: tuple[int, ...] | None, *file_marks: int) -> backup.BackupReport:
            self._write_stable_file(path, (text + "\n".join(map(handfile.mark, file_marks)) + "\n").encode("utf-8"))
            return self._run_backup(backup_id=bid, snapshot_provider=_SyntheticSnapshotProvider(replace(self.snapshot, dictionary_copy_marks=marks), self.dump_bytes))

        def _entry(bid: str) -> dict:
            doc = json.loads((self.dest_dir / "verified" / bid / "manifest.json").read_text("utf-8"))
            return next(h for h in doc["inventory"]["handfiles"] if h["slot"] == "dictionary")

        self.assertEqual(self.snapshot.ledger_max_seq, 120)
        for bid, marks, version in (("bk-equal", (90,), 90), ("bk-newer", (90,), 95), ("bk-newest", (90,), 120), ("bk-zero", (0,), 0), ("bk-nocopy", None, 1)):
            rep = _run(bid, marks, version)
            self.assertEqual(rep.state, "verified", (bid, rep.error_summary))
            self.assertEqual((_entry(bid)["version"], _entry(bid)["required_version"]), (version, marks and marks[0]))

        self.assertEqual(_run("bk-a", (90,), 90).state, "verified")
        kept = _tree(self.dest_dir)
        for n, (marks, file_marks, code) in enumerate((
            ((90,), (1,), "HANDFILE_VERSION_REGRESSION"), ((90,), (89,), "HANDFILE_VERSION_REGRESSION"), ((90,), (121,), "HANDFILE_VERSION_MISMATCH"),
            ((), (90,), "DICTIONARY_COPY_INVALID"), ((90, 90), (90,), "DICTIONARY_COPY_INVALID"), ((90, 1), (90,), "DICTIONARY_COPY_INVALID"),
            ((121,), (120,), "DICTIONARY_COPY_INVALID"),
            ((90,), (), "HANDFILE_INCOMPLETE"), ((90,), (90, 90), "HANDFILE_INCOMPLETE"), ((90,), (1, 90), "HANDFILE_INCOMPLETE"),
        )):
            with self.subTest(copy=marks, file=file_marks):
                rep = _run(f"bk-{n}", marks, *file_marks)
                self.assertEqual((rep.state, rep.error_code, rep.retryable or marks == (90,), rep.known_good_backup_id), ("failed", code, True, "bk-a"))
                self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, kept)
                self.assertNotIn("合成代号", json.dumps(rep.to_dict(), ensure_ascii=False) + backup.format_report(rep))
        path.unlink()
        self.assertEqual(self._run_backup(backup_id="bk-gone").error_code, "REQUIRED_HANDFILE_MISSING")

        # The copy can be judged without the database: by what the manifest records, and by the mark in the stored file itself.
        raw = (self.dest_dir / "verified/bk-a/manifest.json").read_text("utf-8")
        for change, code in (({"required_version": 91}, "L1_HANDFILE_METADATA_MISMATCH"), ({"version": 121, "required_version": None}, "L1_HANDFILE_METADATA_MISMATCH"),
                             ({"version": 91}, "L1_HANDFILE_VERSION_MISMATCH"), ({}, None)):
            doc = json.loads(raw)
            next(h for h in doc["inventory"]["handfiles"] if h["slot"] == "dictionary").update(change)
            self._reseal(doc)
            self.assertEqual(self._verify("bk-a").error_code, code)

    def test_capture_takes_the_marks_and_not_the_text_of_the_dictionary_copy(self) -> None:
        """The provider's own reading, with answers in place of PostgreSQL. The SQL itself runs in test_backup_database.py."""
        views, guards = _catalog_036()
        rows = {
            "FROM schema_migrations": [{"version": v} for v in _applied(36)],
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind": [
                {"nspname": s, "relname": t, "is_table": s == "public"} for s, t in (*_make_base_tables(self.contract_036, 36), *views)],
            "WITH guard": [{"name": g.split(": ")[0], "facts": [*reversed(g.split(": ")[1].split()), g.split()[-1]]} for g in guards],
            "AS erase_files": [dict.fromkeys(("erase_files", "diary_days", "errand_folders", "screenpipe_ranges", "max_seq", "rec_cnt", "erase_seq", "tombstones",
                                              "erase_scopes", "erased_blobs", "devices", "rev_dev", "tokens", "rev_tok", "tool_access", "est_bytes"), 0)],
            "FROM permissions": [{"m": 3, "c": 3}], "FROM destinations": [{"m": None, "c": 0}],
            "FROM synonyms": [{"term": term, "alt": alt} for term, alt in SEEDS],
        }
        for copy, marks in ((None, None), ("", ()), (f"{CANARY_TEXT}\n{handfile.mark(90)}\n", (90,)), (handfile.mark(90) * 2, (90, 90)), (f"{handfile.mark(9)}\n{handfile.mark(90)[:-2]}", (9,))):
            rows["FROM dictionary_copy"] = [] if copy is None else [{"text": copy}]

            def _execute(sql: str) -> SimpleNamespace:
                found = next((r for part, r in rows.items() if part in sql), [])
                return SimpleNamespace(fetchall=lambda: found, fetchone=lambda: found[0] if found else None)
            snap = backup.PostgresSnapshotProvider("")._read_snapshot(SimpleNamespace(execute=_execute), self.clock())
            self.assertEqual(snap.dictionary_copy_marks, marks)
            self.assertEqual((snap.schema_version, snap.views, snap.guards, snap.synonym_pairs), (36, views, guards, SEEDS))
            self.assertNotIn(CANARY_TEXT, repr(snap))

    def test_a_verified_backup_holds_every_byte_of_every_source_file(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        stored = {k.removeprefix("verified/bk-a/payload/"): v for k, v in _tree(self.dest_dir).items() if k.startswith("verified/bk-a/payload/")}
        source = {"db/snapshot.pgdump": self.dump_bytes}
        source |= {rel: (self.archive_dir / rel).read_bytes() for rel in (*(blob_key(b.sha256) for b in self.snapshot.blobs), *(b.object_key for b in self.snapshot.batches))}
        source |= {f"handfiles/{slot}.md": path.read_bytes() for slot, path in self.sources.handfiles.items() if path}
        self.assertEqual((stored, len(stored)), (source, 11))

    def test_zero_byte_dump_never_verifies_or_replaces_known_good_backup(self) -> None:
        good = self._run_backup(backup_id="bk-dump-good")
        self.assertEqual(good.state, "verified", good.error_summary)

        # 1. Zero-byte dump during create_backup fails with EMPTY_DB_DUMP and preserves bk-dump-good.
        rep_empty = self._run_backup(
            backup_id="bk-dump-zero",
            snapshot_provider=_SyntheticSnapshotProvider(self.snapshot, b""),
        )
        self.assertEqual(rep_empty.state, "failed")
        self.assertEqual(rep_empty.error_code, "EMPTY_DB_DUMP")
        self.assertEqual(rep_empty.known_good_backup_id, "bk-dump-good")
        self.assertTrue(rep_empty.known_good_preserved)
        self.assertEqual(
            self._overview()["current"]["backup_id"],
            "bk-dump-good",
        )

        # 2. Hand-crafted 0-byte dump with matching SHA-256 in manifest MUST fail verify_backup!
        clone = self.root / "clone_zero_dump"
        shutil.copytree(self.dest_dir, clone)
        vdir = clone / "verified" / "bk-dump-good"
        (vdir / "payload" / "db" / "snapshot.pgdump").write_bytes(b"")
        mf = json.loads((vdir / "manifest.json").read_text("utf-8"))
        empty_sha = _sha256_bytes(b"")
        for a in mf["artifacts"]:
            if a["artifact_id"] == "db:snapshot":
                a["plaintext_bytes"] = 0
                a["stored_bytes"] = 0
                a["plaintext_sha256"] = empty_sha
                a["stored_sha256"] = empty_sha
        mf_bytes = backup._canonical_json(mf) + b"\n"
        (vdir / "manifest.json").write_bytes(mf_bytes)
        (vdir / "manifest.sha256").write_text(_sha256_bytes(mf_bytes) + "\n", encoding="utf-8")
        cur = json.loads((clone / "current.json").read_text("utf-8"))
        cur["manifest_sha256"] = _sha256_bytes(mf_bytes)
        (clone / "current.json").write_text(json.dumps(cur), encoding="utf-8")

        v_zero = backup.verify_backup(clone, protection=self.protection, inventory_doc=self.doc_035, repo_root=self.repo_root)
        self.assertFalse(v_zero.ok)
        self.assertEqual(v_zero.error_code, "EMPTY_DB_DUMP")

    def test_pg_dump_plan_uses_full_schema_exclude_table_data_and_declares_blank_target_contract(self) -> None:
        for (ver, doc, sql_d), expected_a in zip(self.layouts, (29, 31, 31)):
            _, snap, _ = self._build_synthetic_fixture(schema_version=ver)
            contract = backup.load_inventory_contract(doc)
            for scope, exp_inc, exp_exc in (
                ("authoritative", expected_a, 24),
                ("full", expected_a + 19, 5),
            ):
                inv = backup.resolve_db_inventory(
                    contract,
                    schema_version=ver,
                    applied_migrations=snap.applied_migrations,
                    base_tables=snap.base_tables,
                    views=snap.views,
                    guards=snap.guards,
                    db_scope=scope,  # type: ignore[arg-type]
                    sql_dir=sql_d,
                )
                plan = inv.dump_plan()
                self.assertEqual(len(plan.included_tables), exp_inc)
                self.assertEqual(len(plan.excluded_data_tables), exp_exc)
                cmd = backup.build_pg_dump_command("/usr/bin/pg_dump", "00000001-00000001-1", plan)
                self.assertEqual(cmd[:5], ["/usr/bin/pg_dump", "--format=custom", "--no-owner", "--no-acl", "--snapshot=00000001-00000001-1"])
                # Must NEVER emit broken per-table --table= flags that drop triggers/views/functions/sequences!
                self.assertFalse(any(arg.startswith("--table=") for arg in cmd))
                excluded_flags = [arg for arg in cmd if arg.startswith("--exclude-table-data=public.")]
                self.assertEqual(len(excluded_flags), exp_exc)
                self.assertNotIn("--exclude-table-data=public.synonyms", excluded_flags)
                self.assertNotIn("--exclude-table-data=public.records", excluded_flags)
                self.assertNotIn("--exclude-table-data=public.schema_migrations", excluded_flags)
                if ver >= 36:
                    self.assertNotIn("--exclude-table-data=public.permissions", excluded_flags)
                    self.assertNotIn("--exclude-table-data=public.destinations", excluded_flags)

        # Verify manifest records the explicit blank-target schema/restore boundary without claiming #23!
        rep = self._run_backup(backup_id="bk-plan-meta")
        self.assertEqual(rep.state, "verified", rep.error_summary)
        mf = json.loads((self.dest_dir / "verified" / "bk-plan-meta" / "manifest.json").read_text("utf-8"))
        db_dump = mf["inventory"]["db_dump"]
        self.assertEqual(db_dump["dump_strategy"], "full-schema-exclude-table-data")
        self.assertTrue(db_dump["schema_included"])
        self.assertFalse(db_dump["target_requirements"]["same_version_preprovisioned_schema_required"])
        self.assertEqual(db_dump["target_requirements"]["restore_drill_scope"], "deferred_to_issue_23")
        self.assertIn("extension:vector", db_dump["target_requirements"]["blank_target_prerequisites"])

        # Tampering db_dump.schema_included=False fails L1 verification!
        clone = self.root / "clone_bad_plan"
        shutil.copytree(self.dest_dir, clone)
        vdir = clone / "verified" / "bk-plan-meta"
        mf_bad = json.loads((vdir / "manifest.json").read_text("utf-8"))
        mf_bad["inventory"]["db_dump"]["schema_included"] = False
        mf_bytes = backup._canonical_json(mf_bad) + b"\n"
        (vdir / "manifest.json").write_bytes(mf_bytes)
        (vdir / "manifest.sha256").write_text(_sha256_bytes(mf_bytes) + "\n", encoding="utf-8")
        v_bad = backup.verify_backup(clone, backup_id="bk-plan-meta", inventory_doc=self.doc_035, repo_root=self.repo_root)
        self.assertFalse(v_bad.ok)
        self.assertEqual(v_bad.error_code, "L1_INVALID_DB_DUMP_PLAN")

    # ───────────── Core Story #22 Controls: Destinations, Secrets, Sanitization, Failures, Bit-Flip, CLI ─────────────

    def test_explicit_destination_constraints_forbid_implicit_cloud_repo_and_overlap(self) -> None:
        (self.repo_root / "nested-backup").mkdir(parents=True, exist_ok=True)
        cases = [
            (None, "IMPLICIT_DESTINATION_FORBIDDEN"),
            ("", "IMPLICIT_DESTINATION_FORBIDDEN"),
            ("   ", "IMPLICIT_DESTINATION_FORBIDDEN"),
            ("relative/backup/dir", "INVALID_DESTINATION_PATH"),
            (str(self.root / "Dropbox" / "lh-backup"), "CLOUD_SYNC_DESTINATION_FORBIDDEN"),
            (str(self.root / "Mobile Documents" / "com~apple~CloudDocs" / "lh"), "CLOUD_SYNC_DESTINATION_FORBIDDEN"),
            (str(self.repo_root / "nested-backup"), "REPO_DESTINATION_FORBIDDEN"),
            (str(self.archive_dir), "SOURCE_DESTINATION_OVERLAP"),
            (str(self.secretary_dir), "SOURCE_DESTINATION_OVERLAP"),
        ]
        for dest, expected_code in cases:
            rep = self._run_backup(destination=dest)
            self.assertEqual(rep.state, "failed", f"expected failure for dest={dest!r}")
            self.assertEqual(rep.error_code, expected_code, f"dest={dest!r} got {rep.error_code}")

    def _spellings(self, folder: Path) -> list[tuple[Path, bool]]:
        """Other names for a folder, and whether this filesystem leads them to it. Where it does not, the name gets a folder of its own."""
        link = folder.with_name(f"link to {folder.name}")
        link.symlink_to(folder)
        found = []
        for other in (folder, link, *(folder.with_name(name) for name in (folder.name.upper(), unicodedata.normalize("NFD", folder.name), unicodedata.normalize("NFD", folder.name.upper())))):
            other.mkdir(exist_ok=True)
            found.append((other, other.samefile(folder)))
        return found

    def test_a_folder_is_known_by_what_it_is_and_not_by_its_spelling(self) -> None:
        def _refusal(dest: Path, **sources) -> str | None:
            repo = sources.pop("repo", self.repo_root)
            before = _tree(self.root, folders=True)
            rep = self._run_backup(destination=dest, repo_root=repo, sources=replace(self.sources, **sources))
            if rep.state == "failed":
                self.assertEqual(_tree(self.root, folders=True), before, "nothing is written before the destination is accepted")
                self.assertNotIn(CANARY_PRIVATE_SEG, json.dumps(rep.to_dict(), ensure_ascii=False))
            return rep.error_code

        overlap, slots = "SOURCE_DESTINATION_OVERLAP", self.sources.handfiles
        for kind, code in (("repo", "REPO_DESTINATION_FORBIDDEN"), ("blob_dir", overlap), ("secretary_dir", overlap), ("errand_dir", overlap)):
            folder = self.root / f"{kind} caf\u00e9"
            folder.mkdir()
            if kind == "blob_dir":
                shutil.copytree(self.archive_dir, folder, dirs_exist_ok=True)
            for other, same in self._spellings(folder):
                (other / "nested").mkdir(exist_ok=True)
                for dest in (other, other / "nested"):       # the destination is the folder, or lies in it
                    with self.subTest(kind, dest=dest.relative_to(self.root), same=same):
                        self.assertEqual(_refusal(dest, **{kind: folder}), code if same else None)

        # The other way round: something lies in the destination, there already or not, and is configured by another name of it.
        dest = self.root / "medium caf\u00e9"
        dest.mkdir()
        for other, same in self._spellings(dest):
            (other / "inner").mkdir(exist_ok=True)
            for kind, sources in {
                "repo": {"repo": other / "inner"}, "blob_dir": {"blob_dir": other / "inner"}, "secretary_dir": {"secretary_dir": other / "inner"},
                "absent errand_dir": {"errand_dir": other / "not there/errand"}, "absent handfile": {"handfiles": {**slots, "checklist": other / "not there.md"}},
            }.items():
                with self.subTest(kind, by=other.name, same=same):
                    if same:
                        self.assertEqual(_refusal(dest, **sources), "REPO_DESTINATION_FORBIDDEN" if kind == "repo" else overlap)
                    elif kind.startswith("absent"):
                        self.assertIsNone(_refusal(dest, **sources))

        # Controls: a name that only begins alike, a folder beside the handfiles, sources that are not there, and the destination by its own other names.
        for near in (self.root / "blob_dir caf\u00e9 2", self.docs_dir / "backups"):
            near.mkdir()
            self.assertIsNone(_refusal(near, blob_dir=self.root / "blob_dir caf\u00e9"))
        plain = self.root / "plain caf\u00e9"
        plain.mkdir()
        for other, same in self._spellings(plain):
            self.assertIsNone(_refusal(other, secretary_dir=self.root / "no such secretary", errand_dir=None))
            for name in (plain, other) if same else (other,):
                self.assertTrue(backup.verify_backup(name, inventory_doc=self.doc_035, repo_root=self.repo_root).ok)

    def test_two_names_with_one_identity_are_one_folder_on_any_filesystem(self) -> None:
        """What a case-insensitive volume or a second mount does, played by stat alone, so that no filesystem can leave this unchecked."""
        one, two, real = self.root / "one", self.root / "two", Path.stat
        (one / "nested").mkdir(parents=True)

        def _stat(path: Path, **kwargs) -> os.stat_result:
            inside = path.relative_to(two) if path.is_relative_to(two) else None
            return real(path if inside is None else one / inside, **kwargs)

        self.assertFalse(backup._paths_overlap(one, two))
        with mock.patch.object(Path, "stat", _stat):
            for path, folder, inside in ((two, one, True), (two / "nested", one, True), (one / "nested", two, True), (two / "not there/x", one, True),
                                         (one, two / "nested", False), (self.docs_dir, two, False), (two, self.docs_dir, False)):
                self.assertIs(backup._is_inside(path, folder), inside, (path.name, folder.name))
            for field in ("blob_dir", "secretary_dir", "errand_dir"):
                self.assertEqual(self._run_backup(destination=one / "nested", sources=replace(self.sources, **{field: two})).error_code, "SOURCE_DESTINATION_OVERLAP")
            self.assertEqual(self._run_backup(destination=one / "nested", repo_root=two).error_code, "REPO_DESTINATION_FORBIDDEN")
            self.assertEqual(self._run_backup().state, "verified")

    def test_a_reserved_file_is_known_by_what_it_is_and_not_by_its_spelling(self) -> None:
        reserved, keys = self.root / "secretary caf\u00e9", self.root / "keys caf\u00e9"
        for folder in (reserved, keys):
            self._write_stable_file(folder / "plan.md", f"# {CANARY_EMAIL}\n".encode())

        def _with(checklist: Path, secretary: Path, key: Path) -> backup.BackupReport:
            return self._run_backup(sources=replace(self.sources, handfiles={**self.sources.handfiles, "checklist": checklist}, secretary_dir=secretary, apns_key_files=(key,)))

        for folder, configured in ((reserved, lambda x: (x, keys / "plan.md")), (keys, lambda x: (reserved, x / "plan.md"))):
            for other, same in self._spellings(folder):
                self._write_stable_file(other / "plan.md", f"# {CANARY_EMAIL}\n".encode())
                for label, rep in (("the file", _with(other / "plan.md", *configured(folder))), ("the setting", _with(folder / "plan.md", *configured(other)))):
                    with self.subTest(folder.name, by=other.name, other_name_of=label, same=same):
                        self.assertEqual(rep.error_code, "SECRET_MATERIAL_FORBIDDEN" if same else None)
                        self.assertNotIn(CANARY_EMAIL, json.dumps(rep.to_dict()))
                        if same:
                            self.assertFalse([k for k, v in _tree(self.dest_dir).items() if CANARY_EMAIL.encode() in v])
        # Controls: the same file beside the reserved folder, whether or not that folder and the key are there.
        beside = self.root / "secretary caf\u00e9.md"
        self._write_stable_file(beside, b"# synthetic\n")
        for secretary, key in ((reserved, keys / "plan.md"), (self.root / "no such secretary", self.root / "no such key")):
            self.assertEqual(_with(beside, secretary, key).state, "verified")

    def test_never_copies_secrets_and_sanitizes_diagnostics_and_metadata(self) -> None:
        rep = self._run_backup(backup_id="bk-sanitized")
        self.assertEqual(rep.state, "verified", rep.error_summary)

        # 1. Zero Class C secret files anywhere in destination.
        for f in self.dest_dir.rglob("*"):
            self.assertFalse(f.name.endswith((".pem", ".p8", ".env")), f"secret copied: {f.name}")
            if f.is_file():
                self.assertNotIn(b"BEGIN PRIVATE KEY", f.read_bytes())

        # 2. Zero private paths, original text, emails, or secret canaries in metadata or diagnostics!
        canaries = [CANARY_PRIVATE_SEG, CANARY_TEXT, CANARY_EMAIL, "BEGIN PRIVATE KEY", "CANARY_CLOUD_SECRET_000"]
        meta_blobs = [
            json.dumps(rep.to_dict(), ensure_ascii=False),
            backup.format_report(rep),
            json.dumps(backup.inspect_destination(self.dest_dir, repo_root=self.repo_root), ensure_ascii=False),
            (self.dest_dir / "current.json").read_text("utf-8"),
            (self.dest_dir / "verified" / "bk-sanitized" / "manifest.json").read_text("utf-8"),
            (self.dest_dir / "verified" / "bk-sanitized" / "state.json").read_text("utf-8"),
            (self.dest_dir / "verified" / "bk-sanitized" / "verify_report.json").read_text("utf-8"),
        ]
        for blob in meta_blobs:
            for canary in canaries:
                self.assertNotIn(canary, blob, f"canary leaked in metadata/report: {canary}")

        # 3. Secret paths, embedded PEM, and symlinks to secrets are all blocked.
        bad_pem = replace(self.sources, handfiles={**self.sources.handfiles, "checklist": self.secretary_dir / "ohttp-1-20261201T000000Z.pem"})
        self.assertEqual(self._run_backup(backup_id="bk-sec-pem", sources=bad_pem).error_code, "SECRET_MATERIAL_FORBIDDEN")

        bad_rule = self.docs_dir / "bad_rules.md"
        self._write_stable_file(bad_rule, f"# 删除规则\n{CANARY_PEM}".encode("utf-8"))
        bad_body = replace(self.sources, handfiles={**self.sources.handfiles, "erase_rules": bad_rule})
        self.assertEqual(self._run_backup(backup_id="bk-sec-body", sources=bad_body).error_code, "SECRET_MATERIAL_FORBIDDEN")

        sec_bytes = (self.secretary_dir / "ohttp-1-20261201T000000Z.pem").read_bytes()
        sym_sha = _sha256_bytes(sec_bytes)
        sym_path = self.archive_dir / blob_key(sym_sha)
        sym_path.parent.mkdir(parents=True, exist_ok=True)
        sym_path.symlink_to(self.secretary_dir / "ohttp-1-20261201T000000Z.pem")
        snap_sym = replace(self.snapshot, blobs=(*self.snapshot.blobs, backup.BlobRecord(sym_sha, len(sec_bytes))))
        self.assertEqual(
            self._run_backup(backup_id="bk-sec-sym", snapshot_provider=_SyntheticSnapshotProvider(snap_sym, self.dump_bytes)).error_code,
            "SECRET_MATERIAL_FORBIDDEN",
        )

        # 4. DSN redacted in repr; failure reports leak zero canaries.
        pg_prov = backup.PostgresSnapshotProvider("postgresql://u:CANARY_DB_PW_555@127.0.0.1:5432/lh")
        self.assertNotIn("CANARY_DB_PW_555", repr(pg_prov))
        for r_fail in (
            self._run_backup(backup_id="bk-fail-space", space_probe=lambda _: 128),
            self._run_backup(backup_id="bk-fail-media", media_probe=lambda _: False),
        ):
            txt = json.dumps(r_fail.to_dict(), ensure_ascii=False) + "\n" + backup.format_report(r_fail)
            for canary in canaries:
                self.assertNotIn(canary, txt)

    def test_quiet_queues_handfile_checks_media_space_interruption_and_retry(self) -> None:
        # Quiet pending queues + uncommitted tmp/batch-* markers rejected.
        for label, pend in (
            ("erase", backup.PendingQueues(erase_files=1)),
            ("diary", backup.PendingQueues(diary_days=2)),
            ("errand", backup.PendingQueues(errand_folders=1)),
        ):
            snap_d = replace(self.snapshot, pending=pend)
            self.assertEqual(
                self._run_backup(backup_id=f"bk-q-{label}", snapshot_provider=_SyntheticSnapshotProvider(snap_d, self.dump_bytes)).error_code,
                "PENDING_QUEUE_NOT_CLEAN",
            )
        mark = self.archive_dir / "tmp" / f"batch-2026-12-{'a' * 64}.jsonl"
        mark.write_bytes(b"")
        try:
            self.assertEqual(self._run_backup(backup_id="bk-q-mark").error_code, "PENDING_QUEUE_NOT_CLEAN")
        finally:
            mark.unlink(missing_ok=True)

        # Optional absent handfiles pass; missing mark / regression / missing required handfile fail.
        src_opt, snap_opt, dump_opt = self._build_synthetic_fixture(include_optional_handfiles=False)
        self.assertEqual(
            self._run_backup(backup_id="bk-opt-hf", sources=src_opt, snapshot_provider=_SyntheticSnapshotProvider(snap_opt, dump_opt)).state,
            "verified",
        )
        self._write_stable_file(self.docs_dir / "关于我.md", b"# truncated without mark\n")
        self.assertEqual(self._run_backup(backup_id="bk-hf-inc").error_code, "HANDFILE_INCOMPLETE")
        self._write_stable_file(self.docs_dir / "关于我.md", f"# old\n{handfile.mark(3)}\n".encode("utf-8"))
        self.assertEqual(self._run_backup(backup_id="bk-hf-reg").error_code, "HANDFILE_VERSION_REGRESSION")
        self._write_stable_file(self.docs_dir / "关于我.md", f"# 关于我\n- {CANARY_TEXT} ^f1\n\n{handfile.mark(4)}\n".encode("utf-8"))

        # Establish known-good, then verify media EIO, space ENOSPC, KeyboardInterrupt, lock, read-only all preserve it!
        self.assertEqual(self._run_backup(backup_id="bk-good-base").state, "verified")

        def _eio(stg: str, _d: Path) -> None:
            if stg == "write_blobs":
                raise OSError(errno.EIO, "disconnected")

        def _enospc(stg: str, _d: Path) -> None:
            if stg == "write_batches":
                raise OSError(errno.ENOSPC, "disk full")

        def _sigint(stg: str, _d: Path) -> None:
            if stg == "write_handfiles":
                raise KeyboardInterrupt()

        for bid, hook, code in (
            ("bk-eio", _eio, "DESTINATION_UNAVAILABLE"),
            ("bk-enospc", _enospc, "INSUFFICIENT_SPACE"),
            ("bk-sigint", _sigint, "INTERRUPTED"),
        ):
            rf = self._run_backup(backup_id=bid, on_stage=hook)
            self.assertEqual(rf.state, "failed")
            self.assertEqual(rf.error_code, code)
            self.assertEqual(rf.known_good_backup_id, "bk-good-base")
            self.assertTrue(rf.known_good_preserved)
            self.assertFalse((self.dest_dir / "failed" / bid / "payload").exists())

        with backup._Media(self.dest_dir.resolve()) as media, backup._destination_lock(media):
            self.assertEqual(self._run_backup(backup_id="bk-locked").error_code, "BACKUP_IN_PROGRESS")

        os.chmod(self.dest_dir, 0o500)
        try:
            self.assertEqual(self._run_backup(backup_id="bk-ro").error_code, "DESTINATION_UNAVAILABLE")
        finally:
            os.chmod(self.dest_dir, 0o700)

        # Retry succeeds and preserves previous verified copy alongside the new head.
        r_retry = self._run_backup(backup_id="bk-retry-ok")
        self.assertEqual(r_retry.state, "verified", r_retry.error_summary)
        ov = backup.inspect_destination(self.dest_dir, repo_root=self.repo_root)
        self.assertEqual(ov["current"]["backup_id"], "bk-retry-ok")
        self.assertEqual(ov["current"]["previous_backup_id"], "bk-good-base")
        self.assertTrue(
            backup.verify_backup(self.dest_dir, backup_id="bk-good-base", protection=self.protection, inventory_doc=self.doc_035, repo_root=self.repo_root).ok
        )

        # Source integrity failures (missing blob, corrupted source blob, path traversal batch) preserve bk-retry-ok.
        snap_miss_blob = replace(self.snapshot, blobs=(*self.snapshot.blobs, backup.BlobRecord("f" * 64, 10)))
        self.assertEqual(
            self._run_backup(backup_id="bk-src-miss", snapshot_provider=_SyntheticSnapshotProvider(snap_miss_blob, self.dump_bytes)).error_code,
            "SOURCE_BLOB_MISSING",
        )
        blob0_path = self.archive_dir / blob_key(self.snapshot.blobs[0].sha256)
        orig_blob0 = blob0_path.read_bytes()
        try:
            _flip_single_byte(blob0_path, offset=0)
            self.assertEqual(self._run_backup(backup_id="bk-src-hash").error_code, "SOURCE_HASH_MISMATCH")
        finally:
            self._write_stable_file(blob0_path, orig_blob0)
        snap_trav = replace(
            self.snapshot,
            batches=(*self.snapshot.batches, backup.BatchRecord("d" * 64, "inbox/2026/12/../../../secretary/ohttp-1.pem", 10)),
        )
        self.assertEqual(
            self._run_backup(backup_id="bk-src-trav", snapshot_provider=_SyntheticSnapshotProvider(snap_trav, self.dump_bytes)).error_code,
            "INVALID_BATCH_RECORD",
        )
        self.assertEqual(
            self._overview()["current"]["backup_id"],
            "bk-retry-ok",
        )

    def test_single_changed_byte_detected_pre_promote_and_across_every_artifact_and_manifest(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-bit-good").state, "verified")

        # 1. Single byte flipped BEFORE pre-promote verification -> rejected, NEVER replaces bk-bit-good!
        def _corrupt_pre(stage_name: str, wdir: Path) -> None:
            if stage_name == "before_verify":
                blob_files = [p for p in (wdir / "payload" / "blobs").rglob("*") if p.is_file() and p.stat().st_size > 0]
                _flip_single_byte(blob_files[0], offset=len(blob_files[0].read_bytes()) // 2)

        r_pre = self._run_backup(backup_id="bk-bit-pre-fail", on_stage=_corrupt_pre)
        self.assertEqual(r_pre.state, "failed")
        self.assertEqual(r_pre.error_code, "ARTIFACT_CORRUPTED")
        self.assertEqual(
            self._overview()["current"]["backup_id"],
            "bk-bit-good",
        )

        # 2. Single-byte corruption on EVERY artifact category, truncation, manifest, manifest.sha256, stray, current.json.
        mf_data = json.loads((self.dest_dir / "verified" / "bk-bit-good" / "manifest.json").read_text("utf-8"))
        by_cat: dict[str, dict] = {}
        for art in mf_data["artifacts"]:
            if art["stored_bytes"] > 0:
                by_cat.setdefault(art["category"], art)

        def _clone(name: str) -> Path:
            c = self.root / f"tamper_{name}"
            shutil.copytree(self.dest_dir, c)
            return c

        for cat in ("db", "blob", "batch", "handfile"):
            c = _clone(f"cat_{cat}")
            _flip_single_byte(c / "verified" / "bk-bit-good" / by_cat[cat]["relative_path"], offset=0)
            v = backup.verify_backup(c, backup_id="bk-bit-good", protection=self.protection, inventory_doc=self.doc_035, repo_root=self.repo_root)
            self.assertFalse(v.ok, f"single byte flip in {cat} missed")
            self.assertEqual(v.error_code, "ARTIFACT_CORRUPTED")

        c_trunc = _clone("trunc")
        tf = c_trunc / "verified" / "bk-bit-good" / by_cat["blob"]["relative_path"]
        tf.write_bytes(tf.read_bytes()[:-1])
        self.assertEqual(
            backup.verify_backup(c_trunc, backup_id="bk-bit-good", inventory_doc=self.doc_035, repo_root=self.repo_root).error_code,
            "ARTIFACT_SIZE_MISMATCH",
        )

        for fname in ("manifest.json", "manifest.sha256"):
            c_m = _clone(f"mf_{fname}")
            _flip_single_byte(c_m / "verified" / "bk-bit-good" / fname, offset=2)
            self.assertEqual(
                backup.verify_backup(c_m, backup_id="bk-bit-good", inventory_doc=self.doc_035, repo_root=self.repo_root).error_code,
                "MANIFEST_CORRUPTED",
            )

        c_stray = _clone("stray")
        (c_stray / "verified" / "bk-bit-good" / "payload" / "extra.txt").write_bytes(b"stray")
        self.assertEqual(
            backup.verify_backup(c_stray, backup_id="bk-bit-good", inventory_doc=self.doc_035, repo_root=self.repo_root).error_code,
            "L1_STRAY_PAYLOAD_FILES",
        )

        c_cur = _clone("cur")
        cur_obj = json.loads((c_cur / "current.json").read_text("utf-8"))
        cur_obj["manifest_sha256"] = "0" * 64
        (c_cur / "current.json").write_text(json.dumps(cur_obj), encoding="utf-8")
        self.assertEqual(
            backup.verify_backup(c_cur, inventory_doc=self.doc_035, repo_root=self.repo_root).error_code,
            "CURRENT_POINTER_MISMATCH",
        )

    # ───────────── Recovery proves everything before it changes anything ─────────────

    def _recover(self, action: str, **kwargs) -> dict:
        kwargs = {"protection": self.protection, "inventory_doc": self.doc_035, "repo_root": self.repo_root, **kwargs}
        return backup.recover_publication(self.dest_dir, action=action, **kwargs)

    def _verify(self, backup_id: str | None = None) -> backup.VerifyReport:
        return backup.verify_backup(self.dest_dir, backup_id=backup_id, inventory_doc=self.doc_035, repo_root=self.repo_root)

    def _interrupt_publication(self) -> dict:
        """bk-a is good; bk-b loses the disk right after current.json was replaced. Returns the journal left behind."""
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        self.assertTrue(self._run_losing_disk("bk-b").recovery_required)
        return json.loads((self.dest_dir / "publish.json").read_text("utf-8"))

    def _restore_media(self, saved: dict[str, bytes]) -> None:
        for bucket in ("verified", "writing", "failed"):
            shutil.rmtree(self.dest_dir / bucket, ignore_errors=True)
        for p in self.dest_dir.iterdir():
            if p.name != ".lock":
                p.unlink()
        for rel, data in saved.items():
            p = self.dest_dir / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)

    def _assert_refused_untouched(self, label: str) -> None:
        before = _tree(self.dest_dir)
        for action in ("rollback", "complete"):
            with self.subTest(label, action=action):
                with self.assertRaises(backup.BackupFailure):
                    self._recover(action)
                self.assertEqual(_tree(self.dest_dir), before, "refused recovery must not change a single byte")

    def test_recovery_refuses_contradictory_journals_without_touching_any_content(self) -> None:
        journal = self._interrupt_publication()
        saved = _tree(self.dest_dir)
        other = "c" * 64

        def _edit(**changes) -> dict:
            doc = json.loads(json.dumps(journal))
            for path, value in changes.items():
                *parents, leaf = path.split("__")
                target = doc
                for key in parents:
                    target = target[key]
                target[leaf] = value
            return doc

        swapped = _edit(backup_id="bk-a", manifest_sha256=journal["previous_current"]["manifest_sha256"],
                        new_current=journal["previous_current"], previous_current=journal["new_current"])
        cases = {
            "reviewed case: only the top-level id names bk-a": _edit(backup_id="bk-a"),
            "nested new id": _edit(new_current__backup_id="bk-a"),
            "nested new id, unknown": _edit(new_current__backup_id="bk-x"),
            "nested previous id": _edit(previous_current__backup_id="bk-x"),
            "previous id equals new id": _edit(previous_current__backup_id="bk-b"),
            "both previous ids equal new id": _edit(previous_current__backup_id="bk-b", new_current__previous_backup_id="bk-b"),
            "claimed predecessor": _edit(new_current__previous_backup_id="bk-x"),
            "each head names the other as the one before": _edit(previous_current__previous_backup_id="bk-b"),
            "previous head dropped": _edit(previous_current=None),
            "previous head dropped twice": _edit(previous_current=None, new_current__previous_backup_id=None),
            "old and new swapped": swapped,
            "top-level hash": _edit(manifest_sha256=other),
            "both new hashes": _edit(manifest_sha256=other, new_current__manifest_sha256=other),
            "previous hash": _edit(previous_current__manifest_sha256=other),
            "owner": _edit(managed_by="someone.else"),
            "destination": _edit(destination_fingerprint="0" * 16),
            "state": _edit(new_current__state="failed"),
            "extra key": _edit(note="synthetic"),
            "path as id": _edit(backup_id="../verified/bk-a"),
            "id of another type": _edit(backup_id=["bk-b"]),
        }
        for head in ("new_current", "previous_current"):       # both can be there after a cut, and neither makes up for the journal
            (self.dest_dir / "current.json").write_text(json.dumps(journal[head]), encoding="utf-8")
            for label, doc in cases.items():
                (self.dest_dir / "publish.json").write_text(json.dumps(doc), encoding="utf-8")
                self._assert_refused_untouched(f"{label}, {head}")
        (self.dest_dir / "publish.json").write_bytes(b'{"backup_id":"bk-b","backup_id":"bk-a"}')
        self._assert_refused_untouched("repeated key")

        # The journal is intact, but the media tells another story.
        def _write(rel: str, data: bytes):
            def _apply() -> None:
                (self.dest_dir / rel).parent.mkdir(parents=True, exist_ok=True)
                (self.dest_dir / rel).write_bytes(data)
            return _apply

        manifest_b = saved["verified/bk-b/manifest.json"]
        foreign_blob = "blobs/ab/cd/" + "abcd" + "0" * 60
        for label, change in {
            "unrelated current.json": _write("current.json", b'{"unrelated":"synthetic"}'),
            "current.json names a third backup": _write("current.json", json.dumps({**journal["new_current"], "backup_id": "bk-z"}).encode()),
            "current.json missing": (self.dest_dir / "current.json").unlink,
            "new manifest damaged": _write("verified/bk-b/manifest.json", manifest_b.replace(b"bk-b", b"bk-c", 1)),
            "old manifest damaged": _write("verified/bk-a/manifest.sha256", b"\xff" * 64),
            "old state damaged": _write("verified/bk-a/state.json", saved["verified/bk-a/state.json"].replace(b"verified", b"verifiee", 1)),
            "run present twice": _write("writing/bk-b/state.json", saved["verified/bk-b/state.json"]),
            "unlisted file shaped like ours": _write("verified/bk-b/payload/" + foreign_blob, b"somebody else's"),
        }.items():
            self._restore_media(saved)
            change()
            self._assert_refused_untouched(label)

        # Positive controls: the untouched media recovers both ways, and bk-a survives both.
        for action, active in (("rollback", "bk-a"), ("complete", "bk-b")):
            self._restore_media(saved)
            self.assertEqual(self._recover(action)["active_backup_id"], active)
            self.assertEqual(self._verify().backup_id, active)
            self.assertTrue(self._verify().ok and self._verify("bk-a").ok)

    def test_no_single_changed_journal_byte_can_cost_the_good_backup(self) -> None:
        self._interrupt_publication()
        saved = _tree(self.dest_dir)
        good = {k: v for k, v in saved.items() if k.startswith("verified/bk-a/")}
        raw = saved["publish.json"]
        accepted = 0
        for at in range(len(raw)):
            changed = bytearray(raw)
            changed[at] ^= 0x01
            (self.dest_dir / "publish.json").write_bytes(bytes(changed))
            try:
                result = self._recover("rollback", protection=None)
            except backup.BackupFailure:
                self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if k != "publish.json"},
                                 {k: v for k, v in saved.items() if k != "publish.json"}, f"refusal at byte {at} changed media")
                continue
            accepted += 1        # only bytes that carry no reference, such as the start time
            self.assertEqual(result["active_backup_id"], "bk-a")
            now = _tree(self.dest_dir)
            self.assertEqual({k: now.get(k) for k in good}, good, f"byte {at} cost the good backup")
            self._restore_media(saved)
        self.assertLess(accepted, 80)

    def test_every_crash_point_of_publication_and_rollback_recovers(self) -> None:
        for previous in ("bk-a", None):       # an existing good head, and the first backup ever
            with self.subTest(previous=previous):
                self._restore_media({})
                self._check_every_crash_point(previous)

    def _check_every_crash_point(self, previous: str | None) -> None:
        if previous:
            self.assertEqual(self._run_backup(backup_id=previous).state, "verified")
        good = {k: v for k, v in _tree(self.dest_dir).items() if k.startswith("verified/bk-a/")}
        points: list[dict[str, bytes]] = []
        real = {name: getattr(os, name) for name in ("replace", "unlink", "rmdir")}

        def _recording(name: str):
            def _call(*args, **kwargs):
                points.append(_tree(self.dest_dir))       # what a power cut right before this change leaves behind
                return real[name](*args, **kwargs)
            return _call

        def _record(run) -> None:
            with mock.patch.multiple(os, **{name: _recording(name) for name in real}):
                run()

        _record(lambda: self.assertEqual(self._run_backup(backup_id="bk-b").state, "verified"))
        publishing = [p for p in points if "publish.json" in p]
        points.clear()
        self._restore_media(publishing[-1])
        _record(lambda: self._recover("rollback"))
        rolling_back = [p for p in points if "publish.json" in p]
        self.assertGreater(len(publishing), 4)
        self.assertGreater(len(rolling_back), 10 if previous else 3)

        for n, state in enumerate(publishing + rolling_back):
            with self.subTest(crash_point=n):
                self._restore_media(state)
                self.assertEqual(self._recover("rollback")["active_backup_id"], previous)
                now = _tree(self.dest_dir)
                self.assertEqual({k: v for k, v in now.items() if k.startswith("verified/")}, good)
                self.assertNotIn("publish.json", now)
                self.assertEqual(json.loads(now["failed/bk-b/state.json"])["state"], "failed")
                self.assertFalse([k for k in now if k.startswith("writing/")])
                self.assertEqual("failed/bk-b/payload/db/snapshot.pgdump" in now, previous is None)       # the only copy is never removed
                self.assertEqual(self._verify().error_code, None if previous else "NO_VERIFIED_BACKUP")
                self._assert_reported("failed", previous)

        # The journal exists only once the run was verified, so complete can finish from each of these points.
        for n, state in enumerate(publishing):
            with self.subTest(complete_from=n):
                self._restore_media(state)
                self.assertEqual(self._recover("complete")["active_backup_id"], "bk-b")
                self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-b"))
                self._assert_reported("verified", previous)

    def test_an_id_that_the_head_still_names_is_not_given_again(self) -> None:
        for backup_id in ("bk-a", "bk-b"):
            self.assertEqual(self._run_backup(backup_id=backup_id).state, "verified")
        retired = self.root / "retired"
        (self.dest_dir / "verified/bk-a").rename(retired)       # the operator keeps it somewhere else; current.json still names it
        self.assertTrue(self._verify().ok)
        saved, before, kept, stages = _tree(self.dest_dir), _tree(self.dest_dir, folders=True), _tree(retired), []

        def _assert_refused(backup_id: str, head: str) -> None:
            now = _tree(self.dest_dir, folders=True)
            rep = self._run_backup(backup_id=backup_id, on_stage=lambda name, _: stages.append(name))
            self.assertEqual((rep.state, rep.error_code, rep.error_stage, rep.retryable), ("failed", "BACKUP_ID_CONFLICT", "preflight", False))
            self.assertEqual((rep.known_good_backup_id, rep.known_good_preserved, rep.recovery_required), (head, True, False))
            self.assertEqual((_tree(self.dest_dir, folders=True), stages), (now, []))

        _assert_refused("bk-a", "bk-b")
        _assert_refused("bk-b", "bk-b")
        out = io.StringIO()
        with redirect_stdout(out):       # refused before the database is asked for anything
            code = backup.cli_main(["create", "--destination", str(self.dest_dir), "--backup-id", "bk-a", "--json"], repo_root=self.repo_root, volume_probe=_verified_volume_probe)
        self.assertEqual((code, json.loads(out.getvalue())["error_code"]), (1, "BACKUP_ID_CONFLICT"))
        self.assertEqual((_tree(self.dest_dir, folders=True), _tree(retired)), (before, kept))

        # Every ID that is accepted gives a journal that recovery accepts, wherever the power goes: a fresh one, and bk-a once no head names it.
        for stage in ("after_promote_move", "after_current_replace"):
            for action in ("rollback", "complete"):
                with self.subTest(stage, action=action):
                    self._restore_media(saved)
                    head = "bk-b"
                    for backup_id in ("bk-c", "bk-a" if action == "complete" else "bk-d"):
                        self._cut_power(stage, backup_id=backup_id)
                        self.assertEqual(self._overview()["publication_pending"]["backup_id"], backup_id)
                        self.assertTrue(self._verify(head).ok)
                        self.assertEqual(self._verify().error_code, "PUBLICATION_AMBIGUOUS")
                        done = self._recover(action)
                        previous, head = head, backup_id if action == "complete" else head
                        self.assertEqual((done["active_backup_id"], self._verify().ok, self._verify().backup_id, self._verify(previous).ok), (head, True, head, True))
                        if action == "rollback":
                            _assert_refused("bk-a", "bk-b")       # it leads back to the head that names bk-a
                    self.assertEqual(self._run_backup(backup_id="bk-next").state, "verified")
                    self.assertTrue(self._verify().ok and self._verify("bk-b").ok)
        self.assertEqual(_tree(retired), kept)

    def test_foreign_current_json_is_never_replaced_or_echoed(self) -> None:
        cur = self.dest_dir / "current.json"
        foreign = json.dumps({"unrelated": "synthetic", "backup_id": CANARY_TEXT}).encode()
        for raw in (b'{"unrelated":"synthetic"}', foreign, b"[]", b"", b"\xff\xfe", b"[" * 5000):
            cur.write_bytes(raw)
            before = _tree(self.dest_dir)
            rep = self._run_backup(backup_id="bk-x")
            self.assertEqual((rep.state, rep.known_good_backup_id, rep.known_good_preserved), ("failed", None, False))
            self.assertIn(rep.error_code, ("CURRENT_POINTER_UNTRUSTED", "DESTINATION_METADATA_CORRUPTED"))
            self.assertEqual(_tree(self.dest_dir), before)
            self.assertFalse(self._verify().ok)
            overview = backup.inspect_destination(self.dest_dir, repo_root=self.repo_root)
            self.assertEqual((overview["current"], overview["head_status"]), (None, "untrusted"))
            for text in (json.dumps(overview), json.dumps(self._verify().to_dict()), backup.format_report(rep)):
                self.assertNotIn(CANARY_TEXT, text)
            (self.dest_dir / "writing").mkdir(exist_ok=True)
            with self.assertRaises(backup.BackupFailure):
                self._recover("rollback")
            with self.assertRaises(backup.BackupFailure):
                backup.reconcile_interrupted(self.dest_dir, repo_root=self.repo_root)
            self.assertEqual(cur.read_bytes(), raw)
        cur.unlink()

        # The head changes while the backup is running: the new content stays, the new run is not published.
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        for stage in ("before_promote", "before_current_replace"):
            head = cur.read_bytes()

            def _hook(name: str, _d: Path) -> None:
                if name == stage:
                    cur.write_bytes(b'{"unrelated":"synthetic"}')

            rep = self._run_backup(backup_id=f"bk-{stage}", on_stage=_hook)
            self.assertEqual((rep.state, rep.known_good_preserved), ("failed", False), stage)
            self.assertEqual(cur.read_bytes(), b'{"unrelated":"synthetic"}')
            self.assertFalse((self.dest_dir / "publish.json").exists())
            cur.write_bytes(head)
            self.assertEqual(self._verify().backup_id, "bk-a")
            self.assertTrue(self._verify().ok)

        # A journal that appears during the backup is somebody else's too.
        journal = self.dest_dir / "publish.json"
        rep = self._run_backup(backup_id="bk-j", on_stage=lambda name, _d: journal.write_bytes(b"{}") if name == "before_promote" else None)
        self.assertEqual((rep.error_code, rep.recovery_required, rep.known_good_preserved), ("PUBLICATION_AMBIGUOUS", True, True))
        self.assertEqual(journal.read_bytes(), b"{}")
        journal.unlink()

        # A head whose backup cannot be proven blocks replacement too.
        mf = self.dest_dir / "verified" / "bk-a" / "manifest.json"
        _flip_single_byte(mf, offset=30)
        self.assertEqual(self._run_backup(backup_id="bk-c").error_code, "BACKUP_IDENTITY_MISMATCH")
        _flip_single_byte(mf, offset=30)
        self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

    def test_recovery_io_errors_are_structured_and_carry_no_path(self) -> None:
        self._interrupt_publication()
        with mock.patch.object(backup, "_restore_current_head", side_effect=OSError(errno.EIO, "synthetic", str(self.dest_dir))):
            with self.assertRaises(backup.BackupFailure) as cm:
                self._recover("rollback")
        self.assertEqual(cm.exception.code, "DESTINATION_UNAVAILABLE")
        self.assertNotIn(CANARY_PRIVATE_SEG, json.dumps(cm.exception.details) + str(cm.exception))

    # ───────────── Explicit two-way inventory, honest batch rewrites ─────────────

    def _reseal(self, manifest: dict, backup_id: str = "bk-a") -> None:
        """Write a changed manifest with every recorded hash made consistent, so only its meaning is wrong."""
        raw = backup._canonical_json(manifest) + b"\n"
        run, sha = self.dest_dir / "verified" / backup_id, _sha256_bytes(raw)
        (run / "manifest.json").write_bytes(raw)
        (run / "manifest.sha256").write_text(sha + "\n", encoding="ascii")
        for path in (run / "state.json", self.dest_dir / "current.json"):
            path.write_text(json.dumps({**json.loads(path.read_text("utf-8")), "manifest_sha256": sha}), encoding="utf-8")

    def test_inventory_must_be_explicit_and_match_artifacts_in_both_directions(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        raw = (self.dest_dir / "verified" / "bk-a" / "manifest.json").read_text("utf-8")
        self._reseal(json.loads(raw))
        self.assertTrue(self._verify().ok, self._verify().issues)         # control: resealing alone is harmless

        def _case(label: str, code: str | None, change) -> None:
            with self.subTest(label):
                doc = json.loads(raw)
                change(doc["inventory"], doc["artifacts"], doc["consistent_point"], doc)
                self._reseal(doc)
                report = self._verify()
                self.assertFalse(report.ok)
                if code:
                    self.assertIn(code, {i.code for i in report.issues})

        missing = "L1_INVENTORY_FIELD_MISSING"
        _case("reviewed case: blobs and batches omitted", missing, lambda i, a, p, d: (i.pop("blobs"), i.pop("batches")))
        for field in sorted(backup._INVENTORY_FIELDS):
            _case(f"inventory.{field} omitted", missing, lambda i, a, p, d, f=field: i.pop(f))
        for field in sorted(backup._POINT_FIELDS):
            _case(f"consistent_point.{field} omitted", missing, lambda i, a, p, d, f=field: p.pop(f))
        _case("lists emptied, artifacts kept", "L1_UNLISTED_ARTIFACT", lambda i, a, p, d: i.update(blobs=[], batches=[]))
        _case("lists emptied, counts too", "L1_UNLISTED_ARTIFACT", lambda i, a, p, d: (i.update(blobs=[], batches=[]), p.update(blobs_count=0, batches_count=0)))
        _case("blob dropped from inventory and artifacts", "L1_COUNT_MISMATCH", lambda i, a, p, d: (
            i["blobs"].pop(0), a.remove(next(x for x in a if x["category"] == "blob"))))
        _case("artifact dropped", "L1_BATCH_MISSING", lambda i, a, p, d: d.update(artifacts=[x for x in a if x["category"] != "batch"]))
        _case("blob listed twice", "MANIFEST_INVALID", lambda i, a, p, d: i["blobs"].append(i["blobs"][0]))
        _case("artifact listed twice", "MANIFEST_INVALID", lambda i, a, p, d: a.append(a[1]))
        _case("two artifacts share a path", "MANIFEST_INVALID", lambda i, a, p, d: a[1].update(relative_path=a[2]["relative_path"]))
        _case("path outside the backup", "L1_BLOB_METADATA_MISMATCH", lambda i, a, p, d: a[1].update(relative_path="payload/../../../current.json"))
        _case("blob size", "L1_BLOB_METADATA_MISMATCH", lambda i, a, p, d: i["blobs"][0].update(byte_size=1))
        _case("rewrite flag", "L1_BATCH_METADATA_MISMATCH", lambda i, a, p, d: i["batches"][0].update(rewritten_after_erase=True))
        _case("handfile slot twice", "MANIFEST_INVALID", lambda i, a, p, d: i["handfiles"].append(i["handfiles"][0]))
        _case("handfile version", "L1_HANDFILE_METADATA_MISMATCH", lambda i, a, p, d: i["handfiles"][0].update(version=None))
        _case("scope claims more tables", "L1_TABLE_SCOPE_MISMATCH", lambda i, a, p, d: d.update(db_scope="full"))
        _case("synonym seeds", "MISSING_SYNONYM_SEEDS", lambda i, a, p, d: p.update(synonyms_count=27))
        _case("unfinished erase", "PENDING_QUEUE_NOT_CLEAN", lambda i, a, p, d: p["pending_queues"].update(erase_files=1))

        # Whatever type sits in whatever place, the answer is a report and never an exception.
        doc = json.loads(raw)
        spots = [(d, k) for d in (doc, doc["inventory"], doc["consistent_point"], doc["inventory"]["db_dump"], doc["inventory"]["blobs"][0],
                                  doc["inventory"]["batches"][0], doc["inventory"]["handfiles"][0], doc["artifacts"][0], doc["artifacts"][1])
                 for k in d if k not in ("inventory_contract_sha256", "destination_fingerprint", "format", "target_requirements")]
        self.assertGreater(len(spots), 60)
        for holder, key in spots:
            kept = holder[key]
            for junk in ({}, [], [[]], [{}], "é", -1, 1.5, True, None, 10**400):
                if junk == kept and type(junk) is type(kept):
                    continue
                holder[key] = junk
                self._reseal(doc)
                report = self._verify()
                self.assertIsInstance(report, backup.VerifyReport)
                absent_is_legal = junk is None and key in ("latest_erase_seq", "required_version")
                if not absent_is_legal and junk != 10**400:       # a huge count is odd but well-formed; it only must not crash
                    self.assertFalse(report.ok, f"{key}={junk!r:.20} accepted")
            holder[key] = kept
        self._reseal(doc)
        self.assertTrue(self._verify().ok)

    def test_damaged_checksum_and_state_bytes_give_a_report(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        run = self.dest_dir / "verified" / "bk-a"
        for name in ("manifest.sha256", "state.json", "manifest.json"):
            kept = (run / name).read_bytes()
            for raw in (b"\xff" + kept[1:], kept[:-2] + b"\xe9\n", b"", b"\x00" * 64, kept.upper(), kept + kept):
                (run / name).write_bytes(raw)
                report = self._verify()
                self.assertFalse(report.ok, name)
                self.assertTrue(report.error_code)
            (run / name).write_bytes(kept)
        self.assertTrue(self._verify().ok)

    def test_batch_rewrite_is_told_apart_from_damage(self) -> None:
        one, two = _record_line("one"), _record_line("two")
        drop_two = lambda r: r["ext_id"] == "two"      # noqa: E731
        everything = lambda r: True      # noqa: E731
        for suffix in (".jsonl", ".jsonl.zst", ".jsonl.gz"):
            key = "inbox/2026/12/" + "a" * 64 + suffix
            full = ingest._compress(BATCH_HEADER + one + two, suffix)
            headless = ingest._compress(one + two, suffix)
            ok = [
                (ingest.strip_batch(full, drop_two), 2, 1), (ingest.strip_batch(full, everything), 2, 0),
                (ingest.strip_batch(headless, drop_two), 2, 1), (ingest.strip_batch(headless, everything), 2, 0),
            ]
            bad = [
                (b"", 2, 1), (full, 2, 2), (full[:-1], 2, 0), (full[:len(full) // 2], 2, 1),
                (ingest._compress(BATCH_HEADER + one, suffix), 2, 2),       # cut at a line boundary: it parses, the ledger disagrees
                (ingest._compress(BATCH_HEADER.replace(b"1", b"2") + one, suffix), 2, 1),
                (ingest._compress(one + BATCH_HEADER, suffix), 2, 1), (ingest._compress(b"[]\n", suffix), 2, 0), (b"\xff\x00", 2, 0),
                (b"not a batch\n", 2, 0), (ingest._compress(one, ".jsonl.gz" if suffix != ".jsonl.gz" else ".jsonl"), 2, 1),
            ]
            if suffix != ".jsonl":
                bad.append((b"", 2, 0))        # a compressed rewrite is never empty, whatever was erased
            for raw, received, required in ok:
                self.assertIsNone(backup._batch_rewrite_problem(raw, key, received, required), (suffix, raw[:40], received, required))
            for raw, received, required in bad:
                self.assertIsNotNone(backup._batch_rewrite_problem(raw, key, received, required), (suffix, raw[:40], received, required))

        # Create: a truncated or silently changed source batch never becomes a backup, and the good one stays.
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        batch = self.snapshot.batches[0]
        source = self.archive_dir / batch.object_key
        kept = source.read_bytes()
        flipped = bytearray(kept)
        flipped[-5] ^= 1
        for n, raw in enumerate((b"", bytes(flipped), kept[:-1], BATCH_HEADER)):
            self._write_stable_file(source, raw)
            rep = self._run_backup(backup_id=f"bk-bad-{n}")
            self.assertEqual((rep.error_code, rep.known_good_backup_id), ("SOURCE_BATCH_DAMAGED", "bk-a"))
            self.assertNotIn(CANARY_TEXT, json.dumps(rep.to_dict(), ensure_ascii=False))
        self._write_stable_file(source, kept)

        # A headerless batch whose every line was erased is zero bytes; only the ledger can vouch for that.
        sha = _sha256_bytes(one)
        key = f"inbox/2026/12/{sha}.jsonl"
        self._write_stable_file(self.archive_dir / key, ingest.strip_batch(one, everything))
        for required, received, state in ((0, 1, "verified"), (1, 1, "failed"), (None, None, "failed")):
            snap = replace(self.snapshot, batches=(*self.snapshot.batches, backup.BatchRecord(sha, key, len(one), received, required)))
            rep = self._run_backup(backup_id=f"bk-empty-{required}", snapshot_provider=_SyntheticSnapshotProvider(snap, self.dump_bytes))
            self.assertEqual(rep.state, state, rep.error_summary)

        # Verify: the same judgement is repeated on the copy, so relabelling a truncated batch as erased does not pass.
        run = self.dest_dir / "verified" / "bk-a"
        doc = json.loads((run / "manifest.json").read_text("utf-8"))
        entry = next(b for b in doc["inventory"]["batches"] if b["batch_sha256"] == batch.batch_sha256)
        art = next(a for a in doc["artifacts"] if a["artifact_id"] == f"batch:{batch.batch_sha256}")
        empty = _sha256_bytes(b"")
        entry.update(snapshot_sha256=empty, snapshot_byte_size=0, rewritten_after_erase=True)
        art.update(stored_sha256=empty, plaintext_sha256=empty, stored_bytes=0, plaintext_bytes=0)
        (run / art["relative_path"]).write_bytes(b"")
        self._reseal(doc)
        self.assertEqual(self._verify("bk-a").error_code, "L1_BATCH_REWRITE_INVALID")

    def test_ledger_counts_query_matches_what_an_erase_may_drop(self) -> None:
        """The query runs on in-memory sqlite here; the coordinator's round trip runs it on PostgreSQL."""
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE batches (batch_sha256, object_key, byte_size, record_count, receipt);
            CREATE TABLE records (seq, source_id, kind, ext_id, t_event, batch_sha256, erased_by);
            CREATE TABLE record_seen (n, seq, batch_sha256);
            CREATE TABLE tombstones (source_id, kind, ext_id);
            INSERT INTO batches VALUES ('b1', 'k1', 10, 4, '{"records": 5}'), ('b2', 'k2', 20, 2, '{}'), ('b3', 'k3', 30, 1, '{"records": 1}');
            INSERT INTO records VALUES
              (1, 's', 'k', 'live', 100, 'b1', NULL), (2, 's', 'k', 'gone', 100, 'b1', 9),
              (3, 's', 'k', 'video', 100, 'b1', 9), (4, 's', 'k', 'video', 100, 'b2', NULL),   -- replacement of an erased version: its line may be dropped
              (5, 's', 'k', 'video', 200, 'b2', NULL),                                        -- another moment of the same record: it may not
              (6, 's', 'k', 'banned', 100, 'b3', NULL);
            INSERT INTO record_seen VALUES (7, 1, 'b2'), (8, 2, 'b2');                         -- said again: one live, one erased
            INSERT INTO tombstones VALUES ('s', 'k', 'banned');
        """)
        self.assertEqual(db.execute(backup._BATCHES_SQL).fetchall(), [("b1", "k1", 10, 5, 1), ("b2", "k2", 20, 2, 2), ("b3", "k3", 30, 1, 0)])

    # ───────────── Migrations, seeds, platform probe ─────────────

    def test_missing_migration_fails_closed(self) -> None:
        def _run(bid: str, **changes) -> backup.BackupReport:
            return self._run_backup(backup_id=bid, snapshot_provider=_SyntheticSnapshotProvider(replace(self.snapshot, **changes), self.dump_bytes))

        applied = self.snapshot.applied_migrations
        self.assertFalse({12, 15, 27} & set(applied))
        for gone in (1, 28, 34):
            rep = _run(f"bk-m{gone}", applied_migrations=tuple(v for v in applied if v != gone))
            self.assertEqual((rep.error_code, rep.error_details["missing_migrations"]), ("MISSING_MIGRATION", [gone]))
        self.assertEqual(_run("bk-m35", applied_migrations=applied[:-1]).error_code, "SCHEMA_INVENTORY_MISMATCH")
        self.assertEqual(_run("bk-m0", applied_migrations=()).error_code, "SCHEMA_INVENTORY_MISMATCH")

        # Numbering gaps are fine; a number without a local script is reported, not guessed about.
        self.assertEqual(_run("bk-gaps").notices, ())
        extra = _run("bk-extra", applied_migrations=tuple(range(1, 36)))
        self.assertEqual(extra.state, "verified", extra.error_summary)
        self.assertTrue(any("[12, 15, 27]" in n for n in extra.notices))
        src_36, snap_36, dump_36 = self._build_synthetic_fixture(schema_version=36)
        snap_36 = replace(snap_36, applied_migrations=tuple(v for v in snap_36.applied_migrations if v != 28))
        self.assertEqual(self._run_backup(backup_id="bk-36-m28", sources=src_36, inventory_doc=self.doc_036, sql_dir=self.sql_036,
                                          snapshot_provider=_SyntheticSnapshotProvider(snap_36, dump_36)).error_code, "MISSING_MIGRATION")

    def test_the_inventory_documents_what_the_migrations_write(self) -> None:
        """The numbers in the inventory's prose are checked here, where a difference is a text to correct, and never while a backup is made."""
        self.assertEqual(len(SEEDS), 28)
        for contract in (backup.load_inventory_contract(), self.contract_035, self.contract_036):
            self.assertEqual(contract.synonym_seeds, set(SEEDS))
        views, _ = _catalog_036()
        text = DOC_PATH.read_text("utf-8")
        for heading, start, count in (("2.1 A 类", "| `synonyms` |", len(SEEDS)), ("2.4 与 #32", "| `public_visible`", len(views))):
            row, = (ln for ln in _section_slice(text, heading).splitlines() if ln.startswith(start))
            self.assertIn(str(count), re.findall("[0-9]+", row))
        self.assertEqual(set(re.findall(r"`(\w+)\(\)`", row)), set(backup._GUARD_FUNCTIONS_036))

    def test_rewording_the_inventory_changes_neither_creation_nor_verification(self) -> None:
        """`28 行种子` says the same as `28 条种子`, and once stopped every backup."""
        for version, doc_path, sql_dir in self.layouts:
            self._restore_media({})
            src, snap, dump = self._build_synthetic_fixture(schema_version=version)

            def _manifest(backup_id: str, inventory: Path) -> dict:
                rep = self._run_backup(backup_id=backup_id, sources=src, inventory_doc=inventory, sql_dir=sql_dir, snapshot_provider=_SyntheticSnapshotProvider(snap, dump))
                self.assertEqual(rep.state, "verified", rep.error_summary)
                doc = json.loads((self.dest_dir / "verified" / backup_id / "manifest.json").read_text("utf-8"))
                return {k: v for k, v in doc.items() if k not in ("backup_id", "inventory_contract_sha256")}

            text, first = doc_path.read_text("utf-8"), _manifest("bk-a", doc_path)
            self.assertEqual(first["consistent_point"]["synonyms_count"], 28)
            reworded = self.root / f"inventory_reworded_{version}.md"
            for n, (old, new) in enumerate((("28 条种子", "28 行种子"), ("28 条种子", "二十八对同义词"), ("28 条种子", "全部种子"),
                                            ("19 个视图", "19 张视图"), ("19 个视图", "十九个视图"))):
                with self.subTest(version, wording=new):
                    self.assertIn(old, text)
                    reworded.write_text(text.replace(old, new), encoding="utf-8")
                    self.assertEqual(_manifest(f"bk-{n}", reworded), first)
                    for backup_id, inventory in (("bk-a", reworded), (f"bk-{n}", doc_path), (f"bk-{n}", reworded)):       # made under one wording, read under the other
                        seen = backup.verify_backup(self.dest_dir, backup_id=backup_id, inventory_doc=inventory, repo_root=self.repo_root)
                        self.assertTrue(seen.ok, seen.issues)

    def test_a_backup_needs_every_seed_itself_and_not_just_as_many_rows(self) -> None:
        other = ("合成", "synthetic")
        for version, doc_path, sql_dir in self.layouts:
            self._restore_media({})
            src, snap, dump = self._build_synthetic_fixture(schema_version=version)

            def _run(backup_id: str, pairs: tuple[tuple[str, str], ...]) -> backup.BackupReport:
                return self._run_backup(backup_id=backup_id, sources=src, inventory_doc=doc_path, sql_dir=sql_dir,
                                        snapshot_provider=_SyntheticSnapshotProvider(replace(snap, synonym_pairs=pairs), dump))

            self.assertEqual(_run("bk-a", SEEDS).state, "verified")
            kept = _tree(self.dest_dir)
            for n, (label, pairs, missing) in enumerate((
                ("none", (), 28), ("one", SEEDS[:1], 27), ("one gone", SEEDS[1:], 1), ("one swapped, same count", (*SEEDS[1:], other), 1),
                ("one the other way round, same count", (*SEEDS[1:], SEEDS[0][::-1]), 1), ("one gone, more rows", (*SEEDS[1:], other, ("合成", "made up")), 1),
                ("as many rows, none of them a seed", tuple(("合成", str(n)) for n in range(28)), 28),
            )):
                with self.subTest(version, seeds=label):
                    rep = _run(f"bk-{n}", pairs)
                    self.assertEqual((rep.error_code, rep.error_details["missing_seeds"], rep.known_good_backup_id), ("MISSING_SYNONYM_SEEDS", missing, "bk-a"))
                    self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, kept)
            self.assertEqual(_run("bk-more", (*SEEDS, other)).state, "verified")       # a pair that somebody added is no fault
            self.assertEqual(json.loads((self.dest_dir / "verified/bk-more/manifest.json").read_text("utf-8"))["consistent_point"]["synonyms_count"], 29)

            # The definition itself differs from what the database holds, with the same number of pairs.
            script = sql_dir / "001_schema.sql"
            script.write_text(script.read_text("utf-8").replace("('酒店','hotel')", "('酒店','motel')"), encoding="utf-8")
            self.assertEqual(len(backup.load_inventory_contract(doc_path, sql_dir).synonym_seeds), 28)
            self.assertEqual(_run("bk-other-001", SEEDS).error_code, "MISSING_SYNONYM_SEEDS")

    def test_an_unreadable_seed_definition_or_inventory_is_an_explicit_failure(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        kept = _tree(self.dest_dir)

        def _refused(label: str, doc_path: Path) -> None:
            with self.subTest(label):
                with self.assertRaises(backup.BackupFailure) as cm:
                    backup.load_inventory_contract(doc_path, self.sql_035)
                self.assertEqual(cm.exception.code, "INVENTORY_CONTRACT_ERROR")
                self.assertEqual(self._run_backup(backup_id="bk-b", inventory_doc=doc_path).error_code, "INVENTORY_CONTRACT_ERROR")
                self.assertEqual(_tree(self.dest_dir), kept)

        path = self.sql_035 / "001_schema.sql"
        script = path.read_text("utf-8")
        statement, hotel = _seed_statement(script), "('酒店','hotel')"
        for label, changed in {
            "no statement": script.replace(statement, ""),
            "commented out": script.replace(statement, "-- " + statement.replace("\n", "\n-- ")),
            "cut inside a pair": script[:script.index(hotel) + 6],
            "cut after a pair": script[:script.index(hotel) + len(hotel)],
            "no pairs": script.replace(statement, "INSERT INTO synonyms (term, alt) VALUES ;"),
            "a word without quotes": script.replace(hotel, "('酒店',hotel)"),
            "a pair with one word": script.replace(hotel, "('酒店')"),
            "a quote inside a word": script.replace(hotel, "('酒店','ho''tel')"),
            "a pair twice": script.replace(hotel, f"{hotel}, {hotel}"),
            "columns the other way round": script.replace("synonyms (term, alt)", "synonyms (alt, term)"),
            "a second statement": script + "\nINSERT INTO synonyms (term, alt) VALUES ('合成','synthetic')",
        }.items():
            self.assertNotEqual(changed, script, label)
            path.write_text(changed, encoding="utf-8")
            _refused(label, self.doc_035)
        path.write_bytes(script.encode("utf-8").replace("酒店".encode(), b"\xff\xfe"))
        _refused("not UTF-8", self.doc_035)
        path.unlink()
        _refused("no such file", self.doc_035)
        path.write_text(script.replace("), (", ") ,\n\t( ").replace("','", "' , '"), encoding="utf-8")       # laid out differently, the same pairs
        self.assertEqual(backup.load_inventory_contract(self.doc_035, self.sql_035).synonym_seeds, set(SEEDS))

        text, damaged = self.doc_035.read_text("utf-8"), self.root / "inventory_damaged.md"
        row, = (ln + "\n" for ln in text.splitlines() if ln.startswith("| `synonyms` |"))
        for label, changed in {
            "row gone": text.replace(row, ""), "row twice": text.replace(row, row * 2),
            "row in Class B": _inject_md_rows(text.replace(row, ""), "2.2 B 类", [row.rstrip()]), "row in both": _inject_md_rows(text, "2.2 B 类", [row.rstrip()]),
            "section gone": text.replace(_section_slice(text, "2.1 A 类"), ""), "cut short": text[:text.index(row)], "empty": "",
        }.items():
            damaged.write_text(changed, encoding="utf-8")
            _refused(label, damaged)

        # Verifying and recovering need the seeds too. Without them they say so and change nothing.
        with mock.patch.object(backup, "_sql_scripts", return_value={}):
            self.assertEqual(self._verify().error_code, "INVENTORY_CONTRACT_ERROR")
            with self.assertRaises(backup.BackupFailure) as cm:
                self._recover("rollback")
        self.assertEqual((cm.exception.code, _tree(self.dest_dir)), ("INVENTORY_CONTRACT_ERROR", kept))
        self.assertTrue(self._verify().ok)

    def test_macos_probe_is_tied_to_the_destination_volume_and_refuses_doubt(self) -> None:
        """No device is opened and diskutil never runs: /dev, stat and subprocess are all synthetic."""
        def _probe(info: dict | bytes | Exception, device: str | None = "disk9s1") -> backup.VolumeEncryptionStatus:
            raw = info if isinstance(info, (bytes, Exception)) else plistlib.dumps(info)
            run = mock.Mock(side_effect=raw) if isinstance(raw, Exception) else mock.Mock(return_value=mock.Mock(stdout=raw))
            with mock.patch.object(backup, "_volume_device", return_value=device), mock.patch.object(backup.subprocess, "run", run):
                status = backup.probe_macos_encrypted_volume(self.dest_dir)
            if device is None:
                run.assert_not_called()
            else:
                self.assertEqual(run.call_args.args[0], ["/usr/sbin/diskutil", "info", "-plist", "/dev/disk9s1"])
            return status

        good = {"DeviceIdentifier": "disk9s1", "FileVault": True, "Encryption": True}
        self.assertEqual(_probe(good), backup.VolumeEncryptionStatus(True, "filevault"))
        for info in ({**good, "FileVault": False}, {**good, "DeviceIdentifier": "disk9s2"}, {"FileVault": True}, {**good, "FileVault": 1}, {}, b"junk",
                     OSError(errno.ENOENT, "synthetic"), backup.subprocess.TimeoutExpired("diskutil", 15),
                     backup.subprocess.CalledProcessError(1, "diskutil")):
            self.assertFalse(_probe(info).encrypted, info)
        self.assertFalse(_probe(good, device=None).encrypted)

        # The volume is found by device number. No match, or two, is doubt.
        nodes = {"disk9": 1, "disk9s1": 7, "rdisk9s1": 7, "disk9s2": 8, "null": 7}
        entries = [SimpleNamespace(name=n, path=f"/dev/{n}") for n in nodes]
        scan = mock.MagicMock()
        scan.return_value.__enter__.return_value = entries
        for dev, expected in ((7, "disk9s1"), (5, None)):
            fake = lambda p, dev=dev: SimpleNamespace(st_dev=dev, st_rdev=nodes.get(Path(p).name))      # noqa: E731
            with mock.patch.object(backup.os, "scandir", scan), mock.patch.object(backup.os, "stat", fake):
                self.assertEqual(backup._volume_device(self.dest_dir), expected)
        nodes["disk9s3"] = 7
        entries.append(SimpleNamespace(name="disk9s3", path="/dev/disk9s3"))
        with mock.patch.object(backup.os, "scandir", scan), mock.patch.object(backup.os, "stat", lambda p: SimpleNamespace(st_dev=7, st_rdev=nodes.get(Path(p).name))):
            self.assertIsNone(backup._volume_device(self.dest_dir))

        # Only macOS with diskutil has a probe; elsewhere the command line gets none and create refuses.
        for platform, there, wired in (("darwin", True, True), ("darwin", False, False), ("linux", True, False)):
            with mock.patch.object(backup.sys, "platform", platform), mock.patch.object(backup.os, "access", return_value=there):
                self.assertEqual(backup.host_volume_probe() is backup.probe_macos_encrypted_volume, wired)

    def test_cli_inspect_verify_recover_and_fail_closed_create(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-cli-1").state, "verified")

        # 1. Default repo_root rejects destination inside actual repo (sanitized stderr).
        err_buf = io.StringIO()
        with redirect_stderr(err_buf):
            rc_repo = backup.cli_main(["inspect", "--destination", str(self.dest_dir)])
        self.assertEqual(rc_repo, 1)
        self.assertIn("REPO_DESTINATION_FORBIDDEN", err_buf.getvalue())
        self.assertNotIn(CANARY_PRIVATE_SEG, err_buf.getvalue())

        # 2. inspect & verify via CLI succeed offline with injected synthetic volume_probe.
        out_insp = io.StringIO()
        with redirect_stdout(out_insp):
            rc_i = backup.cli_main(["inspect", "--destination", str(self.dest_dir)], repo_root=self.repo_root)
        self.assertEqual(rc_i, 0)
        self.assertEqual(json.loads(out_insp.getvalue())["current"]["backup_id"], "bk-cli-1")

        out_ver = io.StringIO()
        with redirect_stdout(out_ver):
            rc_v = backup.cli_main(
                ["verify", "--destination", str(self.dest_dir), "--json"],
                repo_root=self.repo_root,
                volume_probe=_verified_volume_probe,
            )
        self.assertEqual(rc_v, 0)
        v_json = json.loads(out_ver.getvalue())
        self.assertTrue(v_json["ok"] and v_json["volume_verified"])
        self.assertNotIn(CANARY_PRIVATE_SEG, out_ver.getvalue())

        # 3. CLI create fails closed on unknown protection AND when no volume_probe is wired offline.
        out_unk = io.StringIO()
        with redirect_stdout(out_unk):
            rc_unk = backup.cli_main(
                ["create", "--destination", str(self.dest_dir), "--protection", "aead-aes256-gcm", "--json"],
                repo_root=self.repo_root,
            )
        self.assertEqual(rc_unk, 1)
        self.assertEqual(json.loads(out_unk.getvalue())["error_code"], "UNSUPPORTED_PROTECTION")

        out_np = io.StringIO()
        with redirect_stdout(out_np):
            rc_np = backup.cli_main(
                ["create", "--destination", str(self.dest_dir), "--protection", "encrypted-volume", "--json"],
                repo_root=self.repo_root,
            )
        self.assertEqual(rc_np, 1)
        self.assertEqual(json.loads(out_np.getvalue())["error_code"], "VOLUME_PROTECTION_UNVERIFIED")

        # The real entry point hands over the platform probe (not run here), and a probe that says no refuses create.
        with mock.patch.object(backup, "cli_main", return_value=0) as entry, mock.patch.object(backup, "host_volume_probe", return_value=_verified_volume_probe):
            self.assertEqual(cli.main(["backup", "inspect", "--destination", "/synthetic"]), 0)
        entry.assert_called_once_with(["inspect", "--destination", "/synthetic"], volume_probe=_verified_volume_probe)
        out_no = io.StringIO()
        with redirect_stdout(out_no):
            rc_no = backup.cli_main(["create", "--destination", str(self.dest_dir), "--json"], repo_root=self.repo_root,
                                    volume_probe=lambda _: backup.VolumeEncryptionStatus(False, "encrypted-at-rest-without-filevault"))
        self.assertEqual((rc_no, json.loads(out_no.getvalue())["error_code"]), (1, "UNPROTECTED_DESTINATION"))
        self.assertEqual(self._verify().backup_id, "bk-cli-1")

        # 4. CLI recover subcommand works cleanly (no pending publication -> ok).
        out_rec = io.StringIO()
        with redirect_stdout(out_rec):
            rc_rec = backup.cli_main(
                ["recover", "--destination", str(self.dest_dir), "--action", "rollback"],
                repo_root=self.repo_root,
            )
        self.assertEqual(rc_rec, 0)
        self.assertEqual(json.loads(out_rec.getvalue())["status"], "no_pending_publication")


    # ───────────── One held destination ─────────────

    def _swap(self, kind: str) -> None:
        """The chosen folder is moved aside and something else takes its name."""
        aside = self.root / "aside"
        self.dest_dir.rename(aside)
        if kind == "lookalike":
            shutil.copytree(aside, self.dest_dir)
        elif kind == "symlink":
            (self.root / "elsewhere").mkdir(exist_ok=True)
            self.dest_dir.symlink_to(self.root / "elsewhere")
        else:
            self.dest_dir.mkdir()
            if kind == "unrelated file":
                (self.dest_dir / "current.json").write_bytes(b"synthetic, not ours")
        self.replacement = _tree(self.dest_dir, folders=True)

    def _swap_back(self, label: object) -> None:
        self.assertEqual(_tree(self.dest_dir, folders=True), self.replacement, f"{label}: the replacement was changed")
        (Path.unlink if self.dest_dir.is_symlink() else shutil.rmtree)(self.dest_dir)
        (self.root / "aside").rename(self.dest_dir)
        self.assertEqual((self.dest_dir / "unrelated.txt").read_bytes(), b"synthetic")

    def _swap_at_change(self, n: int, kind: str):
        """Patch os so that the swap happens right before the n-th change to the media. calls[0] counts the changes."""
        calls, real = [0], {name: getattr(os, name) for name in ("open", "mkdir", "replace", "unlink", "rmdir")}

        def _wrap(name: str):
            def _call(*args, **kwargs):
                if (kwargs.keys() & {"dir_fd", "src_dir_fd"}) and (name != "open" or args[1] & os.O_CREAT):
                    calls[0] += 1
                    if calls[0] == n:
                        self._swap(kind)
                return real[name](*args, **kwargs)
            return _call

        return calls, mock.patch.multiple(os, **{name: _wrap(name) for name in real})

    def test_a_replaced_destination_never_receives_anything(self) -> None:
        (self.dest_dir / "unrelated.txt").write_bytes(b"synthetic")
        stages: list[str] = []
        self.assertEqual(self._run_backup(backup_id="bk-a", on_stage=lambda name, _d: stages.append(name)).state, "verified")
        self.assertGreater(len(stages), 10)
        saved = _tree(self.dest_dir)

        def _check(label: object, rep: backup.BackupReport) -> None:
            self.assertEqual(rep.state, "failed", label)
            self._swap_back(label)
            self.assertEqual(rep.recovery_required, (self.dest_dir / "publish.json").exists(), label)
            if rep.recovery_required:        # back in place, the original can be finished or undone
                self.assertIn(self._recover("complete" if len(str(label)) % 2 else "rollback")["active_backup_id"], ("bk-a", "bk-b"))
            self.assertTrue(self._verify().ok and self._verify("bk-a").ok, label)
            self.assertEqual(self._run_backup(backup_id="bk-next").state, "verified", label)
            self._restore_media(saved)

        for stage in stages:
            for kind, error in (("empty", None), ("unrelated file", None), ("lookalike", None), ("symlink", None), ("lookalike", errno.EIO)):
                def _hook(name: str, _d: Path) -> None:
                    if name == stage:
                        self._swap(kind)
                        if error:
                            raise OSError(error, "synthetic")
                rep = self._run_backup(backup_id="bk-b", on_stage=_hook)
                if not error:
                    self.assertEqual("DESTINATION_REPLACED", rep.error_details.get("underlying_code", rep.error_code), (stage, kind))
                _check((stage, kind, error), rep)

        # Between any two changes, such as in the middle of the dump, not only where the tool reports a stage.
        calls, patch = self._swap_at_change(0, "")
        with patch:
            self.assertEqual(self._run_backup(backup_id="bk-b").state, "verified")
        self._restore_media(saved)
        for n in (3, 4, 5, calls[0], *range(2, calls[0], 5)):       # 3 to 5: the run's folder and its first file. The last one: the journal goes
            patch = self._swap_at_change(n, ("empty", "lookalike")[n % 2])[1]
            with patch:
                rep = self._run_backup(backup_id="bk-b")
            _check(n, rep)

        # The protection probe goes by name, so it must not vouch for another folder.
        def _probe(_: Path) -> backup.VolumeEncryptionStatus:
            self._swap("empty")
            return _verified_volume_probe(_)
        with backup._Media(self.dest_dir.resolve()) as media, self.assertRaises(backup.BackupFailure) as cm:
            backup._verify_volume_protection(backup.ProtectionConfig(volume_probe=_probe), media, "preflight")
        self.assertEqual(cm.exception.code, "DESTINATION_REPLACED")
        self._swap_back("probe")

    def test_recovery_and_reading_stay_with_the_chosen_destination(self) -> None:
        (self.dest_dir / "unrelated.txt").write_bytes(b"synthetic")
        self._interrupt_publication()
        pending = _tree(self.dest_dir)
        self._recover("rollback")
        orphan = {k.replace("verified/bk-b", "writing/bk-b"): v for k, v in pending.items() if k not in ("publish.json", "current.json")}
        orphan["current.json"] = (self.dest_dir / "current.json").read_bytes()
        state = json.loads(orphan["writing/bk-b/state.json"])
        orphan["writing/bk-b/state.json"] = json.dumps({**state, "state": "writing"}).encode()

        def _reconcile() -> None:
            self.assertEqual(backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root), ("bk-b",))

        for label, media, act, again in (
            ("rollback", pending, lambda: self._recover("rollback"), "bk-a"), ("complete", pending, lambda: self._recover("complete"), "bk-b"),
            ("reconcile", orphan, _reconcile, "bk-a"),
        ):
            self._restore_media(media)
            calls, patch = self._swap_at_change(0, "")
            with patch:
                act()
            self.assertGreater(calls[0], 3)
            for n in range(1, calls[0] + 1):
                with self.subTest(label, change=n):
                    self._restore_media(media)
                    patch = self._swap_at_change(n, ("lookalike", "empty")[n % 2])[1]
                    with patch, self.assertRaises(backup.BackupFailure):
                        act()
                    self._swap_back(n)
                    if label != "reconcile":
                        self._recover(label)
                    self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")
                    self.assertTrue(self._verify(again).ok)

        # Reading: what was read from the held folder is not reported as the state of what now has its name.
        real_hash = backup._Media.hash

        def _hash(media: backup._Media, rel: str):
            if not (self.root / "aside").exists():
                self._swap("lookalike")
            return real_hash(media, rel)

        with mock.patch.object(backup._Media, "hash", _hash):
            self.assertEqual(self._verify().error_code, "DESTINATION_REPLACED")
        self._swap_back("verify")

        # A folder of the tool that is on another medium is refused before anything is written into it.
        real_lstat = backup._Media.lstat

        def _lstat(media: backup._Media, rel: str):
            st = real_lstat(media, rel)
            return os.stat_result((*st[:2], st.st_dev + 1, *st[3:10])) if rel == "verified" else st

        before = _tree(self.dest_dir)
        with mock.patch.object(backup._Media, "lstat", _lstat):
            self.assertEqual(self._run_backup(backup_id="bk-m").error_code, "UNSAFE_DESTINATION_ENTRY")
        self.assertEqual(_tree(self.dest_dir), before)

    # ───────────── Which lines of an erased batch may survive ─────────────

    def test_an_erased_batch_holds_only_what_the_ledger_lets_survive(self) -> None:
        at = lambda ms: lambda r: r["t_captured"] == backup._EPOCH + timedelta(milliseconds=ms)      # noqa: E731
        named = lambda *ids: lambda r: r["ext_id"] in ids      # noqa: E731
        a, b, y, z = (_record_line(x) for x in "abyz")
        seen_later = _record_line("a", t_captured_ms=2)
        old, new = _record_line("v", "old"), _record_line("v", "new", t_captured_ms=2)
        moved = _record_line("v", "old", t_event_ms=2)
        film, film_2 = (_video_line({"dark": 0, f"light-{ms}": 1}, str(ms), t_captured_ms=ms) for ms in (1, 2))
        # label, batches before it, its lines, what is erased, other lawful remains, remains that are not
        cases = [
            ("one of two", [], [a, y], named("y"), [], [[y], [], [b], [a, a], [a, b], [_record_line("a", "changed")], [_record_line("a", t_event_ms=2)]]),
            ("swapped for a repeat", [], [a, b, y], named("y"), [], [[a, a], [a], [a, y], [b, y]]),
            ("identical observation", [[a]], [seen_later, y], named("y"), [], [[y], [], [_record_line("a", "changed", t_captured_ms=2)]]),
            ("exact repeat, which has no row", [[a]], [a, y], named("y"), [[]], [[y], [b]]),
            ("all erased", [], [y, z], named("y", "z"), [], [[y], [z]]),
            ("erased where it was only seen", [[y]], [_record_line("y", t_captured_ms=2), a], named("y"), [], [[_record_line("y", t_captured_ms=2)], []]),
            ("two versions of one moment", [], [a, old, new], at(1), [[new]], [[old], [a], [a, new]]),
            ("the old version, elsewhere", [[old]], [new, a, y], lambda r: named("y")(r) or named("v")(r) and at(1)(r), [[a, new]], [[a, old], [new]]),
            ("another moment", [], [old, moved], lambda r: r["t_event"] == backup._EPOCH + timedelta(milliseconds=1), [], [[old], []]),
            ("video stored blackened", [], [film, y], named("y"), [], [[y], [], [_video_line({"dark": 0, "light-1": 2})]]),
            ("video", [], [_video_line({"light": 0}), y], named("y"), [], [[y], [], [_video_line({"light": 1})]]),
            ("one of two such videos", [], [film, film_2, a], at(1), [], [[film], [film, a]]),
        ]
        for suffix in (".jsonl", ".jsonl.zst", ".jsonl.gz"):
            for label, before, lines, gone, lawful, unlawful in cases:
                for tombstone in (False, True) if gone.__qualname__.count("named") and label != "the old version, elsewhere" else (False,):
                    with self.subTest(label, suffix=suffix, tombstone=tombstone):
                        ledger = _Ledger()
                        for earlier in before:
                            ledger.receive(BATCH_HEADER + b"".join(earlier))
                        pack = lambda keep, head=BATCH_HEADER: ingest._compress(head + b"".join(keep), suffix)      # noqa: E731
                        sha = ledger.receive(pack(lines), ("dark",))
                        ledger.erase(gone, tombstone=tombstone)
                        record = ledger.record(sha)
                        self.assertLess(record.required_lines, record.received_lines)

                        def _judge(raw: bytes) -> tuple[str | None, bool]:
                            (_, judged, problem, unrecorded), = backup.check_batches(ledger, [record], lambda _: raw)
                            self.assertEqual(judged, _sha256_bytes(raw))
                            return problem, unrecorded

                        self.assertEqual(_judge(ledger.files[sha]), (None, "no row" in label))
                        for keep in lawful:
                            self.assertIsNone(_judge(pack(keep))[0], keep)
                        for keep in (lines, *unlawful):
                            self.assertIsNotNone(_judge(pack(keep))[0], keep)
                        kept = ingest._decompress(ledger.files[sha], None)[0]
                        for raw in (BATCH_HEADER.replace(b"1", b"2", 1) + kept.removeprefix(BATCH_HEADER), kept + BATCH_HEADER, kept + b"{", kept + b"[]\n"):
                            self.assertIsNotNone(_judge(ingest._compress(raw, suffix))[0], raw)       # including a header version ingest does not accept

    def test_a_backup_refuses_an_archive_that_still_holds_erased_lines(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        batch = self.snapshot.batches[1]
        source = self.archive_dir / batch.object_key
        lawful = source.read_bytes()
        full = ingest._compress(BATCH_HEADER + _record_line("kept-2") + _record_line("erased-2", "x" * 400), ".jsonl.zst")
        self.assertEqual(_sha256_bytes(full), batch.batch_sha256)
        only_erased = ingest.strip_batch(full, lambda r: r["ext_id"] == "kept-2")
        for n, raw in enumerate((full, only_erased)):
            for stage in (None, "write_batches"):         # there from the start, or put there after the batch was judged
                self._write_stable_file(source, lawful if stage else raw)
                rep = self._run_backup(backup_id=f"bk-{n}-{stage}", on_stage=lambda name, _d: self._write_stable_file(source, raw) if name == stage else None)
                self.assertEqual((rep.state, rep.error_code, rep.known_good_backup_id), ("failed", "SOURCE_BATCH_DAMAGED", "bk-a"), (n, stage))
                for private in ("kept-2", "erased-2", "synthetic", CANARY_PRIVATE_SEG, batch.batch_sha256):
                    self.assertNotIn(private, json.dumps(rep.to_dict(), ensure_ascii=False) + backup.format_report(rep))
        self._write_stable_file(source, lawful)
        blind = replace(self.snapshot, check_batches=None)
        self.assertEqual(self._run_backup(backup_id="bk-blind", snapshot_provider=_SyntheticSnapshotProvider(blind, self.dump_bytes)).error_code, "BATCH_EVIDENCE_MISSING")
        self.assertEqual(self._run_backup(backup_id="bk-b").state, "verified")

    # ───────────── The only intact payload stays ─────────────

    _PUBLISHING = ("before_promote", "after_promote_move", "before_current_replace", "after_current_replace")

    def _run_with(self, stage: str, act, backup_id: str = "bk-b", **more) -> backup.BackupReport:
        return self._run_backup(backup_id=backup_id, on_stage=lambda name, d: act(d) if name == stage else None, **more)

    def _cut_power(self, stage: str, act=lambda run: None, **more) -> None:
        """bk-b stops dead at this stage, right after act."""
        def _stop(run: Path) -> None:
            act(run)
            raise _PowerCut

        with self.assertRaises(_PowerCut):
            self._run_with(stage, _stop, **more)

    def _filed(self, backup_id: str) -> dict:
        return json.loads((self.dest_dir / "failed" / backup_id / "failure_report.json").read_text("utf-8"))

    def _reconcile(self) -> tuple[str, ...]:
        return backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root)

    def _in_run(self, run: str) -> dict[str, bytes]:
        return {k.removeprefix(f"{run}/"): v for k, v in _tree(self.dest_dir).items() if k.startswith(f"{run}/payload/")}

    def _files_by_kind(self, backup_id: str) -> dict[str, str]:
        doc = json.loads((self.dest_dir / "verified" / backup_id / "manifest.json").read_text("utf-8"))
        return {a["category"]: a["relative_path"] for a in doc["artifacts"] if a["stored_bytes"]}

    def test_a_damaged_previous_backup_never_costs_the_new_payload(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved, files = _tree(self.dest_dir), self._files_by_kind("bk-a")
        self.assertEqual(files.keys(), {"db", "blob", "batch", "handfile"})
        payload = {k.partition("bk-a/")[2]: v for k, v in saved.items() if k.startswith("verified/bk-a/payload/")}

        def _payload_of(bucket: str) -> dict[str, bytes]:
            return {k.partition("bk-b/")[2]: v for k, v in _tree(self.dest_dir).items() if k.startswith(f"{bucket}/bk-b/payload/")}

        def _eio(_: Path) -> None:
            raise OSError(errno.EIO, "synthetic")

        for stage in self._PUBLISHING:
            for kind, rel in files.items():
                with self.subTest(stage, damaged=kind):
                    self._restore_media(saved)
                    _flip_single_byte(self.dest_dir / "verified/bk-a" / rel)
                    rep = self._run_with(stage, _eio)
                    self.assertEqual((rep.state, rep.known_good_backup_id, rep.known_good_preserved), ("failed", None, False))
                    if stage == "before_promote":        # nothing was promoted: there is no publication to recover, but the copy stays
                        self.assertFalse(rep.recovery_required)
                        self.assertEqual(_payload_of("failed"), payload)
                        self.assertEqual(self._overview()["failed_with_payload"], ["bk-b"])
                        continue
                    self.assertEqual((rep.error_code, rep.recovery_required), ("PUBLICATION_AMBIGUOUS", True))
                    self.assertEqual(_payload_of("verified"), payload)
                    before = _tree(self.dest_dir)
                    with self.assertRaises(backup.BackupFailure) as cm:
                        self._recover("rollback")
                    self.assertEqual(cm.exception.code, "PREVIOUS_HEAD_UNVERIFIABLE")
                    self.assertEqual(_tree(self.dest_dir), before)
                    self.assertEqual(self._recover("complete")["active_backup_id"], "bk-b")
                    self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-b"))
                    self.assertTrue((self.dest_dir / "verified/bk-a" / rel).exists())

        # Both damaged: nobody can be called good, and nothing goes away.
        self._restore_media(saved)
        _flip_single_byte(self.dest_dir / "verified/bk-a" / files["db"])
        rep = self._run_with("after_current_replace", lambda d: _flip_single_byte(d / files["db"]))
        self.assertEqual((rep.error_code, rep.known_good_backup_id, rep.recovery_required), ("PUBLICATION_AMBIGUOUS", None, True))
        self._assert_refused_untouched("both damaged")

    def test_a_byte_changed_while_publishing_is_never_reported_verified(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved = _tree(self.dest_dir)
        good = {k: v for k, v in saved.items() if k.startswith("verified/bk-a/")}
        for stage in self._PUBLISHING:
            for rel in (*self._files_by_kind("bk-a").values(), "manifest.json", "manifest.sha256"):
                with self.subTest(stage, changed=rel.split("/")[-1][:12]):
                    self._restore_media(saved)
                    rep = self._run_with(stage, lambda d: _flip_single_byte(d / rel, offset=2))
                    self.assertEqual((rep.state, rep.known_good_backup_id, rep.recovery_required), ("failed", "bk-a", False))
                    self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-a"))
                    now = _tree(self.dest_dir)
                    self.assertEqual({k: now.get(k) for k in good}, good)

    def test_an_intact_orphan_keeps_its_payload_unless_the_head_is_whole(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        head = _tree(self.dest_dir)
        run = {k.replace("verified/bk-a", "writing/bk-a"): v for k, v in head.items() if k.startswith("verified/bk-a/")}
        run["writing/bk-a/state.json"] = json.dumps({**json.loads(run["writing/bk-a/state.json"]), "state": "writing"}).encode()
        orphan = {k.replace("bk-a", "bk-o"): v.replace(b"bk-a", b"bk-o") if k.endswith(("state.json", "manifest.json")) else v for k, v in run.items()}
        orphan["writing/bk-o/manifest.sha256"] = _sha256_bytes(orphan["writing/bk-o/manifest.json"]).encode()
        for label, media, damage, kept in (("whole head", head, False, False), ("damaged head", head, True, True), ("no head", {}, False, True)):
            with self.subTest(label):
                self._restore_media({**media, **orphan})
                if damage:
                    _flip_single_byte(self.dest_dir / "verified/bk-a/payload/db/snapshot.pgdump")
                self.assertEqual(backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root), ("bk-o",))
                self.assertEqual((self.dest_dir / "failed/bk-o/payload/db/snapshot.pgdump").exists(), kept)
                report = json.loads((self.dest_dir / "failed/bk-o/failure_report.json").read_text("utf-8"))
                self.assertEqual(report["known_good_preserved"], not damage)

    # ───────────── Partial, complete, published: who may remove what ─────────────

    def test_a_complete_payload_goes_only_when_another_backup_is_whole(self) -> None:
        def _raise(exc: BaseException):
            raise exc

        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved = _tree(self.dest_dir)
        payload = {k.partition("bk-a/")[2]: v for k, v in saved.items() if k.startswith("verified/bk-a/payload/")}
        self.assertEqual(len(payload), 11)
        owner = saved["verified/bk-a/state.json"].replace(backup.MANAGED_BY.encode(), b"lobal_helper.backup")
        priors = {      # what is on the media before, which backup may be called good, whether anything good was lost
            "none": ({}, None, True), "whole": (saved, "bk-a", True),
            "damaged dump": ({**saved, "verified/bk-a/payload/db/snapshot.pgdump": b"damaged"}, None, False),
            "damaged owner": ({**saved, "verified/bk-a/state.json": owner}, None, False),
        }
        real = backup._require_verified

        def _after_verification(report, summary: str) -> None:
            real(report, summary)
            raise KeyboardInterrupt

        def _live(stage: str, exc: BaseException) -> backup.BackupReport:
            return self._run_with(stage, lambda _: _raise(exc))

        def _verified_then_stopped() -> backup.BackupReport:
            with mock.patch.object(backup, "_require_verified", _after_verification):
                return self._run_backup(backup_id="bk-b")

        def _freeze_lost() -> backup.BackupReport:
            freeze = _StrictFreezeGuard()
            return self._run_backup(backup_id="bk-b", mode="online", deletion_freeze=freeze, on_stage=lambda name, _: freeze.drop() if name == "before_verify" else None)

        def _restart(stage: str) -> dict:
            self._cut_power(stage)
            self.assertEqual(backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root), ("bk-b",))
            return json.loads((self.dest_dir / "failed/bk-b/failure_report.json").read_text("utf-8"))

        stops = {      # how the run ends, and whether its manifest was there by then
            "interrupted before verification": (lambda: _live("before_verify", KeyboardInterrupt()), True),
            "disk error before verification": (lambda: _live("before_verify", OSError(errno.EIO, "synthetic")), True),
            "interrupted right after verification": (_verified_then_stopped, True),
            "deletion freeze lost": (_freeze_lost, True),
            "interrupted before promotion": (lambda: _live("before_promote", KeyboardInterrupt()), True),
            "power cut before verification": (lambda: _restart("before_verify"), True),
            "interrupted before the manifest": (lambda: _live("write_manifest", KeyboardInterrupt()), False),
            "power cut before the manifest": (lambda: _restart("write_manifest"), False),
        }
        for prior, (media, good, preserved) in priors.items():
            for stop, (run, complete) in stops.items():
                if prior == "damaged owner" and not stop.startswith("interrupted right"):
                    continue
                with self.subTest(prior=prior, stop=stop):
                    self._restore_media(media)
                    if prior == "damaged owner":       # a head like this blocks a backup from the start, so it is damaged while one runs
                        self._restore_media(saved)
                        with mock.patch.object(backup, "_require_verified", lambda *a: ((self.dest_dir / "verified/bk-a/state.json").write_bytes(owner), _after_verification(*a))):
                            rep = self._run_backup(backup_id="bk-b")
                    else:
                        rep = run()
                    doc = rep if isinstance(rep, dict) else json.loads(json.dumps(rep.to_dict()))
                    now = _tree(self.dest_dir)
                    unprovable = stop == "power cut before the manifest"       # only the process that wrote it could have told whose it is
                    kept = unprovable or (complete and good is None)
                    self.assertEqual({k.partition("bk-b/")[2]: v for k, v in now.items() if "bk-b/payload/" in k}, payload if kept else {})
                    self.assertEqual({k: v for k, v in now.items() if not k.startswith("failed/")}, dict(sorted(media.items())), "the previous state is not touched")
                    self.assertEqual(self._overview()["failed_with_payload"], ["bk-b"] if kept else [])
                    said = {n.partition(":")[0] for n in doc["notices"]}
                    self.assertEqual(("payload_kept" in said, "previous_backup_not_reread" in said), (kept, bool(media) and not complete))
                    self.assertEqual((doc["state"], doc["recovery_required"]), ("failed", False))
                    # A partial write needs no other copy, so nothing was read, and the notice says that.
                    self.assertEqual((doc["known_good_backup_id"], doc["known_good_preserved"]), (good, preserved) if complete else ("bk-a" if media else None, True))
                    self.assertEqual(doc, json.loads(now["failed/bk-b/failure_report.json"]))
                    if kept and complete:        # what was kept is whole, but no head was declared
                        with backup._Media(self.dest_dir.resolve()) as held:
                            self.assertTrue(backup._verify_backup_dir(held, "failed/bk-b", contract=self.contract_035, states=("failed",)).ok)
                    if isinstance(rep, backup.BackupReport) and not preserved and complete:
                        self.assertIn("preserved=False", backup.format_report(rep))
                    if prior != "damaged owner":
                        self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")
                        self.assertEqual("failed/bk-b/payload/db/snapshot.pgdump" in _tree(self.dest_dir), kept)

    def test_an_interrupted_run_is_reported_with_its_own_mode_and_scope(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        head = _tree(self.dest_dir)
        for mode, db_scope in (("quiet", "authoritative"), ("quiet", "full"), ("online", "authoritative"), ("online", "full")):
            def _kind() -> dict:       # a guard serves one run
                return {"mode": mode, "db_scope": db_scope, "deletion_freeze": _StrictFreezeGuard() if mode == "online" else None}

            for stage, error_stage, files in (("preflight", "preflight", 0), ("write_blobs", "write_blobs", 1), ("before_verify", "verifying", 11)):
                for previous in (head, {}):
                    with self.subTest(mode=mode, db_scope=db_scope, stage=stage, previous=bool(previous)):
                        self._restore_media(previous)
                        self._cut_power(stage, **_kind())
                        left = self._in_run("writing/bk-b")
                        self.assertEqual(len(left), files)
                        if stage == "before_verify":
                            manifest = json.loads((self.dest_dir / "writing/bk-b/manifest.json").read_text("utf-8"))
                            self.assertEqual((manifest["mode"], manifest["db_scope"]), (mode, db_scope))
                        self.assertEqual(self._reconcile(), ("bk-b",))
                        report = self._filed("bk-b")
                        self.assertEqual((report["mode"], report["db_scope"], report["error_code"], report["error_stage"]), (mode, db_scope, "INTERRUPTED", error_stage))
                        # What goes is decided as before: only a complete run, and only next to a whole backup.
                        self.assertEqual(self._in_run("failed/bk-b"), {} if previous and stage == "before_verify" else left)
                        self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, previous)
                        self.assertEqual(self._verify().ok, bool(previous))

            # The next backup files it too, and is itself of another kind.
            with self.subTest("filed by the next backup", mode=mode, db_scope=db_scope):
                self._restore_media(head)
                self._cut_power("write_blobs", **_kind())
                other = "full" if db_scope == "authoritative" else "authoritative"
                rep = self._run_backup(backup_id="bk-c", db_scope=other)
                self.assertEqual((rep.state, rep.mode, rep.db_scope, rep.reconciled_interrupted), ("verified", "quiet", other, ("bk-b",)))
                self.assertEqual((self._filed("bk-b")["mode"], self._filed("bk-b")["db_scope"]), (mode, db_scope))

    def test_an_interrupted_run_that_does_not_say_its_mode_or_scope_is_reported_unknown(self) -> None:
        self._cut_power("before_verify", db_scope="full")
        media = _tree(self.dest_dir)
        state = json.loads(media["writing/bk-b/state.json"])
        before = {k: v for k, v in state.items() if k not in ("mode", "db_scope")}       # what earlier versions wrote
        for label, doc, expected in (
            ("an earlier version", before, ("unknown", "unknown")), ("only the mode", {**before, "mode": "quiet"}, ("quiet", "unknown")),
            ("other words", {**state, "mode": CANARY_TEXT, "db_scope": "everything"}, ("unknown", "unknown")),
            ("other types", {**state, "mode": ["quiet"], "db_scope": {"full": CANARY_TEXT}}, ("unknown", "unknown")),
            ("swapped", {**state, "mode": "full", "db_scope": "quiet"}, ("unknown", "unknown")), ("control", state, ("quiet", "full")),
        ):
            with self.subTest(label):
                self._restore_media({**media, "writing/bk-b/state.json": json.dumps(doc).encode()})
                left = self._in_run("writing/bk-b")
                self.assertEqual((len(left), self._reconcile()), (11, ("bk-b",)))
                self.assertEqual((self._filed("bk-b")["mode"], self._filed("bk-b")["db_scope"]), expected)
                self.assertNotIn(CANARY_TEXT, json.dumps(self._filed("bk-b"), ensure_ascii=False))
                self.assertEqual(self._in_run("failed/bk-b"), left)       # it is the only copy, whatever its state.json says

    def test_a_second_interruption_leaves_the_decision_to_the_next_backup(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        with mock.patch.object(backup, "_verify_head", side_effect=KeyboardInterrupt):       # while the previous backup is being read
            rep = self._run_with("before_verify", lambda _: (_ for _ in ()).throw(KeyboardInterrupt()))
        self.assertEqual((rep.error_code, rep.known_good_preserved, rep.recovery_required), ("INTERRUPTED", False, False))
        self.assertTrue((self.dest_dir / "writing/bk-b/payload/db/snapshot.pgdump").is_file())
        rep = self._run_backup(backup_id="bk-c")
        self.assertEqual((rep.state, rep.reconciled_interrupted), ("verified", ("bk-b",)))
        self.assertEqual((self._overview()["writing"], self._overview()["failed_with_payload"]), ([], []))

    # ───────────── A success is one that verification repeats ─────────────

    def test_a_success_is_what_default_verification_says(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved = _tree(self.dest_dir)
        good = {k: v for k, v in saved.items() if k.startswith("verified/bk-a/")}
        current, state, report = self.dest_dir / "current.json", self.dest_dir / "verified/bk-b/state.json", self.dest_dir / "verified/bk-b/verify_report.json"

        def _digest(path: Path, key: str) -> None:
            sha = json.loads(path.read_bytes())[key]
            path.write_bytes(path.read_bytes().replace(sha.encode(), (("0" if sha[0] != "0" else "1") + sha[1:]).encode()))

        changes = {
            "one digit of the digest in current.json": (current, lambda: _digest(current, "manifest_sha256")),
            "one digit of the report's digest in state.json": (state, lambda: _digest(state, "verify_report_sha256")),
            "one number in the verify report": (report, lambda: self._miscount(report.parent)),
            "one character of a key in current.json": (current, lambda: current.write_bytes(current.read_bytes().replace(b"backup_id", b"backup_ie", 1))),
            "one character of the owner in state.json": (state, lambda: state.write_bytes(state.read_bytes().replace(b"local_helper", b"locbl_helper", 1))),
        }

        def _when(moment: str, change):
            """The change happens right after current.json was replaced, or while the promoted run is being read back."""
            real_replace, real_hash, fired = os.replace, backup._Media.hash, []

            def _fire() -> None:
                if not fired:
                    fired.append(moment)
                    change()

            def _replace(src, dst, **kwargs) -> None:
                real_replace(src, dst, **kwargs)
                if dst == "current.json" and moment == "after the switch":
                    _fire()

            def _hash(media, rel: str):
                if rel.startswith("verified/bk-b/") and moment == "during the read-back":
                    _fire()
                return real_hash(media, rel)

            return mock.patch.multiple(os, replace=_replace), mock.patch.object(backup._Media, "hash", _hash)

        def _conflict_is_kept(changed: Path, was: bytes) -> None:
            """Nobody was told of a success, and both copies, the journal and the conflicting file are still there."""
            now = _tree(self.dest_dir)
            self.assertNotEqual(now[str(changed.relative_to(self.dest_dir))], was)
            self.assertEqual({k: now.get(k) for k in good}, good)
            self.assertIn("verified/bk-b/payload/db/snapshot.pgdump", now)
            journal = json.loads(now["publish.json"])
            self.assertEqual((journal["new_current"]["backup_id"], journal["previous_current"]["backup_id"]), ("bk-b", "bk-a"))
            self.assertTrue(self._verify("bk-a").ok)
            self.assertFalse(self._verify().ok)
            blocked = self._run_backup(backup_id="bk-c")
            self.assertEqual((blocked.error_code, blocked.recovery_required), ("PUBLICATION_AMBIGUOUS", True))
            self._assert_refused_untouched("conflict")

        for label, (changed, change) in changes.items():
            for moment in ("after the switch", "during the read-back"):
                with self.subTest(label, moment=moment):
                    self._restore_media(saved)
                    was: list[bytes] = []
                    one, two = _when(moment, lambda: (was.append(changed.read_bytes()), change()))
                    with one, two:
                        rep = self._run_backup(backup_id="bk-b")
                    self.assertEqual((rep.state, rep.error_code, rep.recovery_required), ("failed", "PUBLICATION_AMBIGUOUS", True))
                    self.assertEqual((rep.known_good_backup_id, rep.known_good_preserved), ("bk-a", False))
                    _conflict_is_kept(changed, was[0])
                    # Whoever puts the character back can go either way.
                    changed.write_bytes(was[0])
                    conflict = _tree(self.dest_dir)
                    for action, active in (("rollback", "bk-a"), ("complete", "bk-b")):
                        self._restore_media(conflict)
                        self.assertEqual(self._recover(action)["active_backup_id"], active)
                        self.assertEqual((self._verify().ok, self._verify().backup_id), (True, active))

                    # The same after a restart, when it is recovery that finishes the publication.
                    self._restore_media(saved)
                    self.assertTrue(self._run_losing_disk("bk-b").recovery_required)
                    was.clear()
                    one, two = _when(moment, lambda: (was.append(changed.read_bytes()), change()))
                    with one, two, self.assertRaises(backup.BackupFailure):
                        self._recover("complete")
                    _conflict_is_kept(changed, was[0])
                    changed.write_bytes(was[0])
                    self.assertEqual(self._recover("complete")["active_backup_id"], "bk-b")
                    self.assertTrue(self._verify().ok)

    # ───────────── The way back is confirmed before another copy goes ─────────────

    @contextmanager
    def _right_after(self, method: str, rel: str, act):
        """act() once, immediately after the media's method has done its work on rel."""
        real, fired = getattr(backup._Media, method), []

        def _call(media, name: str, *args, **kwargs):
            out = real(media, name, *args, **kwargs)
            if name == rel and not fired:
                fired.append(name)
                act()
            return out

        with mock.patch.object(backup._Media, method, _call):
            yield
        self.assertTrue(fired, f"{method} {rel} never happened")

    def test_a_restored_head_is_read_back_before_the_other_copy_goes(self) -> None:
        current, dump = self.dest_dir / "current.json", self.dest_dir / "verified/bk-a/payload/db/snapshot.pgdump"
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved, pointer = _tree(self.dest_dir), current.read_bytes()
        sha = json.loads(pointer)["manifest_sha256"]
        bad_digit = pointer.replace(sha.encode(), (("0" if sha[0] != "0" else "1") + sha[1:]).encode())
        foreign = b'{"unrelated":"synthetic"}'
        # what is on the media before, what happens right after the head is back, which file that changes, what recovery says of it
        cases = {
            "one digit of the pointer": (saved, lambda: current.write_bytes(bad_digit), current, "CURRENT_POINTER_MISMATCH"),
            "a foreign pointer": (saved, lambda: current.write_bytes(foreign), current, "CURRENT_POINTER_MISMATCH"),
            "one byte of the previous dump": (saved, lambda: _flip_single_byte(dump), dump, "PREVIOUS_HEAD_UNVERIFIABLE"),
            "a pointer where there should be none": ({}, lambda: current.write_bytes(foreign), current, "CURRENT_POINTER_MISMATCH"),
        }

        def _nothing_was_given_up(changed: Path, was: bytes | None) -> None:
            now = _tree(self.dest_dir)
            self.assertNotEqual(now[str(changed.relative_to(self.dest_dir))], was)
            self.assertEqual(json.loads(now["publish.json"])["new_current"]["backup_id"], "bk-b")
            self.assertEqual(len([k for k in now if k.startswith("verified/bk-b/payload/")]), 11)
            self.assertFalse([k for k in now if k.startswith("failed/")])
            blocked = self._run_backup(backup_id="bk-c")
            self.assertEqual((blocked.error_code, blocked.recovery_required), ("PUBLICATION_AMBIGUOUS", True))

        for label, (media, change, changed, code) in cases.items():
            back = ("write_json" if media else "unlink", "current.json")
            was = media.get(str(changed.relative_to(self.dest_dir)))
            for live in (True, False):
                with self.subTest(label, live=live):
                    self._restore_media(media)
                    if live:
                        with self._right_after(*back, change):
                            rep = self._run_losing_disk("bk-b", once=True)
                        self.assertEqual((rep.error_code, rep.recovery_required, rep.known_good_preserved), ("PUBLICATION_AMBIGUOUS", True, False))
                        self.assertEqual(rep.error_details["not_undone_code"], code)
                        self.assertEqual(rep.known_good_backup_id, "bk-a" if media and changed == current else None)
                    else:
                        self._run_losing_disk("bk-b", head_stuck=True)
                        current.write_bytes(backup._encode_json(json.loads((self.dest_dir / "publish.json").read_bytes())["new_current"]))
                        with self._right_after(*back, change), self.assertRaises(backup.BackupFailure) as cm:
                            self._recover("rollback")
                        self.assertEqual(cm.exception.code, code)
                    _nothing_was_given_up(changed, was)
                    # Nor by trying again. Whoever mends the one file can go back after all.
                    before = _tree(self.dest_dir)
                    with self.assertRaises(backup.BackupFailure) as cm:
                        self._recover("rollback")
                    self.assertIn(cm.exception.code, (code, "CURRENT_POINTER_UNTRUSTED"))
                    self.assertEqual(_tree(self.dest_dir), before)
                    changed.unlink() if was is None else changed.write_bytes(was)
                    self.assertEqual(self._recover("rollback")["active_backup_id"], "bk-a" if media else None)
                    self.assertEqual(self._verify().error_code, None if media else "NO_VERIFIED_BACKUP")
                    self.assertEqual((self.dest_dir / "failed/bk-b/payload").exists(), not media)       # the only copy stays
                    self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

    def test_a_head_that_nobody_can_confirm_costs_no_payload(self) -> None:
        """The previous backup is whole, but current.json no longer leads to it: that is not another copy in use."""
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        current = self.dest_dir / "current.json"
        head = current.read_bytes()
        for stage in ("before_promote", "before_current_replace"):
            with self.subTest(stage):
                rep = self._run_with(stage, lambda _: current.write_bytes(b'{"unrelated":"synthetic"}'), f"bk-{stage}")
                self.assertEqual((rep.error_code, rep.known_good_preserved, rep.recovery_required), ("CURRENT_POINTER_UNTRUSTED", False, False))
                self.assertTrue([n for n in rep.notices if n.startswith("payload_kept")])
                self.assertTrue((self.dest_dir / f"failed/bk-{stage}/payload/db/snapshot.pgdump").is_file())
                self.assertEqual(current.read_bytes(), b'{"unrelated":"synthetic"}')
                current.write_bytes(head)
        self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-a"))

    # ───────────── Whose a file is ─────────────

    def test_a_file_that_only_looks_like_ours_is_never_removed(self) -> None:
        stray, data = "payload/blobs/ab/cd/abcd" + "0" * 60, b"SOMEBODY ELSE'S BYTES"
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved = _tree(self.dest_dir)
        good = {k: v for k, v in saved.items() if not k.startswith("failed/")}
        payload = {k.partition("bk-a/")[2]: v for k, v in saved.items() if k.startswith("verified/bk-a/payload/")}

        def _plant(run: Path, name: str = stray) -> None:
            (run / name).parent.mkdir(parents=True, exist_ok=True)
            (run / name).write_bytes(data)

        def _plant_and_stop(run: Path) -> None:
            _plant(run)
            raise KeyboardInterrupt

        # Live: the process knows what it wrote, so it can tell in every stage, with a manifest and without.
        for stage, act in (("write_batches", _plant_and_stop), ("write_manifest", _plant_and_stop), ("before_verify", _plant), ("before_promote", _plant),
                           ("after_promote_move", _plant), ("before_verify", lambda run: _plant(run, "payload/notes.txt"))):
            with self.subTest(stage, live=True):
                self._restore_media(saved)
                rep = self._run_with(stage, act)
                now = _tree(self.dest_dir)
                self.assertEqual([k for k, v in now.items() if v == data], [f"failed/bk-b/{'payload/notes.txt' if act not in (_plant, _plant_and_stop) else stray}"])
                self.assertEqual({k: v for k, v in now.items() if not k.startswith("failed/")}, good)
                self.assertEqual((rep.state, rep.error_code, rep.recovery_required), ("failed", "INTERRUPTED" if act is _plant_and_stop else "L1_STRAY_PAYLOAD_FILES", False))
                self.assertTrue([n for n in rep.notices if n.startswith("payload_kept")])
                self.assertEqual(self._overview()["failed_with_payload"], ["bk-b"])
                self.assertTrue(self._verify().ok)
                self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")
                self.assertEqual((self.dest_dir / [k for k, v in now.items() if v == data][0]).read_bytes(), data)

        # After a restart the manifest is all there is to go by. What it does not cover, or a manifest that proves nothing, stops everything.
        def _refused(label: str) -> None:
            before = _tree(self.dest_dir, folders=True)
            for attempt in (lambda: backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root),
                            lambda: (_ for _ in ()).throw(backup.BackupFailure(self._run_backup(backup_id="bk-c").error_code, ""))):
                with self.assertRaises(backup.BackupFailure) as cm:
                    attempt()
                self.assertEqual(cm.exception.code, "FOREIGN_WRITING_ENTRY", label)
            overview = self._overview()
            self.assertEqual((overview["writing"], overview["unknown_writing_entries"]), ([], 1), label)
            self.assertEqual(_tree(self.dest_dir, folders=True), before, label)

        self._restore_media(saved)
        self._cut_power("before_verify")
        run, orphan = self.dest_dir / "writing/bk-b", _tree(self.dest_dir)
        for label, change, mend in (
            ("unlisted file", lambda: _plant(run), lambda: (run / stray).unlink()),
            ("damaged manifest", lambda: _flip_single_byte(run / "manifest.json", 40), lambda: _flip_single_byte(run / "manifest.json", 40)),
            ("damaged checksum", lambda: _flip_single_byte(run / "manifest.sha256"), lambda: _flip_single_byte(run / "manifest.sha256")),
            ("lost manifest", (run / "manifest.json").unlink, lambda: (run / "manifest.json").write_bytes(orphan["writing/bk-b/manifest.json"])),       # not a partial write
        ):
            with self.subTest(label):
                self._restore_media(orphan)
                change()
                _refused(label)
                mend()
                self.assertEqual(backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root), ("bk-b",))
                self.assertFalse((self.dest_dir / "failed/bk-b/payload/db").exists())
                self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, good)
        # A cut between the manifest and its checksum is one of ours: the manifest is written whole or not at all.
        self._restore_media({k: v for k, v in orphan.items() if k != "writing/bk-b/manifest.sha256"})
        _flip_single_byte(self.dest_dir / "verified/bk-a/payload/db/snapshot.pgdump")
        self.assertEqual(backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root), ("bk-b",))
        self.assertEqual({k.partition("bk-b/")[2]: v for k, v in _tree(self.dest_dir).items() if k.startswith("failed/bk-b/payload/")}, payload)

        # An interrupted publication: recovery refuses both ways and touches nothing.
        self._restore_media(saved)
        self._cut_power("after_promote_move", _plant)
        self._assert_refused_untouched("unlisted file in a published run")
        (self.dest_dir / "verified/bk-b" / stray).unlink()
        self.assertEqual(self._recover("rollback")["active_backup_id"], "bk-a")

    def test_a_lost_manifest_does_not_make_a_run_disposable(self) -> None:
        pair = ("manifest.json", "manifest.sha256")
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved = _tree(self.dest_dir)
        payload = self._in_run("verified/bk-a")
        self.assertGreater(sum(map(len, payload.values())), 2000)

        def _lose(run: Path) -> None:
            for name in pair:
                (run / name).rename(self.root / name)

        def _put_back(run: Path) -> None:
            for name in pair:
                shutil.copyfile(self.root / name, run / name)

        for media in ({}, saved):
            head = "bk-a" if media else None
            for live in (True, False):
                with self.subTest(head=head, live=live):
                    self._restore_media(media)
                    if live:
                        rep = self._run_with("before_verify", _lose)
                        self.assertEqual((rep.state, rep.error_code, rep.recovery_required), ("failed", "MANIFEST_MISSING", False))
                    else:
                        self._cut_power("before_verify")
                        _lose(self.dest_dir / "writing/bk-b")
                        self.assertEqual((self._overview()["writing"], self._reconcile(), self._reconcile()), (["bk-b"], ("bk-b",), ()))
                    # Every byte is still there, set aside, and nobody calls it a backup.
                    self.assertEqual(self._in_run("failed/bk-b"), payload)
                    filed = json.loads((self.dest_dir / "failed/bk-b/failure_report.json").read_text("utf-8"))
                    self.assertTrue([n for n in filed["notices"] if n.startswith("payload_kept")])
                    self.assertEqual((filed["state"], filed["known_good_backup_id"]), ("failed", head))
                    overview = self._overview()
                    self.assertEqual((overview["verified"], overview["writing"], overview["failed_with_payload"]), ([head] if head else [], [], ["bk-b"]))
                    self.assertEqual((self._verify().ok, self._verify("bk-b").error_code), (bool(head), "INVALID_BACKUP_STATE"))
                    self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, dict(sorted(media.items())))
                    # It is in nobody's way, and with its manifest back it proves to be whole.
                    self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")
                    self.assertEqual(self._in_run("failed/bk-b"), payload)
                    _put_back(self.dest_dir / "failed/bk-b")
                    with backup._Media(self.dest_dir.resolve()) as held:
                        self.assertTrue(backup._verify_backup_dir(held, "failed/bk-b", contract=self.contract_035, states=("failed",)).ok)

        # Control: the same cut with its manifest. Only then can the payload be proven, and it goes if the head is whole.
        for media in ({}, saved):
            with self.subTest("manifest there", head=bool(media)):
                self._restore_media(media)
                self._cut_power("before_verify")
                self.assertEqual((self._reconcile(), self._in_run("failed/bk-b")), (("bk-b",), {} if media else payload))

        # An interrupted publication without its manifest: recovery refuses both ways, until it is back.
        self._restore_media(saved)
        self._cut_power("after_promote_move")
        _lose(self.dest_dir / "verified/bk-b")
        self._assert_refused_untouched("no manifest in a published run")
        _put_back(self.dest_dir / "verified/bk-b")
        self.assertEqual(self._recover("rollback")["active_backup_id"], "bk-a")

    def test_unknown_bytes_survive_whatever_they_are_called(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved, data = _tree(self.dest_dir), b"SOMEBODY ELSE'S BYTES"
        good = {k: v for k, v in saved.items() if not k.startswith("failed/")}
        dump, blob = backup.DB_RELPATH, self._files_by_kind("bk-a")["blob"]

        def _put(name: str):
            def _act(run: Path) -> None:
                (run / name).parent.mkdir(parents=True, exist_ok=True)
                (run / name).write_bytes(data)
            return _act

        def _assert_kept(name: str) -> None:
            now = _tree(self.dest_dir)
            self.assertEqual({k: v for k, v in now.items() if v == data}, {f"failed/bk-b/{name}": data})
            self.assertEqual({k: v for k, v in now.items() if not k.startswith("failed/")}, good)
            self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-a"))

        # After a restart, in a run without a manifest: beside our files or in place of one, in our form or not.
        for stage in ("write_blobs", "write_manifest"):
            for name in ("payload/blobs/ab/cd/abcd" + "0" * 60, "payload/db/.part-0123456789abcdef", "payload/notes.txt", dump):
                with self.subTest(stage, name=name):
                    self._restore_media(saved)
                    self._cut_power(stage, _put(name))
                    before = self._in_run("writing/bk-b")
                    self.assertEqual((self._overview()["writing"], self._reconcile()), (["bk-b"], ("bk-b",)))
                    self.assertEqual(self._in_run("failed/bk-b"), before)
                    _assert_kept(name)
        # The next backup does the same by itself, goes ahead, and says what is left.
        self._restore_media(saved)
        self._cut_power("write_blobs", _put("payload/notes.txt"))
        rep = self._run_backup(backup_id="bk-c")
        self.assertEqual((rep.state, rep.reconciled_interrupted), ("verified", ("bk-b",)))
        self.assertTrue([n for n in rep.notices if n.startswith("interrupted_payloads_kept=1")])
        self.assertEqual((self.dest_dir / "failed/bk-b/payload/notes.txt").read_bytes(), data)

        # In place of a file that the manifest lists: the name fits, the content does not.
        for name in (dump, blob):
            with self.subTest("listed", name=name):
                self._restore_media(saved)
                self._cut_power("before_verify", _put(name))
                self.assertEqual(self._reconcile(), ("bk-b",))
                _assert_kept(name)
                self._restore_media(saved)
                self._cut_power("after_promote_move", _put(name))
                self.assertTrue(self._recover("rollback")["payload_kept"])
                _assert_kept(name)

        # While the run is being written, also where one of its own files is about to go.
        def _put_and_stop(run: Path) -> None:
            _put(dump)(run)
            raise KeyboardInterrupt

        for stage, act, name, code in (
            ("write_batches", _put_and_stop, dump, "INTERRUPTED"), ("before_verify", _put(blob), blob, "ARTIFACT_SIZE_MISMATCH"),
            ("write_blobs", _put(blob), blob, "UNSAFE_DESTINATION_ENTRY"), ("write_manifest", _put("manifest.json"), "manifest.json", "UNSAFE_DESTINATION_ENTRY"),
        ):
            with self.subTest(stage, live=True, name=name):
                self._restore_media(saved)
                rep = self._run_with(stage, act)
                self.assertEqual((rep.state, rep.error_code, rep.recovery_required), ("failed", code, False))
                _assert_kept(name)

    def test_a_cleanup_that_was_cut_short_is_finished_the_next_time(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        good, real = _tree(self.dest_dir), backup._Media.unlink
        self._cut_power("before_verify")
        gone: list[str] = []

        def _unlink(media, rel: str) -> None:
            if len(gone) == 3:
                raise OSError(errno.EIO, "synthetic")
            gone.append(rel)
            real(media, rel)

        with mock.patch.object(backup._Media, "unlink", _unlink), self.assertRaises(backup.BackupFailure):
            self._reconcile()
        self.assertEqual(len(self._in_run("writing/bk-b")), 8)
        self.assertEqual((self._reconcile(), self._reconcile()), (("bk-b",), ()))       # what is left still is what the manifest lists
        self.assertEqual((self._overview()["failed"], self._overview()["failed_with_payload"]), (["bk-b"], []))
        self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, good)

    # ───────────── Whose a report is ─────────────

    def _assert_reported(self, bucket: str, previous: str | None, error_code: str = "INTERRUPTED_PUBLICATION") -> bytes:
        """The publication of bk-b is over: its report says how it ended, state.json records exactly that report, and asking again changes nothing."""
        kind, now = {"verified": "verify_report", "failed": "failure_report"}[bucket], _tree(self.dest_dir)
        raw, state = now[f"{bucket}/bk-b/{kind}.json"], json.loads(now[f"{bucket}/bk-b/state.json"])
        self.assertEqual((state["state"], state[f"{kind}_sha256"]), (bucket, _sha256_bytes(raw)))
        report = json.loads(raw)
        self.assertEqual((report["backup_id"], report["state"]), ("bk-b", bucket))
        if bucket == "verified":
            self.assertEqual((report["ok"], report["verified_at_utc"], report["files_checked"]), (True, state["verified_at_utc"], 11))
        else:
            self.assertEqual((report["error_code"], report["finished_at_utc"]), (state["error_code"], state["failed_at_utc"]))
            self.assertEqual((report["error_code"], report["known_good_backup_id"], report["known_good_preserved"]), (error_code, previous, True))
            self.assertEqual(any(n.startswith("payload_kept") for n in report["notices"]), previous is None)
        self.assertNotIn("publish.json", now)
        for action in ("rollback", "complete"):
            self.assertEqual(self._recover(action)["status"], "no_pending_publication")
        self.assertEqual(_tree(self.dest_dir), now)
        return raw

    def _cut_after(self, method: str, rel: str, run) -> None:
        """run() stops dead right after the media's method has done its work on rel."""
        with self.assertRaises(_PowerCut), self._right_after(method, rel, mock.Mock(side_effect=_PowerCut)):
            run()

    def test_a_report_is_replaced_or_trusted_only_as_state_json_records_it(self) -> None:
        def _publish() -> None:
            self._run_backup(backup_id="bk-b")

        def _complete() -> None:
            self._recover("complete")

        def _roll_back() -> None:
            self._recover("rollback")

        journaled, promoted = ("write_json", "publish.json", _publish), ("replace", "writing/bk-b", _publish)
        verify_report, failure_report = "writing/bk-b/verify_report.json", "failed/bk-b/failure_report.json"
        cuts = {      # each write of a publication and of its way back that stands next to a report, and the report in question
            "the journal": ([journaled], verify_report),
            "state.json says verified": ([journaled, ("write_json", "writing/bk-b/state.json", _complete)], verify_report),
            "the verify report": ([("write", verify_report, _publish)], verify_report),
            "the promotion": ([promoted], "verified/bk-b/verify_report.json"),
            "the move to failed/": ([promoted, ("replace", "verified/bk-b", _roll_back)], failure_report),
            "the move to failed/ from writing/": ([journaled, ("replace", "writing/bk-b", _roll_back)], failure_report),
            "state.json says failed": ([promoted, ("write_json", "failed/bk-b/state.json", _roll_back)], failure_report),
            "the failure report": ([promoted, ("write", failure_report, _roll_back)], failure_report),
        }
        for previous in ("bk-a", None):
            self._restore_media({})
            if previous:
                self.assertEqual(self._run_backup(backup_id=previous).state, "verified")
            start = _tree(self.dest_dir)
            payload = None
            for label, (steps, rel) in cuts.items():
                self._restore_media(start)
                for step in steps:
                    self._cut_after(*step)
                left = _tree(self.dest_dir)
                own, path = left.get(rel), self.dest_dir / rel
                payload = payload or self._in_run("writing/bk-b")
                self.assertEqual(own is not None, label in ("the verify report", "the promotion", "the failure report"))

                foreign = {"unrelated": json.dumps({"unrelated": CANARY_TEXT}).encode(), "empty": b""}
                if own:
                    foreign["one byte changed"] = own.replace(b"T10:", b"T11:", 1)
                if rel == failure_report:       # recorded in state.json until the run has failed, but not as this report
                    foreign["the run's verify report"] = left.get("failed/bk-b/verify_report.json", b"{}")
                elif previous:
                    foreign["another run's report"] = start["verified/bk-a/verify_report.json"]
                for what, data in foreign.items():
                    self.assertNotEqual(data, own)
                    path.write_bytes(data)
                    before = _tree(self.dest_dir)
                    for action in ("rollback", "complete"):
                        with self.subTest(after=label, previous=previous, found=what, action=action):
                            with self.assertRaises(backup.BackupFailure) as cm:
                                self._recover(action)
                            self.assertEqual(_tree(self.dest_dir), before, "nothing is overwritten, and the journal stays")
                            for text in (str(cm.exception) + json.dumps(cm.exception.details), json.dumps(self._overview())):
                                self.assertNotIn(CANARY_TEXT, text)
                            self.assertEqual(self._run_backup(backup_id="bk-c").error_code, "PUBLICATION_AMBIGUOUS")
                with self.subTest(after=label, previous=previous, found="a link"):
                    self._restore_media({k: v for k, v in left.items() if k != rel})
                    path.symlink_to(self.docs_dir / "检查清单.md")
                    for action in ("rollback", "complete"):
                        with self.assertRaises(backup.BackupFailure):
                            self._recover(action)
                    self.assertTrue(path.is_symlink() and (self.dest_dir / "publish.json").exists())

                # Without it, or with the report that this very publication wrote, both ways are open as far as the run got.
                for action, bucket in (("rollback", "failed"), ("complete", "verified")):
                    if action == "complete" and rel == failure_report:
                        continue
                    with self.subTest(after=label, previous=previous, action=action):
                        self._restore_media(left)
                        self.assertEqual(self._recover(action)["active_backup_id"], previous if action == "rollback" else "bk-b")
                        raw = self._assert_reported(bucket, previous)
                        if own and (rel == failure_report or action == "complete"):
                            self.assertEqual(raw, own)       # written once, and kept
                        now = _tree(self.dest_dir)
                        self.assertEqual({k: v for k, v in now.items() if k.startswith("verified/bk-a/")}, {k: v for k, v in start.items() if k.startswith("verified/")})
                        self.assertEqual(self._in_run(f"{bucket}/bk-b"), {} if action == "rollback" and previous else payload)
                        self.assertEqual(self._verify().backup_id, previous if action == "rollback" else "bk-b")
                        self.assertEqual(self._verify().ok, action == "complete" or previous is not None)
                        self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

    def test_the_process_that_publishes_treats_reports_the_same_way(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved, data = _tree(self.dest_dir), b'{"unrelated":"synthetic"}'

        def _eio(_: Path) -> None:
            raise OSError(errno.EIO, "synthetic")

        # Its own way back is cut short: a report that was filed keeps the cause, and one that was not is filed by the retry.
        for method, name, code in (("write", "failure_report.json", "DESTINATION_UNAVAILABLE"), ("write_json", "state.json", "INTERRUPTED_PUBLICATION")):
            with self.subTest(cut_after=name):
                self._restore_media(saved)
                self._cut_after(method, f"failed/bk-b/{name}", lambda: self._run_with("after_current_replace", _eio))
                filed = _tree(self.dest_dir).get("failed/bk-b/failure_report.json")
                done: list[str] = []
                real_sync, real_unlink = backup.sync, os.unlink
                with mock.patch.object(backup, "sync", lambda path: (real_sync(path), done.append(Path(path).name))), \
                        mock.patch.object(os, "unlink", lambda path, **kwargs: (done.append(path), real_unlink(path, **kwargs))):
                    self.assertEqual(self._recover("rollback")["active_backup_id"], "bk-a")
                self.assertIn("bk-b", done[:done.index("publish.json")])       # also a report that was there already is flushed before the journal goes
                self.assertIn(filed, (None, self._assert_reported("failed", "bk-a", code)))

        # A report that turns up while the run is still its own to publish stays, and the previous backup stays the head.
        self._restore_media(saved)
        found = self.dest_dir / "writing/bk-b/verify_report.json"
        rep = self._run_with("before_promote", lambda _: found.write_bytes(data))
        self.assertEqual((rep.state, rep.error_code, rep.recovery_required, rep.known_good_backup_id), ("failed", "PUBLICATION_AMBIGUOUS", True, "bk-a"))
        self.assertEqual((found.read_bytes(), (self.dest_dir / "current.json").read_bytes()), (data, saved["current.json"]))
        self._assert_refused_untouched("a report found while publishing")
        found.unlink()
        self.assertEqual(self._recover("complete")["active_backup_id"], "bk-b")
        self._assert_reported("verified", "bk-a")

        # A run that was never published has no verify report, so one that lies there is as foreign as any other file.
        self._restore_media(saved)
        self._cut_power("before_verify", lambda run: (run / "verify_report.json").write_bytes(data))
        before = _tree(self.dest_dir)
        with self.assertRaises(backup.BackupFailure) as cm:
            self._reconcile()
        self.assertEqual((cm.exception.code, self._overview()["unknown_writing_entries"]), ("FOREIGN_WRITING_ENTRY", 1))
        self.assertEqual((self._run_backup(backup_id="bk-c").error_code, _tree(self.dest_dir)), ("FOREIGN_WRITING_ENTRY", before))
        found.unlink()
        self.assertEqual((self._reconcile(), self._reconcile()), (("bk-b",), ()))
        self._assert_reported("failed", "bk-a", "INTERRUPTED")

    def _miscount(self, run: Path) -> None:
        raw = (run / "verify_report.json").read_bytes()
        self.assertEqual(raw.count(b'"files_checked": 11'), 1)
        (run / "verify_report.json").write_bytes(raw.replace(b'"files_checked": 11', b'"files_checked": 10'))

    def _reports_gone_wrong(self) -> dict:
        """What can happen to a verify report. By what: how, and whether something is left that nobody may touch."""
        def _link(run: Path) -> None:
            (run / "verify_report.json").rename(self.root / "aside.json")
            (run / "verify_report.json").symlink_to(self.root / "aside.json")

        return {"tampered": (self._miscount, True), "a link": (_link, True), "set aside": (lambda run: (run / "verify_report.json").rename(self.root / "aside.json"), False)}

    def _set_aside(self) -> None:
        """What whoever looks at a report in the way does with it: here it is only moved."""
        self._run_b("verify_report.json").rename(self.root / "looked at.json")

    def _run_b(self, rel: str = "") -> Path:
        return self.dest_dir / "verified/bk-b" / rel

    def test_a_backup_is_published_only_with_the_report_of_its_verification(self) -> None:
        for previous in ("bk-a", None):
            self._restore_media({})
            if previous:
                self.assertEqual(self._run_backup(backup_id=previous).state, "verified")
            start = _tree(self.dest_dir)
            payload: dict[str, bytes] = {}

            def _nothing_lost(kept: bool) -> None:
                now = _tree(self.dest_dir)
                self.assertEqual({k: v for k, v in now.items() if k.startswith("verified/bk-a/")}, {k: v for k, v in start.items() if k.startswith("verified/")})
                self.assertEqual({k.partition("bk-b/")[2]: v for k, v in now.items() if "bk-b/payload/" in k}, payload if kept else {})

            for stage in ("after_promote_move", "after_current_replace"):
                # Control: nothing happens to it, live or after a restart, and the report that was filed first is the one that stays.
                self._restore_media(start)
                self._cut_power(stage)
                payload = payload or self._in_run("verified/bk-b")
                left, own = _tree(self.dest_dir), self._run_b("verify_report.json").read_bytes()
                self.assertEqual((self._recover("complete")["status"], self._assert_reported("verified", previous)), ("completed", own))
                _nothing_lost(True)

                for what, (spoil, in_the_way) in self._reports_gone_wrong().items():
                    with self.subTest(what, stage=stage, previous=previous, live=True):
                        self._restore_media(start)
                        rep = self._run_with(stage, spoil)
                        self.assertEqual((rep.state, rep.verification, rep.known_good_backup_id, rep.recovery_required), ("failed", None, previous, in_the_way))
                        self.assertNotEqual((self._verify().ok, self._verify().backup_id), (True, "bk-b"))
                        self.assertEqual(_tree(self.dest_dir).get("current.json"), start.get("current.json"), "the previous head is back")
                        _nothing_lost(in_the_way or not previous)
                        if not in_the_way:       # nobody's bytes are at stake, so it goes back like any other failure
                            self.assertEqual((rep.error_code, rep.error_stage), ("VERIFY_REPORT_MISSING", "verify"))
                            self._assert_reported("failed", previous, "VERIFY_REPORT_MISSING")
                            self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

                    for live in (True, False):       # what recovery makes of it: after that failure, and after a power cut
                        with self.subTest(what, stage=stage, previous=previous, recovery_after="failure" if live else "power cut"):
                            if live and not in_the_way:
                                continue
                            for action, bucket in (("complete", "verified"), ("rollback", "failed")):
                                self._restore_media(start if live else left)
                                if live:
                                    self._run_with(stage, spoil)
                                else:
                                    spoil(self._run_b())
                                if in_the_way:
                                    report = self._run_b("verify_report.json")
                                    before = _tree(self.dest_dir), report.lstat()
                                    for refused in ("rollback", "complete"):
                                        with self.assertRaises(backup.BackupFailure):
                                            self._recover(refused)
                                    self.assertEqual((_tree(self.dest_dir), report.lstat()), before, "nothing is changed, and it stays where it is")
                                    _nothing_lost(True)
                                    self._set_aside()
                                self.assertEqual(self._recover(action)["active_backup_id"], "bk-b" if action == "complete" else previous)
                                self._assert_reported(bucket, previous)       # with a report again, of what recovery itself has just read
                                _nothing_lost(action == "complete" or not previous)
                                self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-b") if action == "complete" else (previous is not None, previous))

    def test_a_published_backup_without_its_report_is_not_called_verified(self) -> None:
        for backup_id in ("bk-a", "bk-b"):
            self.assertEqual(self._run_backup(backup_id=backup_id).state, "verified")
        saved = _tree(self.dest_dir)
        codes = {"tampered": "BACKUP_IDENTITY_MISMATCH", "a link": "BACKUP_IDENTITY_MISMATCH", "set aside": "VERIFY_REPORT_MISSING"}
        for what, (spoil, _) in self._reports_gone_wrong().items():
            with self.subTest(what):
                self._restore_media(saved)
                spoil(self._run_b())
                left = _tree(self.dest_dir)
                for by_name in (None, "bk-b"):
                    report = self._verify(by_name)       # which still says that the payload itself is whole
                    self.assertEqual((report.ok, [(i.code, i.artifact_id) for i in report.issues], report.files_checked), (False, [(codes[what], "verify_report.json")], 11))
                    self.assertNotIn(CANARY_PRIVATE_SEG, json.dumps(report.to_dict(), ensure_ascii=False))
                self.assertTrue(self._verify("bk-a").ok)

                # A failed publication neither goes back to it nor gives up the other copy because of it.
                rep = self._run_with("after_current_replace", lambda _: (_ for _ in ()).throw(OSError(errno.EIO, "synthetic")), "bk-c")
                self.assertEqual((rep.error_code, rep.error_details["not_undone_code"], rep.known_good_backup_id), ("PUBLICATION_AMBIGUOUS", "PREVIOUS_HEAD_UNVERIFIABLE", None))
                self.assertEqual(len(self._in_run("verified/bk-c")), 11)
                self.assertEqual(self._recover("complete")["active_backup_id"], "bk-c")
                # Nor does it stand in the way of the next backup, and it stays as it is.
                self.assertEqual((self._run_backup(backup_id="bk-d").state, self._verify().ok), ("verified", True))
                self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if k.startswith("verified/bk-b/")}, {k: v for k, v in left.items() if k.startswith("verified/bk-b/")})

        # A report that state.json knows nothing of is what earlier drafts of this format left. It is refused, not guessed at.
        self._restore_media(saved)
        state = json.loads(saved["verified/bk-b/state.json"])
        del state["verify_report_sha256"]
        self._run_b("state.json").write_text(json.dumps(state), encoding="utf-8")
        self.assertEqual(self._verify().error_code, "BACKUP_IDENTITY_MISMATCH")
        self._restore_media(saved)
        self.assertTrue(self._verify().ok and self._verify("bk-b").ok)

    def test_a_report_that_cannot_be_read_is_neither_trusted_nor_replaced(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        start, broken, real = _tree(self.dest_dir), [], backup._Media.open

        def _open(media, rel: str, *args) -> int:
            if broken and rel.endswith("bk-b/verify_report.json"):
                raise OSError(errno.EIO, "synthetic", str(self.dest_dir))
            return real(media, rel, *args)

        with mock.patch.object(backup._Media, "open", _open):
            for action, active in (("complete", "bk-b"), ("rollback", "bk-a")):
                with self.subTest(action):
                    broken.clear()
                    self._restore_media(start)
                    rep = self._run_with("after_current_replace", broken.append)
                    self.assertEqual((rep.error_code, rep.recovery_required, rep.known_good_backup_id), ("PUBLICATION_AMBIGUOUS", True, "bk-a"))
                    self._assert_refused_untouched("still unreadable")
                    own = self._run_b("verify_report.json").read_bytes()
                    broken.clear()
                    self.assertEqual(self._recover(action)["active_backup_id"], active)
                    raw = self._assert_reported("verified" if action == "complete" else "failed", "bk-a")
                    self.assertEqual((raw == own, self._verify().backup_id, self._verify().ok), (action == "complete", active, True))
            self._restore_media(start)
            self.assertEqual(self._run_backup(backup_id="bk-b").state, "verified")
            broken.append(True)
            for by_name in (None, "bk-b"):
                report = self._verify(by_name)
                self.assertEqual((report.ok, [(i.code, i.artifact_id) for i in report.issues], report.files_checked), (False, [("DESTINATION_UNAVAILABLE", "verify_report.json")], 11))
                self.assertNotIn(CANARY_PRIVATE_SEG, json.dumps(report.to_dict(), ensure_ascii=False))
            broken.clear()
            self.assertTrue(self._verify().ok)

    # ───────────── Whose a run is ─────────────

    def test_a_run_whose_state_is_not_ours_is_neither_overwritten_nor_certified(self) -> None:
        stages: list[str] = []
        self.assertEqual(self._run_backup(backup_id="bk-a", on_stage=lambda name, _: stages.append(name)).state, "verified")
        saved = _tree(self.dest_dir)
        changes = {      # one character each
            "owner": (b"local_helper.backup", b"local_helper.backuq"), "format": (b'"backup_format_version": 1', b'"backup_format_version": 2'),
            "id": (b'"backup_id": "bk-', b'"backup_id": "bj-'),
        }

        def _change(run: Path, old: bytes, new: bytes) -> bytes:
            raw = (run / "state.json").read_bytes()
            self.assertEqual(raw.count(old), 1)
            (run / "state.json").write_bytes(raw.replace(old, new))
            return raw.replace(old, new)

        # While the run is being written: from its first file to the moment before it becomes the head.
        for stage in stages[:stages.index("before_promote") + 1]:
            for label, (old, new) in changes.items() if stage in ("write_db", "before_promote") else [("owner", changes["owner"])]:
                with self.subTest(label, stage=stage):
                    self._restore_media(saved)
                    left: list[bytes] = []
                    rep = self._run_with(stage, lambda run: left.append(_change(run, old, new)))
                    self.assertEqual((rep.state, rep.recovery_required, rep.known_good_preserved), ("failed", False, True))
                    self.assertEqual(rep.error_code, "STATE_CORRUPTED" if stage == "before_verify" else "BACKUP_IDENTITY_MISMATCH")
                    self.assertTrue([n for n in rep.notices if n.startswith("run_left_in_writing")])
                    self.assertEqual((self.dest_dir / "writing/bk-b/state.json").read_bytes(), left[0])
                    self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("writing/")}, saved)
                    self.assertEqual((self._verify().ok, self._verify().backup_id), (True, "bk-a"))
                    self.assertEqual(self._run_backup(backup_id="bk-c").error_code, "FOREIGN_WRITING_ENTRY")

        # Afterwards: whichever way one asks, it is not a verified backup, until the character is put back.
        for label, (old, new) in changes.items():
            with self.subTest(label, published=True):
                self._restore_media(saved)
                run = self.dest_dir / "verified/bk-a"
                kept = (run / "state.json").read_bytes()
                changed = _change(run, old, new)
                self.assertEqual([(v.ok, v.error_code) for v in (self._verify(), self._verify("bk-a"))], [(False, "STATE_CORRUPTED")] * 2)
                overview = self._overview()
                self.assertEqual((overview["verified"], overview["unknown_verified_entries"]), ([], 1))
                rep = self._run_backup(backup_id="bk-b")
                self.assertEqual((rep.error_code, rep.known_good_preserved), ("BACKUP_IDENTITY_MISMATCH", False))
                self.assertEqual((run / "state.json").read_bytes(), changed)
                (run / "state.json").write_bytes(kept)
                self.assertTrue(self._verify().ok and self._verify("bk-a").ok)

        # A medium that is mounted at another path still verifies, but nothing on it is moved.
        elsewhere = self.root / "mounted elsewhere"
        shutil.copytree(self.dest_dir, elsewhere)
        for backup_id in (None, "bk-a"):
            self.assertTrue(backup.verify_backup(elsewhere, backup_id=backup_id, inventory_doc=self.doc_035, repo_root=self.repo_root).ok)
        self.assertEqual(backup.inspect_destination(elsewhere, repo_root=self.repo_root)["verified"], ["bk-a"])

    def test_a_listing_advertises_only_what_verification_would_look_at(self) -> None:
        for backup_id in ("bk-a", "bk-b"):
            self.assertEqual(self._run_backup(backup_id=backup_id).state, "verified")
        self.assertEqual(self._run_with("write_blobs", lambda _: (_ for _ in ()).throw(KeyboardInterrupt()), "bk-f").state, "failed")
        verified, failed = self.dest_dir / "verified", self.dest_dir / "failed"
        whole = _tree(self.dest_dir)
        for bucket in (verified, failed):
            (bucket / "empty").mkdir()
            (bucket / "foreign").mkdir()
            (bucket / "foreign/state.json").write_bytes(b'{"state":"verified","backup_id":"foreign"}')
            (bucket / "notes.txt").write_bytes(b"KEEP")
        shutil.copytree(verified / "bk-a", verified / "renamed")
        (verified / "hollow").mkdir()
        (verified / "hollow/state.json").write_bytes(whole["verified/bk-a/state.json"].replace(b'"bk-a"', b'"hollow"'))
        before, read, real = _tree(self.dest_dir, folders=True), [], backup._Media.read

        def _read(media, rel: str) -> bytes:
            read.append(rel)
            return real(media, rel)

        with mock.patch.object(backup._Media, "read", _read), mock.patch.object(backup._Media, "hash", side_effect=AssertionError("a listing reads no payload")):
            overview = self._overview()
        self.assertEqual((overview["verified"], overview["unknown_verified_entries"]), (["bk-a", "bk-b"], 5))
        self.assertEqual((overview["failed"], overview["unknown_failed_entries"], overview["failed_with_payload"]), (["bk-f"], 3, []))
        self.assertFalse([rel for rel in read if "payload" in rel or rel.endswith("manifest.json")], "only the small records of each run are read")
        self.assertEqual(_tree(self.dest_dir, folders=True), before)
        self.assertEqual({name: self._verify(name).error_code for name in ("empty", "foreign", "renamed", "hollow", *overview["verified"])},
                         {"empty": "STATE_MISSING", "foreign": "STATE_CORRUPTED", "renamed": "STATE_CORRUPTED", "hollow": "MANIFEST_MISSING", "bk-a": None, "bk-b": None})
        for lost in ("state.json", "manifest.json", "manifest.sha256"):
            (verified / "bk-a" / lost).unlink()
            self.assertEqual((self._overview()["verified"], self._verify("bk-a").ok), (["bk-b"], False), lost)
            (verified / "bk-a" / lost).write_bytes(whole[f"verified/bk-a/{lost}"])

    # ───────────── Every surviving version has its own line ─────────────

    def test_a_rewritten_batch_is_matched_version_by_version(self) -> None:
        foo, f_o, bar = (_record_line("x", body, t_captured_ms=ms) for body, ms in (("foo", 1), ("fOo", 2), ("bar", 3)))
        again = _record_line("x", "foo", t_captured_ms=4)
        y, y_other, y_bar = _record_line("y", "fOo"), _record_line("y", "foO"), _record_line("y", "bar", t_captured_ms=2)
        z, w = _record_line("z"), _record_line("w")
        # Videos of one moment. The capture time is the same too, except where one is given.
        clip, clip_1, clip_2 = (_video_line({"light": n}) for n in range(3))
        film, film_1, film_2 = (_video_line({"dark": 0, "light": n}) for n in (1, 2, 3))
        film_later, film_short = _video_line({"dark": 0, "light": 1}, t_captured_ms=2), _video_line({"light": 1}, t_captured_ms=2)
        film_file, film_note = _video_line({"dark": 0, "light": 1}, "2"), _video_line({"dark": 0, "light": 1}, tz_offset_min=60)
        film_name = _video_line({"dark": 0, "light": 1}, name="other.mp4")
        hidden, hidden_1 = (_video_line({"light": n}, "d") for n in (1, 2))      # its file has an erased frame that it does not list
        named, dark = lambda *ids: lambda r: r["ext_id"] in ids, ("dark", "d" * 64)      # noqa: E731
        # label, batches before it, its lines, what is erased, other lawful remains, remains that are not
        cases = [
            ("two versions of one moment, both required", [], [foo, f_o, z], named("z"), [[f_o, foo]], [[foo, foo], [f_o, f_o], [foo], [foo, bar], [foo, y]]),
            # The ledger does not say which line had no row, so its absence, or a live version in its place, is only counted in a notice.
            ("an exact repeat without a row", [[y]], [foo, y, z], named("z"), [[foo], [foo, foo]], [[foo, y_other], [y], [y, y], [foo, z]]),
            ("a repeat of what another batch replaced", [[y], [y_bar]], [foo, y, z], named("z"), [[foo]], [[foo, y_other], [y, y_bar]]),
            ("said again later", [], [foo, again, z], named("z"), [], [[foo], [again], [foo, f_o]]),
            ("back to what it was", [], [foo, f_o, again, z], named("z"), [], [[foo, f_o], [foo, f_o, f_o], [foo, foo, again]]),
            ("an extra line that never arrived", [], [foo, y, z, w], named("z", "w"), [], [[foo, foo, y], [foo, y, y]]),
            ("every other line erased", [], [foo, z, w], named("z", "w"), [], [[z], [f_o], []]),
            ("the same moment partly erased", [], [foo, f_o, y, z], lambda r: r["ext_id"] == "z" or r["t_captured"] == backup._EPOCH + timedelta(milliseconds=2), [[foo, y]], [[f_o, y], [foo]]),
            ("a note", [], [y, z], named("z"), [], [[y_other], []]),
            ("a video", [], [clip, z], named("z"), [], [[clip_1], [film], []]),
            ("two videos", [], [clip, clip_1, z], named("z"), [[clip_1, clip]], [[clip, clip], [clip_1, clip_1], [clip], [clip, clip_2], [clip_2, clip_1]]),
            ("a blackened video", [], [film, z], named("z"), [], [[film_1], [film_file], [film_name], [film_note], [_video_line({"light": 1})], [_video_line({"dark": 0})], []]),
            ("two blackened videos", [], [film, film_1, z], named("z"), [[film_1, film]], [[film, film], [film_1, film_1], [film], [film, film_2]]),
            ("a blackened video beside a whole one", [], [film, clip_1, z], named("z"), [], [[film, film], [clip_1, clip_1], [film, clip_2], [film_1, clip_1]]),
            ("a blackened video that was sent twice", [[film]], [film_later, y, z], named("z"), [], [[y], [film_later], [film_later, y_other], [film_1, y]]),
            ("a blackened video that no longer lists the frame", [[film]], [film_short, z], named("z"), [], [[film], [_video_line({"light": 2}, t_captured_ms=2)]]),
            ("a video with an unlisted black frame", [], [hidden, z], named("z"), [], [[hidden_1], []]),
        ]
        for suffix in (".jsonl", ".jsonl.zst", ".jsonl.gz"):
            pack = lambda keep: ingest._compress(BATCH_HEADER + b"".join(keep), suffix)      # noqa: E731
            for label, before, lines, gone, lawful, unlawful in cases:
                for tombstone in (False, True) if "partly" not in label else (False,):
                    with self.subTest(label, suffix=suffix, tombstone=tombstone):
                        ledger = _Ledger()
                        for earlier in before:
                            ledger.receive(BATCH_HEADER + b"".join(earlier), dark)
                        sha = ledger.receive(pack(lines), dark)
                        untouched = [ledger.receive(BATCH_HEADER + _record_line("other"))]
                        ledger.erase(gone, tombstone=tombstone)
                        record = ledger.record(sha)

                        def _judge(raw: bytes) -> str | None:
                            read = {**ledger.files, sha: raw}
                            judged = {b.batch_sha256: problem for b, _, problem, _ in backup.check_batches(ledger, [record, *map(ledger.record, untouched)], lambda b: read[b.batch_sha256])}
                            self.assertEqual({judged.pop(other) for other in untouched}, {None})       # its neighbours are judged by their own rows
                            return judged[sha]

                        self.assertIsNone(_judge(ledger.files[sha]))
                        for keep in lawful:
                            self.assertIsNone(_judge(pack(keep)), keep)
                        for keep in unlawful:
                            self.assertIsNotNone(_judge(pack(keep)), keep)

        # A video that was erased and then sent again is no proof for the line that was erased.
        for name, again in (("sent again", film), ("sent again later", film_later)):
            with self.subTest(name):
                ledger = _Ledger()
                sha = ledger.receive(BATCH_HEADER + film + y)
                ledger.erase(named("f"))
                later = ledger.receive(BATCH_HEADER + again + w, dark)
                for judged, raw, sound in ((sha, ledger.files[sha], True), (sha, BATCH_HEADER + film + y, False), (later, ledger.files[later], True)):
                    (_, _, problem, _), = backup.check_batches(ledger, [ledger.record(judged)], lambda _, raw=raw: raw)
                    self.assertIs(problem is None, sound, problem)

        # The same through a whole backup, which keeps the good one.
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        ledger = self.ledger
        shas = [ledger.receive(BATCH_HEADER + y), ledger.receive(BATCH_HEADER + foo + f_o + z), ledger.receive(ingest._compress(BATCH_HEADER + bar + y + w, ".jsonl.gz"))]
        ledger.erase(named("z", "w"))
        records = self._seal(*shas)
        snap = replace(self.snapshot, batches=tuple(sorted((*self.snapshot.batches, *records), key=lambda b: b.batch_sha256)))
        provider = _SyntheticSnapshotProvider(snap, self.dump_bytes)
        for n, (record, old, new) in enumerate(((records[1], b"fOo", b"foo"), (records[2], b"fOo", b"foO"))):
            source = self.archive_dir / record.object_key
            lawful = source.read_bytes()
            body, suffix = ingest._decompress(lawful, None)
            self.assertEqual(body.count(old), 1)
            self._write_stable_file(source, ingest._compress(body.replace(old, new), suffix))
            rep = self._run_backup(backup_id=f"bk-bad-{n}", snapshot_provider=provider)
            self.assertEqual((rep.error_code, rep.known_good_backup_id), ("SOURCE_BATCH_DAMAGED", "bk-a"))
            for private in ("foo", "fOo", "foO", record.batch_sha256):
                self.assertNotIn(private, json.dumps(rep.to_dict(), ensure_ascii=False))
            self._write_stable_file(source, lawful)
        self.assertEqual(self._run_backup(backup_id="bk-b", snapshot_provider=provider).state, "verified")

    # ───────────── Known sync roots, and what only the operator can ensure ─────────────

    def test_the_macos_cloud_storage_root_is_refused_under_any_provider_name(self) -> None:
        plain = self.root / "plain"
        plain.mkdir()
        for n, inside in enumerate(("Library/CloudStorage/OneDrive-Personal/backup", "Library/CloudStorage/SyntheticDrive-x", "library/cloudstorage", "Library/CloudStorage/OneDrive-Personal")):
            real, link = self.root / f"home{n}" / inside, plain / f"link{n}"
            real.mkdir(parents=True)
            link.symlink_to(real)
            for dest in (real, link):
                with self.subTest(inside, by="link" if dest == link else "path"):
                    self.assertEqual(self._run_backup(destination=dest).error_code, "CLOUD_SYNC_DESTINATION_FORBIDDEN")
                    self.assertEqual(backup.verify_backup(dest, repo_root=self.repo_root).error_code, "CLOUD_SYNC_DESTINATION_FORBIDDEN")
                    self.assertEqual(list(real.iterdir()), [])
        # Given through a sync root that leads out of it again: what was typed counts too.
        way_out = self.root / "home0/Library/CloudStorage/out"
        way_out.symlink_to(plain)
        self.assertEqual(self._run_backup(destination=way_out).error_code, "CLOUD_SYNC_DESTINATION_FORBIDDEN")
        # Controls: neither word alone says that a folder is synced.
        for inside in ("Library/Backups", "CloudStorage/backup", "Library/other/CloudStorage"):
            dest = self.root / "ordinary" / inside
            dest.mkdir(parents=True)
            self.assertEqual(self._run_backup(destination=dest).state, "verified", inside)
        shown = io.StringIO()
        with redirect_stdout(shown), self.assertRaises(SystemExit):
            backup.cli_main(["create", "-h"])
        for word in ("sync", "writer", "deletion worker"):
            self.assertIn(word, " ".join(shown.getvalue().split()))

    # ───────────── Not readable is not the same as not there ─────────────

    def test_a_source_that_cannot_be_listed_or_looked_up_is_no_absence(self) -> None:
        tmp, real_listdir, real_lstat = self.archive_dir / "tmp", os.listdir, os.lstat
        mark = tmp / f"batch-2026-12-{'a' * 64}.jsonl"
        mark.write_bytes(b"")

        def _listdir(path="."):
            if str(path) == str(tmp):
                raise OSError(errno.EIO, "synthetic", str(path))
            return real_listdir(path)

        for mode, freeze in (("quiet", None), ("online", _StrictFreezeGuard())):
            with self.subTest(mode), mock.patch.object(os, "listdir", _listdir):
                rep = self._run_backup(mode=mode, deletion_freeze=freeze)
                self.assertEqual((rep.error_code, rep.error_stage, rep.retryable), ("SOURCE_ARCHIVE_UNAVAILABLE", "consistent_point", True))
        if os.geteuid():       # root may list anything
            tmp.chmod(0o300)
            try:
                self.assertEqual(self._run_backup().error_code, "SOURCE_ARCHIVE_UNAVAILABLE")
            finally:
                tmp.chmod(0o700)
        self.assertEqual(self._run_backup().error_code, "PENDING_QUEUE_NOT_CLEAN")
        mark.unlink()
        (tmp / "unrelated-upload").write_bytes(b"")
        self.assertEqual(self._run_backup().state, "verified")

        # An optional file: missing is fine, unknown is not.
        locked = self.root / "locked"
        self._write_stable_file(locked / "checklist.md", b"# synthetic\n")
        for error in (errno.EACCES, errno.EIO, errno.ENOTDIR):
            def _lstat(path, **kwargs):
                if str(path) == str(locked / "checklist.md"):
                    raise OSError(error, "synthetic", str(path))
                return real_lstat(path, **kwargs)

            sources = replace(self.sources, handfiles={**self.sources.handfiles, "checklist": locked / "checklist.md"})
            with self.subTest(errno.errorcode[error]), mock.patch.object(os, "lstat", _lstat):
                rep = self._run_backup(sources=sources)
                self.assertEqual((rep.error_code, rep.error_details["slot"], rep.known_good_preserved), ("HANDFILE_UNREADABLE", "checklist", True))
                self.assertNotIn(CANARY_PRIVATE_SEG, json.dumps(rep.to_dict()))
        self.assertEqual(self._run_backup(sources=sources).state, "verified")

    def test_a_source_that_cannot_be_read_is_not_reported_as_the_destination(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        head, real_open = _tree(self.dest_dir), Path.open
        blob_rel, batch_rel = blob_key(self.snapshot.blobs[1].sha256), self.snapshot.batches[0].object_key
        blob, batch = self.archive_dir / blob_rel, self.archive_dir / batch_rel

        def _failing_on(call: int, method: str, exc: OSError, base: type):
            """A file of this kind whose nth read or write fails."""
            calls = iter(range(1, call + 1))

            def _call(fp, *args):
                if next(calls, None) == call:
                    raise exc
                return getattr(base, method)(fp, *args)

            return type("_Failing", (base,), {method: _call})

        def _source(path: Path, error: int, read: int = 0):
            """Opening this file fails, or its nth read."""
            exc = OSError(error, "synthetic", str(path))

            def _open(p: Path, *args, **kwargs):
                if p != path:
                    return real_open(p, *args, **kwargs)
                if not read:
                    raise exc
                return _failing_on(read, "read", exc, io.BufferedReader)(io.FileIO(p))

            return mock.patch.object(Path, "open", _open)

        def _error(error: int, when=lambda *args, **kwargs: True, real=None):
            """Fails in place of real for what `when` picks."""
            def _call(*args, **kwargs):
                if when(*args, **kwargs):
                    raise OSError(error, "synthetic", str(self.root))
                return real(*args, **kwargs)

            return _call

        def _is_copying(path: Path):
            """Whether it is this path, once the dump is there: only the copy still comes to it."""
            return lambda p, **kwargs: str(p) == str(path) and (self.dest_dir / "writing/bk-b" / backup.DB_RELPATH).exists()

        def _provider(stream=None, *, before=None, after=None):
            """A database whose dump, or which itself, fails."""
            def _capture(provider, prepare, consume_dump):
                before and before()
                prepare(provider.snapshot)
                consume_dump(stream() if stream else io.BytesIO(provider.dump_bytes))
                after and after()
                return provider.snapshot

            return mock.patch.object(_SyntheticSnapshotProvider, "capture", _capture)

        def _dump(read: int, error: int):
            return lambda: _failing_on(read, "read", OSError(error, "synthetic", str(self.root)), io.BytesIO)(self.dump_bytes)

        @contextmanager
        def _destination(folder: str, error: int, write: int):
            """The nth write of the first new file in this folder of the payload fails."""
            real_os_open, real_fdopen, new = os.open, os.fdopen, []

            def _open(path, flags, *args, **kwargs):
                fd = real_os_open(path, flags, *args, **kwargs)
                if flags & os.O_CREAT and str(path).startswith(f"writing/bk-b/payload/{folder}/"):
                    new.append(fd)
                return fd

            def _fdopen(fd: int, *args, **kwargs):
                if fd not in new:
                    return real_fdopen(fd, *args, **kwargs)
                new[:] = [-1]
                return _failing_on(write, "write", OSError(error, "synthetic", str(self.dest_dir)), io.BufferedWriter)(io.FileIO(fd, "wb"))

            with mock.patch.object(os, "open", _open), mock.patch.object(os, "fdopen", _fdopen):
                yield

        @contextmanager
        def _locked(path: Path):
            before = path.stat().st_mode
            path.chmod(0)
            try:
                yield
            finally:
                path.chmod(before)

        source, database, destination = "SOURCE_FILE_UNREADABLE", "DB_DUMP_FAILED", "DESTINATION_UNAVAILABLE"
        blob_folder, real_size, real_stat, real_lstat, real_state = blob_rel.rpartition("/")[0], BlobStore.size, Path.stat, os.lstat, backup._replace_state
        blob_id, batch_id = f"blob:{self.snapshot.blobs[1].sha256[:16]}", f"batch:{self.snapshot.batches[0].batch_sha256[:16]}"
        cases = [
            ("blob open", lambda: _source(blob, errno.EACCES), source, errno.EACCES, blob_id),
            ("blob gone", lambda: _source(blob, errno.ENOENT), source, errno.ENOENT, blob_id),
            ("blob first read", lambda: _source(blob, errno.EIO, 1), source, errno.EIO, blob_id),
            ("blob later read", lambda: _source(blob, errno.EIO, 3), source, errno.EIO, blob_id),
            ("source volume replaced", lambda: _source(blob, errno.ESTALE, 3), source, errno.ESTALE, blob_id),       # would be DESTINATION_REPLACED
            ("batch open", lambda: _source(batch, errno.EACCES), source, errno.EACCES, batch_id),
            ("batch later read", lambda: _source(batch, errno.EIO, 2), source, errno.EIO, batch_id),
            # Looked up, at the consistent point and again for the copy.
            ("blob size", lambda: mock.patch.object(BlobStore, "size", _error(errno.EACCES, lambda _, key: key == blob_rel, real_size)), source, errno.EACCES, blob_id),
            ("batch lookup", lambda: mock.patch.object(Path, "stat", _error(errno.EACCES, lambda p, **kwargs: p == batch, real_stat)), source, errno.EACCES, batch_id),
            ("archive offline", lambda: mock.patch.object(BlobStore, "size", side_effect=Offline("synthetic")), source, None, f"blob:{self.snapshot.blobs[0].sha256[:16]}"),
            ("blob lookup at the copy", lambda: mock.patch.object(os, "lstat", _error(errno.EACCES, _is_copying(blob), real_lstat)), source, errno.EACCES, blob_id),
            ("batch lookup at the copy", lambda: mock.patch.object(os, "lstat", _error(errno.EIO, _is_copying(batch), real_lstat)), source, errno.EIO, batch_id),
            ("migration scripts", lambda: mock.patch.object(backup, "_sql_dir_tables", _error(errno.EACCES)), "INVENTORY_CONTRACT_ERROR", errno.EACCES, None),
            # The database: its dump, which a write reads, and the provider itself.
            ("dump first read", lambda: _provider(_dump(1, errno.EACCES)), database, errno.EACCES, None),
            ("dump later read", lambda: _provider(_dump(3, errno.ESTALE)), database, errno.ESTALE, None),
            ("provider before the dump", lambda: _provider(before=_error(errno.EACCES)), database, errno.EACCES, None),
            ("provider after the dump", lambda: _provider(after=_error(errno.ENOSPC)), database, errno.ENOSPC, None),       # would be INSUFFICIENT_SPACE
            # Controls. The destination takes each chunk while the source is still open and being read, and all of the dump inside the provider's own call.
            ("destination first write", lambda: _destination(blob_folder, errno.EACCES, 1), destination, errno.EACCES, None),
            ("destination later write", lambda: _destination(blob_folder, errno.EIO, 3), destination, errno.EIO, None),
            ("destination full", lambda: _destination(blob_folder, errno.ENOSPC, 3), "INSUFFICIENT_SPACE", errno.ENOSPC, None),
            ("destination first write of the dump", lambda: _destination("db", errno.EACCES, 1), destination, errno.EACCES, None),
            ("destination full at the dump", lambda: _destination("db", errno.ENOSPC, 3), "INSUFFICIENT_SPACE", errno.ENOSPC, None),
            ("destination space", lambda: mock.patch.object(shutil, "disk_usage", _error(errno.EACCES)), destination, errno.EACCES, None),
            *((f"destination state at {stage}", lambda stage=stage: mock.patch.object(
                backup, "_replace_state", _error(errno.EACCES, lambda *_, **state: state.get("stage") == stage, real_state)), destination, errno.EACCES, None)
              for stage in ("consistent_point", "write_db")),
        ]
        if os.geteuid():       # root may open anything
            cases += [("blob really locked", lambda: _locked(blob), source, errno.EACCES, blob_id),
                      ("folder really locked", lambda: _locked(blob.parent), source, errno.EACCES, blob_id)]
        for label, broken, code, error, artifact_id in cases:
            with self.subTest(label):
                self._restore_media(head)
                with mock.patch.object(backup, "HASH_CHUNK_BYTES", 16), broken():
                    rep = self._run_backup(backup_id="bk-b")
                self.assertEqual((rep.state, rep.error_code, rep.retryable, rep.error_details["errno"], rep.error_details.get("artifact_id")), ("failed", code, True, error, artifact_id))
                self.assertEqual((rep.known_good_backup_id, rep.known_good_preserved, rep.recovery_required), ("bk-a", True, False))
                filed = self._filed("bk-b")
                self.assertEqual(filed, json.loads(json.dumps(rep.to_dict())))
                for private in (CANARY_PRIVATE_SEG, str(self.root), "synthetic"):
                    self.assertNotIn(private, json.dumps(filed, ensure_ascii=False) + backup.format_report(rep))
                self.assertEqual(self._in_run("failed/bk-b"), {})
                self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, head)
                self.assertTrue(self._verify("bk-a").ok)
                self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

        # Before there is a run: whether the destination overlaps a source is not known if the source cannot be looked up.
        self._restore_media(head)
        with mock.patch.object(Path, "stat", _error(errno.EACCES, lambda p, **kwargs: p == self.secretary_dir, real_stat)):
            rep = self._run_backup(backup_id="bk-b")
        self.assertEqual((rep.error_code, rep.error_stage, rep.retryable, rep.error_details["errno"]), (source, "preflight", True, errno.EACCES))
        self.assertNotIn(CANARY_PRIVATE_SEG, json.dumps(rep.to_dict(), ensure_ascii=False))
        self.assertEqual(_tree(self.dest_dir), head)
        self.assertEqual(self._run_backup(backup_id="bk-b").state, "verified")

    @contextmanager
    def _pipes_stay_closed(self):
        """Opening a pipe waits for a writer that never comes. In here it fails at once, so that a regression cannot hang the suite."""
        real_os_open, real_open = os.open, Path.open

        def _os_open(path, flags, *args, dir_fd=None):
            if not flags & os.O_CREAT:
                self.assertFalse(stat.S_ISFIFO(os.stat(path, dir_fd=dir_fd, follow_symlinks=False).st_mode), "a pipe was opened")
            return real_os_open(path, flags, *args, dir_fd=dir_fd)

        def _open(path: Path, *args, **kwargs):
            self.assertFalse(path.is_fifo(), "a pipe was opened")
            return real_open(path, *args, **kwargs)

        with mock.patch.object(os, "open", _os_open), mock.patch.object(Path, "open", _open):
            yield

    @contextmanager
    def _replaced_by(self, kind: str, path: Path):
        """A pipe, a folder, or a link to the file itself, in the place of this file."""
        aside = self.root / "aside.bin"
        path.rename(aside)
        {"pipe": os.mkfifo, "folder": os.mkdir, "link": partial(os.symlink, aside)}[kind](path)
        try:
            with self._pipes_stay_closed():
                yield
        finally:
            (os.rmdir if kind == "folder" else os.unlink)(path)
            aside.rename(path)

    def test_a_record_that_is_no_regular_file_is_refused_unread(self) -> None:
        for backup_id in ("bk-a", "bk-b"):
            self.assertEqual(self._run_backup(backup_id=backup_id).state, "verified")
        run, saved = self.dest_dir / "verified/bk-b", _tree(self.dest_dir, folders=True)
        for name, code, listed in (("manifest.sha256", "MANIFEST_CORRUPTED", False), ("manifest.json", "MANIFEST_UNREADABLE", True), ("state.json", "STATE_CORRUPTED", False)):
            for kind in ("pipe", "folder", "link"):
                with self.subTest(name, kind=kind), self._replaced_by(kind, run / name):
                    overview = self._overview()       # it only looks whether there is a manifest.json
                    self.assertEqual((overview["verified"], overview["unknown_verified_entries"]), (["bk-a", "bk-b"], 0) if listed else (["bk-a"], 1))
                    for report in (self._verify(), self._verify("bk-b")):
                        self.assertEqual((report.ok, report.error_code, report.issues[0].artifact_id), (False, code, name))
                    self.assertTrue(self._verify("bk-a").ok)
                    rep = self._run_backup(backup_id="bk-c")
                    self.assertEqual((rep.state, rep.error_stage, rep.known_good_preserved), ("failed", "preflight", False))
            self.assertEqual(_tree(self.dest_dir, folders=True), saved)
            self.assertTrue(self._verify().ok)
        self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

    def test_a_source_that_is_no_regular_file_is_refused_unread(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        whole, erased = self.snapshot.batches
        self.assertEqual([b.received_lines != b.required_lines for b in (whole, erased)], [False, True])       # only the second is read to be judged
        head = _tree(self.dest_dir)
        keys = {f"batch:{b.batch_sha256[:16]}": b.object_key for b in (erased, whole)} | {f"blob:{b.sha256[:16]}": blob_key(b.sha256) for b in self.snapshot.blobs[1:]}
        for artifact_id, key in keys.items():
            for kind in ("pipe", "folder", "link"):
                with self.subTest(artifact_id, kind=kind), self._replaced_by(kind, self.archive_dir / key):
                    self._restore_media(head)
                    rep = self._run_backup(backup_id="bk-b")
                    self.assertEqual((rep.error_code, rep.error_stage, rep.error_details), ("SECRET_MATERIAL_FORBIDDEN", "consistent_point", {"artifact_id": artifact_id}))
                    self.assertEqual((rep.retryable, rep.known_good_backup_id, rep.known_good_preserved, rep.recovery_required), (False, "bk-a", True, False))
                    self.assertEqual((self._filed("bk-b"), self._in_run("failed/bk-b")), (json.loads(json.dumps(rep.to_dict())), {}))
                    self.assertNotIn(CANARY_PRIVATE_SEG, json.dumps(rep.to_dict(), ensure_ascii=False))
                    self.assertTrue(self._verify().ok)
        self.assertEqual(self._run_backup(backup_id="bk-c").state, "verified")

    def test_a_lost_database_is_named_and_not_an_internal_error(self) -> None:
        """The real provider on a connection that is only played. Whatever a server says may quote private text, so none of it is repeated."""
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        head = _tree(self.dest_dir)
        lost = psycopg.OperationalError(f"server closed the connection: {CANARY_EMAIL}")

        def _publish(fails_at: str, exc: BaseException = lost, act=lambda run: None, stage: str = "write_db") -> backup.BackupReport:
            """fails_at: from there on every statement fails, as on a lost connection."""
            gone: list[str] = []

            def _reach(where: str) -> None:
                if gone or where == fails_at:
                    gone.append(where)
                    raise exc

            def _execute(sql: str, *_):
                _reach(sql.split()[0])
                return SimpleNamespace(fetchone=lambda: {"sid": "synthetic", "tx_ts": self.clock()})

            def _read_snapshot(*_) -> backup.DatabaseSnapshot:
                _reach("snapshot")
                return replace(self.snapshot, check_batches=lambda *a: (_reach("ledger"), backup.check_batches(self.ledger, *a))[1])

            conn = mock.Mock(execute=_execute, rollback=lambda: _reach("rollback"))
            dump = mock.Mock(stdout=io.BytesIO(self.dump_bytes), wait=lambda: 0)
            with mock.patch.object(psycopg, "connect", return_value=conn), mock.patch.object(shutil, "which", return_value="/synthetic/pg_dump"), \
                    mock.patch.object(backup.subprocess, "Popen", return_value=dump), mock.patch.object(backup.PostgresSnapshotProvider, "_read_snapshot", _read_snapshot):
                rep = self._run_with(stage, lambda run: act(run) or gone.extend(["during the dump"] if fails_at == "dump" else []),
                                     snapshot_provider=backup.PostgresSnapshotProvider(f"postgresql://u:{CANARY_TEXT}@synthetic.invalid/x"))
            conn.close.assert_called_once_with()
            return rep

        def _full(_: Path) -> None:
            raise OSError(errno.ENOSPC, "synthetic", str(self.dest_dir))

        failed = ("DB_DUMP_FAILED", "consistent_point", True)
        for label, run, expected in (
            ("first statement", lambda: _publish("SET"), failed), ("exporting the snapshot", lambda: _publish("SELECT"), failed),
            ("reading it", lambda: _publish("snapshot"), failed), ("asking the ledger about a batch", lambda: _publish("ledger"), failed),
            # Controls: a statement that is wrong stays our own mistake, and a full destination is named even if the connection is gone by then too.
            ("a wrong statement", lambda: _publish("SET", psycopg.ProgrammingError(CANARY_EMAIL)), ("BACKUP_INTERNAL_ERROR", "preflight", False)),
            ("destination full", lambda: _publish("dump", act=_full), ("INSUFFICIENT_SPACE", "write_db", True)),
            ("destination full, connection gone", lambda: _publish("rollback", act=_full), ("INSUFFICIENT_SPACE", "write_db", True)),
        ):
            with self.subTest(label):
                self._restore_media(head)
                rep = run()
                self.assertEqual((rep.state, rep.error_code, rep.error_stage, rep.retryable), ("failed", *expected))
                self.assertEqual((rep.known_good_backup_id, rep.known_good_preserved, rep.recovery_required), ("bk-a", True, False))
                self.assertEqual(self._filed("bk-b"), json.loads(json.dumps(rep.to_dict())))
                for private in (CANARY_EMAIL, CANARY_TEXT, CANARY_PRIVATE_SEG, "server closed"):
                    self.assertNotIn(private, json.dumps(rep.to_dict(), ensure_ascii=False) + backup.format_report(rep))
                self.assertEqual({k: v for k, v in _tree(self.dest_dir).items() if not k.startswith("failed/")}, head)
                self.assertTrue(self._verify("bk-a").ok)
        # A connection that goes once the dump has read all of it costs nothing: the snapshot was whole.
        for fails_at in ("never", "dump"):
            self._restore_media(head)
            self.assertEqual((_publish(fails_at).state, self._verify().backup_id), ("verified", "bk-b"))

    def test_both_space_checks_count_the_files_as_they_are_in_the_archive(self) -> None:
        archived = {bt.batch_sha256: (self.archive_dir / bt.object_key).stat().st_size for bt in self.snapshot.batches}
        self.assertNotEqual(sum(archived.values()), sum(bt.byte_size for bt in self.snapshot.batches))       # an erase made one of them smaller
        files = sum(archived.values()) + sum(b.byte_size for b in self.snapshot.blobs) + sum(p.stat().st_size for p in self.sources.handfiles.values())
        for label, enough_before, payload in (("before the dump", 0, len(self.dump_bytes) + files), ("after the dump", 1, files)):
            for missing in (1, 0):
                with self.subTest(label, missing=missing):
                    answers = [1 << 40] * enough_before + [payload + 4096 - missing]
                    rep = self._run_backup(backup_id=f"bk-{enough_before}-{missing}", safety_margin=1.0, space_probe=lambda _: answers.pop(0) if answers else 1 << 40)
                    if missing:
                        self.assertEqual((rep.error_code, rep.error_details["required_bytes"], rep.error_details["shortfall_bytes"]), ("INSUFFICIENT_SPACE", payload + 4096, 1))
                    else:
                        self.assertEqual(rep.state, "verified", rep.error_summary)

    def test_a_report_says_which_optional_files_are_not_in_the_backup(self) -> None:
        def _said(report) -> list[str]:
            return [n.partition(":")[0] for n in report.notices if n.startswith("handfiles_not_present")]

        self.assertEqual(_said(self._run_backup(backup_id="bk-all")), [])
        (self.docs_dir / "检查清单.md").unlink()
        no_rules = replace(self.sources, handfiles={k: v for k, v in self.sources.handfiles.items() if k != "erase_rules"})
        for backup_id, sources, slots in (("bk-gone", self.sources, "checklist"), ("bk-never", no_rules, "checklist,erase_rules")):
            rep = self._run_backup(backup_id=backup_id, sources=sources)       # an earlier backup that has the file changes nothing
            self.assertEqual((rep.state, _said(rep), _said(self._verify())), ("verified", [f"handfiles_not_present={slots}"], [f"handfiles_not_present={slots}"]))
            self.assertIn(f"handfiles_not_present={slots}", backup.format_report(rep))
        self.assertEqual(_said(self._verify("bk-all")), [])
        # A file that the database records a version of is still required.
        (self.docs_dir / "词典.md").unlink()
        self.assertEqual(self._run_backup(backup_id="bk-lost").error_code, "REQUIRED_HANDFILE_MISSING")

    # ───────────── The first file of a run ─────────────

    def test_a_run_that_never_got_its_first_file_blocks_nothing(self) -> None:
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        saved, writing = _tree(self.dest_dir), self.dest_dir / "writing"

        def _failing_once(where: str, exc: BaseException, meanwhile=lambda: None):
            """One failure at the run's first file, or when its new folder is made durable. meanwhile: what somebody else does right then."""
            real_open, real_sync, fired = os.open, backup.sync, []

            def _fire() -> None:
                fired.append(where)
                meanwhile()
                raise exc

            def _open(path, flags, *args, **kwargs):
                if where == "first file" and not fired and str(path).startswith("writing/bk-b/") and flags & os.O_CREAT:
                    _fire()
                return real_open(path, flags, *args, **kwargs)

            def _sync(path) -> None:
                if where == "new folder" and not fired and Path(path).name == "writing" and (writing / "bk-b").exists():
                    _fire()
                real_sync(path)

            return mock.patch.object(os, "open", _open), mock.patch.object(backup, "sync", _sync)

        for where in ("first file", "new folder"):
            for exc, code in ((OSError(errno.ENOSPC, "synthetic"), "INSUFFICIENT_SPACE"), (OSError(errno.EIO, "synthetic"), "DESTINATION_UNAVAILABLE"), (KeyboardInterrupt(), "INTERRUPTED")):
                with self.subTest(where, code=code):
                    self._restore_media(saved)
                    one, two = _failing_once(where, exc)
                    with one, two:
                        rep = self._run_backup(backup_id="bk-b")
                    self.assertEqual((rep.error_code, rep.recovery_required, rep.known_good_backup_id, rep.known_good_preserved), (code, False, "bk-a", True))
                    self.assertFalse([n for n in rep.notices if n.startswith("run_left")])
                    self.assertEqual((list(writing.iterdir()), _tree(self.dest_dir)), ([], dict(sorted(saved.items()))))
                    self.assertEqual(self._run_backup(backup_id="bk-b").state, "verified")       # the same id again

        # Whatever is not exactly the empty folder of this run stays, and the report says that something is in the way.
        def _file_inside() -> None:
            (writing / "bk-b/notes.txt").write_bytes(b"KEEP")

        def _another_folder() -> None:
            (writing / "bk-b").rmdir()
            (writing / "bk-b").mkdir()

        def _link() -> None:
            (writing / "bk-b").rmdir()
            (writing / "bk-b").symlink_to(self.docs_dir)

        for meanwhile in (_file_inside, _another_folder, _link):
            with self.subTest(meanwhile.__name__):
                self._restore_media(saved)
                left: list[os.stat_result] = []
                one, two = _failing_once("first file", OSError(errno.EIO, "synthetic"), lambda: (meanwhile(), left.append(os.lstat(writing / "bk-b"))))
                with one, two:
                    rep = self._run_backup(backup_id="bk-b")
                self.assertTrue(os.path.samestat(left[0], os.lstat(writing / "bk-b")))
                self.assertTrue([n for n in rep.notices if n.startswith("run_left_in_writing")])
                before = _tree(self.dest_dir, folders=True)
                self.assertEqual(self._run_backup(backup_id="bk-c").error_code, "FOREIGN_WRITING_ENTRY")
                self.assertEqual(_tree(self.dest_dir, folders=True), before)
                (writing / "bk-b").unlink() if (writing / "bk-b").is_symlink() else shutil.rmtree(writing / "bk-b")

        # An empty folder that was there before is not ours, whether it is found at the start or takes the name at the last moment.
        self._restore_media(saved)
        (writing / "somebody").mkdir(parents=True)
        self.assertEqual(self._run_backup(backup_id="bk-b").error_code, "FOREIGN_WRITING_ENTRY")
        self.assertTrue((writing / "somebody").is_dir())
        (writing / "somebody").rmdir()
        real_mkdir = os.mkdir

        def _mkdir(path, *args, **kwargs) -> None:
            if path == "writing/bk-b":
                real_mkdir(path, *args, **kwargs)
            real_mkdir(path, *args, **kwargs)

        with mock.patch.object(os, "mkdir", _mkdir):
            self.assertEqual(self._run_backup(backup_id="bk-b").error_code, "UNSAFE_DESTINATION_ENTRY")
        self.assertTrue((writing / "bk-b").is_dir())

    # ───────────── Names from the database can say anything ─────────────

    def test_unknown_names_are_counted_and_never_repeated(self) -> None:
        name, other = "canary_alice_example_diagnosis", "Canary Bob, 555-0100"
        _, snap_36, dump = self._build_synthetic_fixture(schema_version=36)
        tables, views, guards = snap_36.base_tables, snap_36.views, snap_36.guards
        cases = {
            "table": ({"base_tables": (*tables, ("public", name), ("public", other))}, "UNKNOWN_INVENTORY_TABLE", {"unknown_tables": 2}),
            "table elsewhere": ({"base_tables": (*tables, (name, other))}, "UNKNOWN_INVENTORY_TABLE", {"unknown_tables": 1}),
            "view": ({"views": (*views, ("public", name), (other, name))}, "UNKNOWN_INVENTORY_VIEW", {"unknown_views": 2, "missing_views": []}),
            "view instead of a known one": ({"views": (*views[1:], ("public_visible", name))}, "UNKNOWN_INVENTORY_VIEW", {"unknown_views": 1, "missing_views": [".".join(views[0])]}),
            "guard": ({"guards": (*guards, f"trigger {name} on public.permissions: {other}")}, "AUTHORIZATION_GUARD_MISMATCH", {"unknown_guards": 1, "missing_guards": []}),
            "known table missing": ({"base_tables": tuple(t for t in tables if t[1] != "records")}, "MISSING_INVENTORY_TABLE", {"missing_tables": ["records"]}),
        }
        for n, (label, (changed, code, details)) in enumerate(cases.items()):
            with self.subTest(label):
                rep = self._run_backup(backup_id=f"bk-{n}", inventory_doc=self.doc_036, sql_dir=self.sql_036, snapshot_provider=_SyntheticSnapshotProvider(replace(snap_36, **changed), dump))
                self.assertEqual((rep.error_code, {k: rep.error_details.get(k) for k in details}), (code, details))
                kept = _tree(self.dest_dir)
                self.assertIn(f"failed/bk-{n}/failure_report.json", kept)
                for text in (json.dumps(rep.to_dict(), ensure_ascii=False), backup.format_report(rep), *(v.decode("utf-8", "replace") for v in kept.values())):
                    for private in (name, other):
                        self.assertNotIn(private, text)

        # The same for a manifest that claims anything it likes.
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        raw = (self.dest_dir / "verified/bk-a/manifest.json").read_text("utf-8")
        for version in (35, 99):
            doc = json.loads(raw)
            doc["consistent_point"]["pending_queues"]["screenpipe_ranges"] = name
            self.assertNotIn(name, json.dumps(self._reseal_version(json.dumps(doc), version).to_dict()))
            self._reseal(json.loads(raw))
        doc = json.loads(raw)
        doc["inventory"]["handfiles"] += [{"slot": name, "present": False}, {"slot": "checklist"}]
        self._reseal(doc)
        report = self._verify("bk-a")
        self.assertEqual((report.ok, name in json.dumps(report.to_dict())), (False, False))

    def test_an_identifier_that_was_not_validated_is_never_repeated(self) -> None:
        canary = "CANARY_ALICE"       # shorter than the 16 characters that a report shows of a digest
        self.assertEqual(self._run_backup(backup_id="bk-a").state, "verified")
        good = self.snapshot.batches[0]
        odd = {
            "batch id": {"batches": (replace(good, batch_sha256=canary),)}, "batch id of another type": {"batches": (replace(good, batch_sha256=[canary]),)},
            "batch key": {"batches": (replace(good, object_key=canary),)}, "batch twice": {"batches": (good, good)}, "batch count": {"batches": (replace(good, received_lines=canary),)},
            "blob id": {"blobs": (backup.BlobRecord(canary, 1),)}, "blob size": {"blobs": (replace(self.snapshot.blobs[0], byte_size=canary),)},
            "time": {"snapshot_at_utc": canary},
        }

        def _nowhere(rep: backup.BackupReport | None) -> None:
            for text in (json.dumps(rep.to_dict(), ensure_ascii=False) + backup.format_report(rep) if rep else "", json.dumps(self._overview()),
                         *(v.decode("utf-8", "replace") for k, v in _tree(self.dest_dir).items() if not k.startswith("writing/"))):
                self.assertNotIn(canary, text)

        for n, (label, changed) in enumerate(odd.items()):
            with self.subTest(label):
                rep = self._run_backup(backup_id=f"bk-{n}", snapshot_provider=_SyntheticSnapshotProvider(replace(self.snapshot, **changed), self.dump_bytes))
                self.assertEqual((rep.state, rep.known_good_backup_id, rep.known_good_preserved), ("failed", "bk-a", True))
                self.assertIn(f"failed/bk-{n}/failure_report.json", _tree(self.dest_dir))
                _nowhere(rep)
        self.assertEqual(self._run_backup(backup_id="bk-x", snapshot_provider=_SyntheticSnapshotProvider(replace(self.snapshot, batches=odd["batch id"]["batches"]), self.dump_bytes)).error_code,
                         "INVALID_BATCH_RECORD")

        # A provider cannot swap in a snapshot that nobody checked.
        class _Swapping(_SyntheticSnapshotProvider):
            def capture(self, prepare, consume_dump):
                return replace(super().capture(prepare, consume_dump), **odd["batch id"])

        self.assertEqual(self._run_backup(backup_id="bk-b", snapshot_provider=_Swapping(self.snapshot, self.dump_bytes)).state, "verified")
        _nowhere(None)

        # What a caller says, and what the state.json of an interrupted run says.
        for given in ({"mode": canary}, {"db_scope": canary}, {"protection": backup.ProtectionConfig(canary, _verified_volume_probe)}, {"backup_id": f"{canary} "}):
            _nowhere(self._run_backup(**given))
        with self.assertRaises(backup.BackupFailure) as cm:
            self._recover(canary)
        self.assertNotIn(canary, str(cm.exception) + json.dumps(cm.exception.details))
        orphan = self.dest_dir / "writing/bk-o"
        orphan.mkdir(parents=True)
        (orphan / "state.json").write_text(json.dumps(backup._state_doc(
            backup._destination_fingerprint(self.dest_dir.resolve()), "bk-o", "writing", stage=canary, started_at_utc=canary)), encoding="utf-8")
        self.assertEqual(backup.reconcile_interrupted(self.dest_dir, inventory_doc=self.doc_035, repo_root=self.repo_root), ("bk-o",))
        self.assertEqual(json.loads((self.dest_dir / "failed/bk-o/failure_report.json").read_text("utf-8"))["error_stage"], "unknown")
        _nowhere(None)

    def test_cli_turns_any_exception_into_a_redacted_failure(self) -> None:
        for exc in (RuntimeError(CANARY_TEXT), OSError(errno.EIO, "synthetic", str(self.dest_dir)), KeyboardInterrupt(), ValueError(str(self.dest_dir))):
            err, out = io.StringIO(), io.StringIO()
            with mock.patch.object(backup, "inspect_destination", side_effect=exc), redirect_stderr(err), redirect_stdout(out):
                self.assertEqual(backup.cli_main(["inspect", "--destination", str(self.dest_dir)], repo_root=self.repo_root), 1)
            self.assertTrue(json.loads(err.getvalue())["error_code"])
            for private in (CANARY_TEXT, CANARY_PRIVATE_SEG, str(self.root)):
                self.assertNotIn(private, err.getvalue() + out.getvalue())


if __name__ == "__main__":
    unittest.main()
