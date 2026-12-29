"""Ops-level verifiable protected backup for Local Helper (Story #22, Epic #2).

Contract authority: ``docs/backup-inventory.md`` classifies every table and
path (its table rows are parsed directly; its prose is not read). The synonym
pairs that a backup must hold are the ones migration 001 writes. What differs
between schema versions is listed once, in ``_SCHEMA_ADDITIONS``.

Protection model:
- Single established, explicitly verified protection path permitted by #21:
  ``encrypted-volume`` (OS-managed static encryption such as APFS Encrypted /
  FileVault). Bespoke archive formats and custom key handling are omitted;
  unknown or unverified protection fails closed.
- Residual risks of ``encrypted-volume``:
  1. SHA-256 checksums detect accidental corruption, truncation, and
     single-byte flips, but do not cryptographically authenticate against an
     adversary with write access to an unlocked mounted volume.
  2. Static confidentiality depends on the host/external volume remaining
     encrypted and locked at rest; copying files off removes volume protection.
  3. ``create_backup`` accepts only an explicit probe. The command line wires the
     read-only macOS ``diskutil info -plist`` probe; without FileVault evidence
     for exactly the destination's volume it refuses. Running it against a real
     encrypted volume remains a host integration check.
- What only the operator can ensure:
  1. No sync service covers the destination. Known sync roots are refused, by the
     given and by the resolved path (``_in_sync_root``). A service that keeps its
     folder elsewhere, or was told to sync any other folder, is not detected.
  2. In quiet mode every writer and deletion worker is stopped until the backup
     has finished (docs/backup-inventory.md §4.2). The queues that are checked
     show unfinished work, not whether something is still running.

What a report of "verified" rests on:
- The destination is held open as one directory (``_Media``) from the checks to the last change. Whatever takes over its name
  later receives nothing, and the run stops. The volume probe alone goes by name, with the name checked again right after it.
- Batches from which an erase may have removed lines are judged against the ledger inside the snapshot's transaction, with the
  erase's own rule and ingest's own parser (``check_batches``). Lines that never got a ledger row are only counted in a notice.
- What enforces the user's decisions (the scoped views, functions and triggers of migration 036) is read from the catalog in that
  transaction and must be exactly what ``_authorization_ddl`` lists. The migration number proves nothing. A view is known by what it
  reads and which setting limits it, not by its whole text, which PostgreSQL versions print differently.
- A hand-edited file must have reached the version the database records for it: ``memory_exports``, or the mark in ``dictionary_copy``.
- Every file is read back after the head has switched, just before the publication journal goes, with the same proof that default
  verification asks for (``_verify_head``). Reads and fsync pass through the system's cache, so this is no proof against a drive that
  loses acknowledged writes; run ``verify`` again after reconnecting it.

Who may touch a run, and when its payload may go:
- Whose a run is, its state.json says (``_state_problem``). Nothing overwrites, moves, lists or certifies a run without asking that.
- Whose a payload file is, only two things prove (``_owns_payload``): this very process wrote that file and it has not changed since, or
  it reads back byte for byte as the run's own manifest says. A name proves nothing, whatever its form. Unless all of the payload is
  proven, none of it is removed.
- Whose a report beside the payload is, state.json says too (``_has_report``): it records the report's SHA-256 before the report is
  written, over nothing (``_file_report``). A retry keeps the report that is recorded and writes one that is missing. Any other file of
  that name stops it with nothing changed, like every unknown file beside a payload, until somebody has looked at it.
- A published backup has its verify report. Whoever asks for a verified one asks for that too (``_verify_backup_dir``), and so does the
  read-back that ends every publication. Only what has yet to be published is verified without: its report is what comes of it.
- A payload that is proven goes only if it can be done without: another backup was just read back whole and current.json leads to it
  (``_check_head``), or the process that wrote the run is still here and knows that it never came to its manifest.
- After a restart a missing manifest does not make a run disposable, because a complete run that lost its manifest looks the same.
  The run moves to failed/ whole, its payload is neither read nor removed nor called good, and the next backup can go ahead. The same
  happens if a listed file is there with other content. The report says ``payload_kept`` and ``inspect`` lists the run in
  failed_with_payload. It takes up space until you have looked at it and removed it. If its manifest.json and manifest.sha256 turn up,
  the files can be compared with them again, but nothing makes a run in failed/ the current backup.
- What contradicts a manifest that is there (an unlisted file, a damaged manifest, a checksum without one), and any link or special
  file, stops everything after a restart: the run stays in writing/ and backups are refused until somebody has looked at it. The
  process that wrote the run can tell its own files apart, so it moves the run to failed/ with everything in it.
- With ``publish.json`` only that publication, or ``recover_publication``, may move it. Both go back the same way (``_roll_back``):
  the previous head, or none, is put back, read back, and only then does the run go, and after it the journal.
- What is unknown in the database is counted and never named: names can say anything, and reports are kept on the destination.

Scope boundaries:
- Backup creation, L1/L2 verification, failure/recovery reporting: #22.
- Blank-target PostgreSQL restore and index rebuild drills: #23 (out of scope;
  emits a full-schema selective-data ``pg_dump --exclude-table-data`` plan and
  does not execute or claim #23 restoration).
- Post-backup revocation/erasure anti-resurrection gate: #37 (out of scope;
  conservative authoritative snapshot coordinates are recorded for #37).
"""

from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import math
import os
import plistlib
import re
import secrets
import shutil
import stat
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, closing, contextmanager, nullcontext, suppress
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta, timezone
from functools import cache, partial
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO, Literal, NoReturn, Protocol

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import handfile, ingest
from .blobstore import BlobStore, NotAFile, blob_key, sync
from .config import PATHS, ROOT, Settings
from .db import SQL_DIR as DEFAULT_SQL_DIR
from .errors import where

BACKUP_FORMAT_VERSION = 1
MANAGED_BY = "local_helper.backup"
SUPPORTED_PROTECTION_MODE = "encrypted-volume"
DUMP_STRATEGY = "full-schema-exclude-table-data"
DEFAULT_INVENTORY_DOC = ROOT / "docs" / "backup-inventory.md"
DEFAULT_SAFETY_MARGIN = 1.25
DEFAULT_MIN_OVERHEAD_BYTES = 64 * 1024
HASH_CHUNK_BYTES = 1 << 20
HANDFILE_STABLE_RETRIES = 25
DB_RELPATH = "payload/db/snapshot.pgdump"
DISKUTIL = "/usr/sbin/diskutil"
PAYLOAD_KEPT = "payload_kept: no other copy was proven whole and current, or not every file could be proven to be this run's own. Everything stays in failed/ until you remove it."
RUN_LEFT = "run_left_in_writing: this run's folder could not be moved to failed/. The next backup moves it if it can prove it, and otherwise refuses until you have looked at it."
NOT_REREAD = "previous_backup_not_reread: this run left it untouched but did not read its files again."

HANDFILE_SLOTS: tuple[tuple[str, str, bool], ...] = (
    ("about_me", "LOCAL_HELPER_ABOUT_ME", True),
    ("habits", "LOCAL_HELPER_HABITS", True),
    ("dictionary", "LOCAL_HELPER_DICTIONARY", True),
    ("checklist", "LOCAL_HELPER_CHECKLIST", False),
    ("erase_rules", "LOCAL_HELPER_ERASE_RULES", False),
)
HANDFILE_SLOT_NAMES = frozenset(slot for slot, _, _ in HANDFILE_SLOTS)
MEMORY_EXPORT_KIND_FOR_SLOT: Mapping[str, str] = {"about_me": "chat.fact", "habits": "chat.habit"}
REQUIRED_CORE_CLASS_A = frozenset({
    "schema_migrations", "synonyms", "records", "blobs", "batches",
    "sources", "tombstones", "erase_scopes", "erased_blobs", "tool_access",
})
AUTH_TABLES_036 = frozenset({"permissions", "destinations"})
# What migration 036 adds besides its two tables. `migrate` never creates it again, so a copy without it comes back without its limits.
# Each view reads the table of its own name. By view: what else it must depend on, a setting of the scope or an object that has one.
_SCOPED_VIEWS_036: Mapping[str, str] = {
    **dict.fromkeys(("events", "name_texts", "records", "screen_frame_video", "screen_segments", "sources", "ts_points"), "local_helper.sources"),
    **dict.fromkeys(("screen_descriptions", "voice_transcripts"), "local_helper.analyzed"),
    **dict.fromkeys(("chat_conversations", "chat_reminders", "chat_turns", "projection_errors", "record_blobs"), "public_visible.records"),
    "blobs": "public_visible.record_blobs",
    "name_lines": "public_visible.name_texts",
    "chunks": "local_helper.analyzed public_visible.screen_summaries",
    "screen_summaries": "local_helper.analyzed public.summary_sources",
    "search_docs": "local_helper.analyzed local_helper.sources public_visible.screen_summaries",
}
# By function: its signature, then the SHA-256 of a PL/pgSQL body, or the tables that a parsed SQL body reads.
_GUARD_FUNCTIONS_036: Mapping[str, tuple[str, str]] = {
    "decisions_append_only": ("() returns trigger", "acf8544e08cc80d99c58e34463340aa69659eac40efa0f229e838b817f20b0ab"),
    "scope_chunks": ("() returns void", "beb9cf95fa5755b7cbee72b4f1964dd2dcfc44cc6b0bce5bf871f519cb603efd"),
    "summary_sources": ("(level text, day date, t_start timestamp with time zone, t_end timestamp with time zone) returns text[]",
                        "public.records public.screen_summaries public.sources"),
}


@dataclass(frozen=True)
class _SchemaAdditions:
    """What one supported schema version has beyond 035."""

    decisions: frozenset[str] = frozenset()        # Class A tables of decisions, each with an append-only trigger and its counts in auth_baseline
    views: Mapping[str, str] = field(default_factory=dict)
    functions: Mapping[str, tuple[str, str]] = field(default_factory=dict)


_WITH_DECISIONS = _SchemaAdditions(AUTH_TABLES_036, _SCOPED_VIEWS_036, _GUARD_FUNCTIONS_036)
# The one place that says which versions are supported and how they differ. Creating and verifying both read it through _required_inventory.
_SCHEMA_ADDITIONS: Mapping[int, _SchemaAdditions] = {
    35: _SchemaAdditions(),
    36: _WITH_DECISIONS,
    37: _WITH_DECISIONS,       # only a nullable column, `inputs`, in two Class B tables: no table, view, function or trigger more
}
SUPPORTED_SCHEMA_VERSIONS = frozenset(_SCHEMA_ADDITIONS)
SYSTEM_SCHEMAS = frozenset({"pg_catalog", "information_schema", "pg_toast"})
CLOUD_SYNC_PATH_MARKERS = frozenset({
    "mobile documents", "com~apple~clouddocs", "icloud drive",
    "dropbox", "onedrive", "google drive", "box sync", "pcloud drive",
})
MACOS_SYNC_ROOT = ("library", "cloudstorage")      # macOS keeps the folder of every File Provider service in here, whatever it is called
FORBIDDEN_SECRET_SUFFIXES = (".pem", ".p8", ".key", ".p12", ".pfx", ".jks")
FORBIDDEN_SECRET_NAMES = frozenset({".env", ".pgpass"})
PRIVATE_KEY_MARKERS = (
    b"-----BEGIN PRIVATE KEY-----",
    b"-----BEGIN EC PRIVATE KEY-----",
    b"-----BEGIN RSA PRIVATE KEY-----",
    b"-----BEGIN ENCRYPTED PRIVATE KEY-----",
    b"-----BEGIN OPENSSH PRIVATE KEY-----",
    b"-----BEGIN PGP PRIVATE KEY BLOCK-----",
)

_TABLE_ROW_RE = re.compile(r"^\|\s*`([a-z_0-9]+)`\s*\|", re.MULTILINE)
_ENV_VAR_RE = re.compile(r"\b(LOCAL_HELPER_[A-Z0-9_]+)\b")
_CREATE_TABLE_RE = re.compile(r'CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:public\.)?"?([a-z_0-9]+)"?', re.IGNORECASE)
_BLOB_KEY_RE = re.compile(r"^blobs/[0-9a-f]{2}/[0-9a-f]{2}/[0-9a-f]{64}$")
_BATCH_KEY_RE = re.compile(r"^inbox/[0-9]{4}/[0-9]{2}/[0-9a-f]{64}\.jsonl(?:\.zst|\.gz)?$")
_BACKUP_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SQL_IDENT_RE = re.compile(r"^[a-z_0-9]+$")
_DISK_RE = re.compile(r"^disk[0-9]+(?:s[0-9]+)*$")
_SEED_PAIR = r"\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)"
_SEED_INSERT_RE = re.compile(r"\bINSERT\s+INTO\s+synonyms\b", re.IGNORECASE)
_SEED_VALUES_RE = re.compile(rf"\A\s*\(\s*term\s*,\s*alt\s*\)\s*VALUES\s*({_SEED_PAIR}(?:\s*,\s*{_SEED_PAIR})*)\s*;", re.IGNORECASE)
_ALLOWED_RUN_TOP_FILES = frozenset({"state.json", "manifest.json", "manifest.sha256"})       # besides verify_report.json, see _has_report

_RUN_STAGES = ("preflight", "consistent_point", "write_db", "write_blobs", "write_batches", "write_handfiles", "write_manifest", "verifying")

BackupState = Literal["writing", "verified", "failed"]
BackupMode = Literal["quiet", "online"]
DbScope = Literal["authoritative", "full"]
RecoveryAction = Literal["rollback", "complete"]


class BackupFailure(Exception):
    """Structured, sanitized failure carrying an explicit ops error code."""

    def __init__(
        self, code: str, summary: str, *, stage: str = "preflight",
        details: dict[str, Any] | None = None, retryable: bool = False, cause: BaseException | None = None,
    ):
        super().__init__(summary)
        self.code, self.summary, self.stage = code, summary, stage
        self.details, self.retryable, self.cause = dict(details or {}), retryable, cause


def _fail(
    code: str, summary: str, stage: str = "preflight", *,
    retryable: bool = False, cause: BaseException | None = None, **details: Any,
) -> NoReturn:
    raise BackupFailure(code, summary, stage=stage, details=details or None, retryable=retryable, cause=cause) from None


def _now_utc(clock: Callable[[], datetime] | None = None) -> datetime:
    dt = clock() if clock is not None else datetime.now(timezone.utc)
    if dt.tzinfo is None:
        _fail("INVALID_SNAPSHOT_TIMESTAMP", "Clock returned timezone-naive timestamp; UTC required.", "consistent_point")
    return dt.astimezone(timezone.utc)


def _format_utc(dt: datetime) -> str:
    utc = dt.astimezone(timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ" if utc.microsecond else "%Y-%m-%dT%H:%M:%SZ")


def _parse_utc(raw: Any, field_name: str = "snapshot_at_utc") -> datetime:
    if not isinstance(raw, str) or not raw.strip():
        _fail("INVALID_SNAPSHOT_TIMESTAMP", f"Missing or empty UTC timestamp for {field_name}.", "consistent_point")
    try:
        dt = datetime.fromisoformat(raw.strip())
    except ValueError:
        _fail("INVALID_SNAPSHOT_TIMESTAMP", f"Malformed ISO-8601 UTC timestamp for {field_name}.", "consistent_point")
    if dt.tzinfo is None or dt.utcoffset() != timezone.utc.utcoffset(None):
        _fail("INVALID_SNAPSHOT_TIMESTAMP", f"Timestamp for {field_name} must be explicitly UTC.", "consistent_point")
    return dt.astimezone(timezone.utc)


_canonical_json = ingest.canonical


def _loads_strict(raw: bytes) -> dict[str, Any]:
    """One UTF-8 JSON object. Repeated keys, NaN, or anything else ambiguous is a ValueError."""

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out = dict(items)
        if len(out) != len(items):
            raise ValueError("repeated key")
        return out

    def refuse(_: str) -> NoReturn:
        raise ValueError("non-finite number")

    try:
        parsed = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=refuse)
    except RecursionError:
        raise ValueError("nested too deeply") from None
    if not isinstance(parsed, dict):
        raise ValueError("not an object")
    return parsed


def _is_id(value: Any) -> bool:
    return isinstance(value, str) and _BACKUP_ID_RE.fullmatch(value) is not None


def _is_sha(value: Any) -> bool:
    return isinstance(value, str) and _SHA256_RE.fullmatch(value) is not None


def _is_batch_key(key: Any, batch_sha: str) -> bool:
    return isinstance(key, str) and _BATCH_KEY_RE.fullmatch(key) is not None and key.split("/")[3].startswith(batch_sha + ".")


def _is_count(value: Any) -> bool:
    return type(value) is int and value >= 0


def _is_utc(value: Any) -> bool:
    try:
        _parse_utc(value)
    except BackupFailure:
        return False
    return True


def _opaque_label(artifact_id: str) -> str:
    if artifact_id.startswith(("blob:", "batch:")):
        kind, digest = artifact_id.split(":", 1)
        return f"{kind}:{digest[:16]}"
    return artifact_id


# ─────────────────────── Inventory Contract (Single Authority) ───────────────────────


@dataclass(frozen=True)
class InventoryContract:
    contract_sha256: str
    class_a_tables: frozenset[str]
    class_b_tables: frozenset[str]
    class_d_tables: frozenset[str]
    reserved_036_class_a: frozenset[str]
    class_a_env_vars: frozenset[str]
    class_b_env_vars: frozenset[str]
    class_c_env_vars: frozenset[str]
    class_d_env_vars: frozenset[str]
    synonym_seeds: frozenset[tuple[str, str]]


def _extract_section(doc_body: str, heading: str, *, required: bool = True) -> str:
    m = re.search(rf"^###\s+{re.escape(heading)}.*?(?=^###\s+|^##\s+|\Z)", doc_body, re.MULTILINE | re.DOTALL)
    if m is None:
        if required:
            _fail("INVENTORY_CONTRACT_ERROR", f"Inventory contract missing section {heading}.", missing_section=heading)
        return ""
    return m.group(0)


def _sql_scripts(sql_dir: Path) -> dict[int, Path]:
    """Migration scripts by number, as db.migrate() sees them. The numbering has gaps (no 012, 015, 027)."""
    return {int(p.name[:3]): p for p in sorted(sql_dir.glob("[0-9][0-9][0-9]_*.sql"))}


def _uncommented(script: Path) -> str:
    return re.sub(r"--[^\n]*", "", script.read_text(encoding="utf-8"))


def _synonym_seeds(sql_dir: Path) -> frozenset[tuple[str, str]]:
    """The pairs that migration 001 writes once. `migrate` never writes them again, so every backup must hold each of them.

    The statement is matched as a whole: a pair that was merely skipped here would never be missed later.
    """
    try:
        _, *statements = _SEED_INSERT_RE.split(_uncommented(_sql_scripts(sql_dir)[1]))
    except (KeyError, OSError, UnicodeDecodeError) as exc:
        _fail("INVENTORY_CONTRACT_ERROR", "Migration 001, which defines the synonym seeds, is missing or unreadable.", cause=exc, where=where(exc))
    values = _SEED_VALUES_RE.match(statements[0]) if len(statements) == 1 else None
    pairs = re.findall(_SEED_PAIR, values[1]) if values else []
    if not pairs or len(set(pairs)) != len(pairs):
        _fail("INVENTORY_CONTRACT_ERROR", "Migration 001 does not define the synonym seeds in one complete, readable statement.")
    return frozenset(pairs)


def load_inventory_contract(doc_path: Path = DEFAULT_INVENTORY_DOC, sql_dir: Path = DEFAULT_SQL_DIR) -> InventoryContract:
    """The classes of docs/backup-inventory.md, the sole inventory authority, with the synonym seeds that `synonyms` must hold."""
    try:
        doc_bytes = doc_path.read_bytes()
        doc_body = doc_bytes.decode("utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        _fail("INVENTORY_CONTRACT_ERROR", "Failed to read backup inventory contract.", cause=exc, where=where(exc))

    groups = {lbl: _TABLE_ROW_RE.findall(_extract_section(doc_body, h)) for lbl, h in (("A", "2.1 A 类"), ("B", "2.2 B 类"), ("D", "2.3 D 类"))}
    for lbl, rows in groups.items():
        if len(rows) != len(set(rows)):
            _fail("INVENTORY_CONTRACT_ERROR", f"Duplicate table entries in Class {lbl}.", **{"class": lbl})

    set_a, set_b, set_d = (frozenset(groups[k]) for k in ("A", "B", "D"))
    overlap = (set_a & set_b) | (set_a & set_d) | (set_b & set_d)
    if overlap:
        _fail("INVENTORY_CONTRACT_ERROR", "Inventory assigns table(s) to multiple classes.", overlap=sorted(overlap))
    if (REQUIRED_CORE_CLASS_A - set_a) or "synonyms" in (set_b | set_d):
        _fail("INVENTORY_CONTRACT_ERROR", "Required authoritative tables (including synonyms) must be Class A.", missing_class_a=sorted(REQUIRED_CORE_CLASS_A - set_a))
    if AUTH_TABLES_036 & (set_b | set_d):
        _fail("INVENTORY_CONTRACT_ERROR", "Migration 036 authorization tables must not be Class B or D.", misclassified=sorted(AUTH_TABLES_036 & (set_b | set_d)))

    sec_32 = _extract_section(doc_body, "2.4 与 #32", required=not (AUTH_TABLES_036 <= set_a))
    reserved_036 = {t for ln in sec_32.splitlines() if ln.startswith("|") for t in AUTH_TABLES_036 if f"`{t}`" in ln and "A 类" in ln}

    envs = {k: frozenset(_ENV_VAR_RE.findall(_extract_section(doc_body, h))) for k, h in (("A", "3.1 A 类"), ("B", "3.2 B 类"), ("C", "3.3 C 类"), ("D", "3.4 D 类"))}
    if envs["C"] & (envs["A"] | envs["B"]):
        _fail("INVENTORY_CONTRACT_ERROR", "Class C secret env vars overlap with Class A or B.", overlap=sorted(envs["C"] & (envs["A"] | envs["B"])))
    if set(PATHS) - set(envs["A"] | envs["B"] | envs["C"] | envs["D"]):
        _fail("INVENTORY_CONTRACT_ERROR", "Configuration PATHS contain unclassified entries.", unclassified_paths=sorted(set(PATHS) - set(envs["A"] | envs["B"] | envs["C"] | envs["D"])))

    return InventoryContract(
        hashlib.sha256(doc_bytes).hexdigest(), set_a, set_b, set_d,
        frozenset(reserved_036), envs["A"], envs["B"], envs["C"], envs["D"], _synonym_seeds(sql_dir),
    )


def _sql_dir_tables(sql_dir: Path) -> tuple[int, set[str]]:
    scripts, tables = _sql_scripts(sql_dir), {"schema_migrations"}
    for sql_file in scripts.values():
        tables.update(_CREATE_TABLE_RE.findall(_uncommented(sql_file)))
    return max(scripts, default=0), tables


def _check_synonym_seed(contract: InventoryContract, snap: DatabaseSnapshot) -> None:
    """Require each seed itself, not merely as many rows."""
    if missing := contract.synonym_seeds - set(snap.synonym_pairs):
        _fail("MISSING_SYNONYM_SEEDS", "Authoritative synonym seeds are incomplete.", "consistent_point",
              synonyms_count=len(snap.synonym_pairs), required_seeds=len(contract.synonym_seeds), missing_seeds=len(missing))


def _guard(name: str, facts: Iterable[str]) -> str:
    return f"{name}: {' '.join(sorted(set(facts)))}"


def _authorization_ddl(schema_version: int) -> tuple[list[str], list[str]]:
    """(scoped views, guards) that a database of this supported version must have, no more and no fewer."""
    added = _SCHEMA_ADDITIONS[schema_version]
    guards = [_guard(f"view public_visible.{view}", [f"public.{view}", *limits.split()]) for view, limits in added.views.items()]
    guards += [_guard(f"function public.{name}{signature}", body.split()) for name, (signature, body) in added.functions.items()]
    guards += [_guard(f"trigger {t}_append_only on public.{t}", ("enabled", "every-change", "public.decisions_append_only", f"public.{t}")) for t in added.decisions]
    return sorted(f"public_visible.{view}" for view in added.views), sorted(guards)


def _differences(found: Iterable[str], required: Iterable[str]) -> tuple[list[str], int]:
    """(names missing, number unknown). What is there twice counts as unknown once.

    Missing names come from our own list. Unknown ones come from the database and can say anything, so they never leave this function.
    """
    have, want = Counter(found), Counter(required)
    return sorted((want - have).elements()), (have - want).total()


@dataclass(frozen=True)
class DbDumpPlan:
    included_tables: tuple[str, ...]
    excluded_data_tables: tuple[str, ...]
    strategy: str = DUMP_STRATEGY


@dataclass(frozen=True)
class ResolvedDbInventory:
    schema_version: int
    class_a_tables: tuple[str, ...]
    class_b_tables: tuple[str, ...]
    class_d_tables: tuple[str, ...]
    tables_to_backup: tuple[str, ...]
    tables_data_excluded: tuple[str, ...]
    ddl_views_noted: tuple[str, ...]
    ddl_guards: tuple[str, ...]
    auth_counts: frozenset[str]
    destination_revalidation_required: bool

    def dump_plan(self) -> DbDumpPlan:
        return DbDumpPlan(self.tables_to_backup, self.tables_data_excluded)


def _required_inventory(contract: InventoryContract, schema_version: int, db_scope: DbScope) -> ResolvedDbInventory:
    """All that a backup of this version and scope must hold. Creating compares the database with it, verifying compares the manifest.

    A version without an entry in _SCHEMA_ADDITIONS is refused by both, never treated as its nearest neighbour.
    """
    if db_scope not in ("authoritative", "full"):
        _fail("UNSUPPORTED_DB_SCOPE", "Unsupported database backup scope.", "consistent_point")
    added = _SCHEMA_ADDITIONS.get(schema_version)
    if added is None:
        _fail("UNSUPPORTED_SCHEMA_VERSION", "Schema version is unsupported.", "consistent_point",
              schema_version=schema_version, supported_versions=sorted(SUPPORTED_SCHEMA_VERSIONS))
    if unclassified := added.decisions - contract.class_a_tables - contract.reserved_036_class_a:
        _fail("INVENTORY_CONTRACT_ERROR", "Contract does not classify the authorization tables of this version as Class A.", "consistent_point", missing_auth_contract=sorted(unclassified))
    in_some_versions = {t for version in _SCHEMA_ADDITIONS.values() for t in version.decisions}
    class_a, class_b, class_d = contract.class_a_tables - in_some_versions | added.decisions, contract.class_b_tables, contract.class_d_tables
    included = class_a if db_scope == "authoritative" else class_a | class_b
    views, guards = _authorization_ddl(schema_version)
    return ResolvedDbInventory(
        schema_version, tuple(sorted(class_a)), tuple(sorted(class_b)), tuple(sorted(class_d)),
        tuple(sorted(included)), tuple(sorted((class_a | class_b | class_d) - included)), tuple(views), tuple(guards),
        _AUTH_COUNTS | {f"{t}_{fact}" for t in added.decisions for fact in ("max_seq", "count")}, "destinations" in added.decisions,
    )


def resolve_db_inventory(
    contract: InventoryContract, *, schema_version: int, applied_migrations: Iterable[int],
    base_tables: Iterable[tuple[str, str]], views: Iterable[tuple[str, str]], guards: Iterable[str],
    db_scope: DbScope, sql_dir: Path = DEFAULT_SQL_DIR,
) -> ResolvedDbInventory:
    """Require a database that has exactly what a backup of its version must hold."""
    required = _required_inventory(contract, schema_version, db_scope)
    applied = set(applied_migrations)
    if max(applied, default=0) != schema_version:
        _fail("SCHEMA_INVENTORY_MISMATCH", "schema_version disagrees with max applied migration.", "consistent_point",
              schema_version=schema_version, max_applied=max(applied, default=0))

    with _source_io("INVENTORY_CONTRACT_ERROR", "A local migration script could not be read.", "consistent_point"):
        max_sql, sql_tables = _sql_dir_tables(sql_dir)
    if max_sql not in SUPPORTED_SCHEMA_VERSIONS:
        _fail("UNSUPPORTED_SCHEMA_VERSION", "Local SQL migrations contain unsupported schema version.", "consistent_point", sql_max_version=max_sql)
    skipped = {v for v in _sql_scripts(sql_dir) if v <= schema_version} - applied
    if skipped:
        _fail("MISSING_MIGRATION", "Database never applied migration(s) below its schema version.", "consistent_point",
              schema_version=schema_version, missing_migrations=sorted(skipped))
    all_known = contract.class_a_tables | contract.class_b_tables | contract.class_d_tables | contract.reserved_036_class_a
    if sql_tables - all_known:
        _fail("UNKNOWN_INVENTORY_TABLE", "Local SQL migrations define table(s) that docs/backup-inventory.md does not classify.", "consistent_point", unknown_sql_tables=len(sql_tables - all_known))

    if non_pub := sum(s not in SYSTEM_SCHEMAS and s != "public" for s, _ in base_tables):
        _fail("UNKNOWN_INVENTORY_TABLE", "Database contains base table(s) in non-public schema.", "consistent_point", unknown_tables=non_pub)
    pub_tables = {t for s, t in base_tables if s == "public"}

    missing, unknown = _differences(pub_tables, (*required.class_a_tables, *required.class_b_tables, *required.class_d_tables))
    if unknown:
        _fail("UNKNOWN_INVENTORY_TABLE", "Database contains table(s) that docs/backup-inventory.md does not classify.", "consistent_point", unknown_tables=unknown)
    if missing:
        _fail("MISSING_INVENTORY_TABLE", "Database is missing required table(s).", "consistent_point", schema_version=schema_version, missing_tables=missing)
    missing, unknown = _differences((f"{s}.{v}" for s, v in views if s not in SYSTEM_SCHEMAS), required.ddl_views_noted)
    if missing or unknown:
        _fail("UNKNOWN_INVENTORY_VIEW" if unknown else "MISSING_INVENTORY_VIEW", "Database views are not exactly the ones its version must have.", "consistent_point",
              schema_version=schema_version, missing_views=missing, unknown_views=unknown)
    missing, unknown = _differences(guards, required.ddl_guards)
    if missing or unknown:
        _fail("AUTHORIZATION_GUARD_MISMATCH", "Scoped views, functions or triggers that enforce the decisions are missing, disabled or altered.", "consistent_point",
              schema_version=schema_version, missing_guards=missing, unknown_guards=unknown)
    return required


# ─────────────────────── Snapshot, Source & PostgreSQL Provider ───────────────────────


@dataclass(frozen=True)
class PendingQueues:
    erase_files: int = 0
    diary_days: int = 0
    errand_folders: int = 0
    screenpipe_ranges: int = 0


@dataclass(frozen=True)
class AuthBaseline:
    devices_count: int = 0
    revoked_devices_count: int = 0
    tokens_count: int = 0
    revoked_tokens_count: int = 0
    tool_access_count: int = 0
    permissions_max_seq: int | None = None
    permissions_count: int | None = None
    destinations_max_seq: int | None = None
    destinations_count: int | None = None


@dataclass(frozen=True)
class BlobRecord:
    sha256: str
    byte_size: int


@dataclass(frozen=True)
class BatchRecord:
    """A sealed batch. The counts tell whether its archive may differ from the upload; check_batches then judges the lines themselves."""

    batch_sha256: str
    object_key: str
    byte_size: int
    received_lines: int | None = None     # record lines in the batch as uploaded. None: not known, which create refuses
    required_lines: int | None = None     # of those, lines no erase is allowed to have removed


@dataclass(frozen=True)
class DatabaseSnapshot:
    schema_version: int
    applied_migrations: tuple[int, ...]
    base_tables: tuple[tuple[str, str], ...]
    views: tuple[tuple[str, str], ...]
    pending: PendingQueues
    ledger_max_seq: int
    ledger_record_count: int
    latest_erase_seq: int | None
    tombstones_count: int
    erase_scopes_count: int
    erased_blobs_count: int
    synonym_pairs: tuple[tuple[str, str], ...]
    sources_count: int
    sources_cursors_digest: str
    auth_baseline: AuthBaseline
    blobs: tuple[BlobRecord, ...]
    batches: tuple[BatchRecord, ...]
    snapshot_at_utc: str
    memory_export_versions: Mapping[str, int] = field(default_factory=dict)
    dictionary_copy_marks: tuple[int, ...] | None = None     # every version mark in dictionary_copy, repeats included. None: no copy
    estimated_dump_bytes: int = 0
    guards: tuple[str, ...] = ()     # what enforces the decisions, as the catalog has it (_GUARDS_SQL)
    check_batches: Callable[..., Iterable[tuple[BatchRecord, str, str | None, bool]]] | None = field(default=None, repr=False, compare=False)     # check_batches on the open transaction


# required: records and record_seen each name one line of the batch's archive. erase._without_erased may drop a line only
# when its identity is tombstoned or an erased version shares its identity and t_event, so every other line must remain.
_BATCHES_SQL = (
    "WITH archived AS (SELECT batch_sha256, seq FROM records UNION ALL SELECT batch_sha256, seq FROM record_seen),"
    " need AS (SELECT l.batch_sha256, count(*) AS n FROM archived l JOIN records r ON r.seq = l.seq WHERE r.erased_by IS NULL"
    " AND NOT EXISTS (SELECT 1 FROM tombstones t WHERE t.source_id = r.source_id AND t.kind = r.kind AND t.ext_id = r.ext_id)"
    " AND NOT EXISTS (SELECT 1 FROM records e WHERE e.erased_by IS NOT NULL AND e.source_id = r.source_id AND e.kind = r.kind"
    " AND e.ext_id = r.ext_id AND e.t_event = r.t_event) GROUP BY l.batch_sha256)"
    " SELECT b.batch_sha256, b.object_key, b.byte_size, coalesce(CAST(b.receipt->>'records' AS int), b.record_count) AS received,"
    " coalesce(need.n, 0) AS required FROM batches b LEFT JOIN need ON need.batch_sha256 = b.batch_sha256 ORDER BY b.batch_sha256"
)


# What enforces the decisions, as the catalog has it now: each scoped view, every function that has one of the three names, and every trigger
# on the two tables, with what it depends on. Only facts that all PostgreSQL versions report alike, so no printed view or function text.
_GUARDS_SQL = (
    "WITH guard(name, classid, objid, self, facts) AS ("
    " SELECT concat('view ', n.nspname, '.', c.relname), 'pg_rewrite'::regclass::oid, w.oid, c.oid,"
    " ARRAY(SELECT m[1] FROM regexp_matches(pg_get_viewdef(c.oid), '''(local_helper[.][a-z_]+)''', 'g') AS t(m))"
    " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_rewrite w ON w.ev_class = c.oid"
    " WHERE n.nspname = 'public_visible' AND c.relkind = 'v'"
    " UNION ALL SELECT concat('function ', n.nspname, '.', p.proname, '(', pg_get_function_identity_arguments(p.oid), ') returns ', pg_get_function_result(p.oid)),"
    " 'pg_proc'::regclass::oid, p.oid, p.oid, CASE WHEN p.prosrc = '' THEN '{}'::text[] ELSE ARRAY[encode(sha256(convert_to(p.prosrc, 'UTF8')), 'hex')] END"
    " FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE p.proname IN ('decisions_append_only', 'scope_chunks', 'summary_sources')"
    # tgtype 58: before the statement, for UPDATE, DELETE and TRUNCATE.
    " UNION ALL SELECT concat('trigger ', t.tgname, ' on ', n.nspname, '.', c.relname), 'pg_trigger'::regclass::oid, t.oid, t.oid,"
    " ARRAY[CASE WHEN t.tgenabled IN ('O', 'A') THEN 'enabled' ELSE 'disabled' END,"
    " CASE WHEN t.tgtype = 58 AND t.tgqual IS NULL AND t.tgattr::text = '' THEN 'every-change' ELSE 'some-changes' END]"
    " FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace"
    " WHERE c.relname IN ('permissions', 'destinations') AND NOT t.tgisinternal)"
    " SELECT g.name, g.facts || ARRAY(SELECT concat(n.nspname, '.', coalesce(r.relname, p.proname)) FROM pg_depend d"
    " LEFT JOIN pg_class r ON d.refclassid = 'pg_class'::regclass AND r.oid = d.refobjid"
    " LEFT JOIN pg_proc p ON d.refclassid = 'pg_proc'::regclass AND p.oid = d.refobjid"
    " JOIN pg_namespace n ON n.oid = coalesce(r.relnamespace, p.pronamespace)"
    " WHERE d.classid = g.classid AND d.objid = g.objid AND d.refobjid <> g.self) AS facts FROM guard g"
)


class SnapshotProvider(Protocol):
    def capture(self, prepare: Callable[[DatabaseSnapshot], DbDumpPlan], consume_dump: Callable[[BinaryIO], None]) -> DatabaseSnapshot: ...


class DeletionFreezeGuard(Protocol):
    @property
    def active(self) -> bool: ...
    def __enter__(self) -> "DeletionFreezeGuard": ...
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None: ...


@dataclass(frozen=True)
class BackupSources:
    blob_dir: Path
    handfiles: Mapping[str, Path | None] = field(default_factory=dict)
    secretary_dir: Path | None = None
    apns_key_files: tuple[Path, ...] = ()
    errand_dir: Path | None = None

    @classmethod
    def from_settings(cls, settings: Settings) -> "BackupSources":
        if not settings.blob_dir:
            _fail("SOURCE_NOT_CONFIGURED", "LOCAL_HELPER_BLOB_DIR must be configured before backup.")
        raw_slots = {
            "about_me": settings.about_me,
            "habits": settings.habits,
            "dictionary": settings.dictionary,
            "checklist": settings.checklist,
            "erase_rules": settings.erase_rules,
        }
        hand_map = {slot: (Path(v) if v else None) for slot, v in raw_slots.items()}
        apns = tuple(Path(p) for p in (settings.apns_key_file_sandbox, settings.apns_key_file_production) if p)
        return cls(
            Path(settings.blob_dir), hand_map,
            Path(settings.secretary_dir) if settings.secretary_dir else None, apns,
            Path(settings.errand_dir) if settings.errand_dir else None,
        )


def sources_cursors_digest(rows: Iterable[Mapping[str, Any]]) -> str:
    """Compute a sanitized SHA-256 digest of source cursor bookmarks without exposing IDs."""
    return hashlib.sha256(_canonical_json(sorted((str(r.get("source_id", "")), int(r.get("record_count", 0)), r.get("cursor")) for r in rows))).hexdigest()


def build_pg_dump_command(pg_dump_path: str, snapshot_id: str, plan: DbDumpPlan) -> list[str]:
    """Build a full-schema, selective-data pg_dump command via --exclude-table-data.

    Preserves all schemas, extensions, table DDL (A/B/D), standalone sequences
    (``tool_grant_revision``), functions (``record_content``,
    ``records_append_only``, ``records_erase_only``, and 036 helpers), post-data
    triggers, constraints, indexes, and ``public_visible`` views on a blank
    PostgreSQL target prepared per docs/backup-inventory.md §7.2 (no same-version
    pre-provisioned schema required; live restore validation deferred to #23).
    """
    for tbl in plan.excluded_data_tables:
        if not _SQL_IDENT_RE.fullmatch(tbl):
            _fail("UNKNOWN_INVENTORY_TABLE", "Invalid table identifier in dump plan.", "consistent_point")
    return [
        pg_dump_path, "--format=custom", "--no-owner", "--no-acl", f"--snapshot={snapshot_id}",
        *(f"--exclude-table-data=public.{tbl}" for tbl in plan.excluded_data_tables),
    ]


class PostgresSnapshotProvider:
    """Consistent-point PostgreSQL provider using REPEATABLE READ + pg_export_snapshot()."""

    def __init__(self, dsn: str, *, pg_dump_bin: str = "pg_dump"):
        self._dsn, self._pg_dump_bin = dsn, pg_dump_bin

    def __repr__(self) -> str:
        return "PostgresSnapshotProvider(<dsn redacted>)"

    def capture(self, prepare: Callable[[DatabaseSnapshot], DbDumpPlan], consume_dump: Callable[[BinaryIO], None]) -> DatabaseSnapshot:
        pg_dump_path = shutil.which(self._pg_dump_bin)
        if not pg_dump_path:
            _fail("DB_DUMP_TOOL_UNAVAILABLE", "pg_dump executable is not available on PATH.", "consistent_point")
        try:
            conn = psycopg.connect(self._dsn, row_factory=dict_row, autocommit=False)
        except Exception as exc:
            _fail("DB_CONNECTION_FAILED", "Failed to connect to PostgreSQL for snapshot.", "consistent_point", retryable=True, cause=exc, where=where(exc))

        with closing(conn):       # which ends the transaction too. A rollback says nothing more, but fails on a lost connection and hides why
            with _from_db("consistent_point"):
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                snap_row = conn.execute("SELECT pg_export_snapshot() AS sid, transaction_timestamp() AS tx_ts").fetchone()
                snapshot = self._read_snapshot(conn, snap_row["tx_ts"])
            plan = prepare(snapshot)
            params = conninfo_to_dict(self._dsn)
            dump_env = dict(os.environ)
            for k, env_k in (("host", "PGHOST"), ("port", "PGPORT"), ("user", "PGUSER"), ("password", "PGPASSWORD"),
                             ("dbname", "PGDATABASE"), ("sslmode", "PGSSLMODE"), ("passfile", "PGPASSFILE")):
                if params.get(k) is not None and str(params[k]):
                    dump_env[env_k] = str(params[k])
            proc = subprocess.Popen(build_pg_dump_command(pg_dump_path, snap_row["sid"], plan), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=dump_env)
            assert proc.stdout is not None
            try:
                consume_dump(proc.stdout)
            finally:
                proc.stdout.close()
                rc = proc.wait()
            if rc != 0:
                _fail("DB_DUMP_FAILED", "PostgreSQL consistent snapshot dump exited non-zero.", "write_db", retryable=True, returncode=rc)
            return snapshot

    def _read_snapshot(self, conn: Any, tx_ts: datetime) -> DatabaseSnapshot:
        migs = tuple(sorted(int(r["version"]) for r in conn.execute("SELECT version FROM schema_migrations").fetchall()))
        # information_schema leaves out materialized views, and whatever this role may not read.
        rels = conn.execute(
            "SELECT n.nspname, c.relname, c.relkind IN ('r', 'p') AS is_table FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND c.relpersistence <> 't' AND n.nspname NOT IN ('pg_catalog', 'information_schema')"
            " ORDER BY n.nspname, c.relname"
        ).fetchall()
        base_tables = tuple((r["nspname"], r["relname"]) for r in rels if r["is_table"])
        views = tuple((r["nspname"], r["relname"]) for r in rels if not r["is_table"])
        guards = tuple(sorted(_guard(r["name"], r["facts"]) for r in conn.execute(_GUARDS_SQL).fetchall()))
        stats = conn.execute(
            "SELECT (SELECT count(*) FROM erase_files WHERE done_at IS NULL) AS erase_files,"
            " (SELECT count(*) FROM diary_days) AS diary_days, (SELECT count(*) FROM errand_folders) AS errand_folders,"
            " (SELECT count(*) FROM screenpipe_ranges) AS screenpipe_ranges,"
            " (SELECT COALESCE(max(seq), 0) FROM records) AS max_seq, (SELECT count(*) FROM records) AS rec_cnt,"
            " (SELECT max(seq) FROM records WHERE kind = 'ledger.erase') AS erase_seq,"
            " (SELECT count(*) FROM tombstones) AS tombstones, (SELECT count(*) FROM erase_scopes) AS erase_scopes,"
            " (SELECT count(*) FROM erased_blobs) AS erased_blobs,"
            " (SELECT count(*) FROM devices) AS devices, (SELECT count(*) FROM devices WHERE revoked_at IS NOT NULL) AS rev_dev,"
            " (SELECT count(*) FROM tokens) AS tokens, (SELECT count(*) FROM tokens WHERE revoked_at IS NOT NULL) AS rev_tok,"
            " (SELECT count(*) FROM tool_access) AS tool_access,"
            " (SELECT COALESCE(sum(pg_total_relation_size(format('public.%I', tablename)::regclass)), 0) FROM pg_tables WHERE schemaname = 'public') AS est_bytes"
        ).fetchone()

        perm_max = perm_cnt = dest_max = dest_cnt = None
        if AUTH_TABLES_036 <= {t for s, t in base_tables if s == "public"}:
            p = conn.execute("SELECT max(seq) AS m, count(*) AS c FROM permissions").fetchone()
            d = conn.execute("SELECT max(seq) AS m, count(*) AS c FROM destinations").fetchone()
            perm_max, perm_cnt = (int(p["m"]) if p["m"] is not None else 0), int(p["c"])
            dest_max, dest_cnt = (int(d["m"]) if d["m"] is not None else 0), int(d["c"])

        srcs = conn.execute("SELECT source_id, record_count, cursor FROM sources ORDER BY source_id").fetchall()
        blobs = tuple(BlobRecord(r["sha256"], int(r["byte_size"])) for r in conn.execute("SELECT sha256, byte_size FROM blobs ORDER BY sha256").fetchall())
        batches = tuple(BatchRecord(r["batch_sha256"], r["object_key"], int(r["byte_size"]), int(r["received"]), int(r["required"]))
                        for r in conn.execute(_BATCHES_SQL).fetchall())
        synonyms = tuple((r["term"], r["alt"]) for r in conn.execute("SELECT term, alt FROM synonyms ORDER BY term, alt").fetchall())
        copy = conn.execute("SELECT text FROM dictionary_copy").fetchone()      # only its marks leave this function
        mem_vers = {str(r["kind"]): int(r["m"]) for r in conn.execute("SELECT kind, max(version) AS m FROM memory_exports WHERE placed GROUP BY kind").fetchall() if r["m"] is not None}

        return DatabaseSnapshot(
            max(migs) if migs else 0, migs, base_tables, views,
            PendingQueues(int(stats["erase_files"]), int(stats["diary_days"]), int(stats["errand_folders"]), int(stats["screenpipe_ranges"])),
            int(stats["max_seq"]), int(stats["rec_cnt"]),
            int(stats["erase_seq"]) if stats["erase_seq"] is not None else None,
            int(stats["tombstones"]), int(stats["erase_scopes"]), int(stats["erased_blobs"]),
            synonyms, len(srcs), sources_cursors_digest(srcs),
            AuthBaseline(int(stats["devices"]), int(stats["rev_dev"]), int(stats["tokens"]), int(stats["rev_tok"]), int(stats["tool_access"]), perm_max, perm_cnt, dest_max, dest_cnt),
            blobs, batches, _format_utc(tx_ts), mem_vers, _marks(copy["text"]) if copy else None, int(stats["est_bytes"]), guards, partial(check_batches, conn),
        )


# ─────────────────────── Sealed Batches Against the Ledger ───────────────────────

_ARCHIVED_SQL = (
    "SELECT l.batch_sha256, r.source_id, r.kind, r.ext_id, r.t_event, r.content_sha256, r.erased_by IS NULL AS live"
    " FROM (SELECT batch_sha256, seq FROM records UNION ALL SELECT batch_sha256, seq FROM record_seen) l JOIN records r ON r.seq = l.seq"
    ' WHERE l.batch_sha256 = ANY(%s) ORDER BY l.batch_sha256 COLLATE "C"'
)
_LIVE_SQL = (
    "SELECT DISTINCT source_id, kind, ext_id, t_event FROM records WHERE erased_by IS NULL AND (source_id, kind, ext_id) IN"
    " (SELECT * FROM unnest(%s::text[], %s::text[], %s::text[]))"
)
# The live version that each line is, or NULL, in the order of the lines: the one with its content. Only a video that arrived with erased
# frames is stored otherwise. erase.black_incoming marks those frames and gives the line's first original the fingerprint of a new file, and
# erase_files keeps which file was made from which. Such a line is the version of its capture time whose content it has once it gets that
# fingerprint and the version's marks, unless this very batch once held an erased version of that same time. Without that evidence it is no version.
_LINE_VERSIONS_SQL = (
    "SELECT (SELECT r.content_sha256 FROM records r WHERE (r.source_id, r.kind, r.ext_id, r.t_event) = (l.source_id, l.kind, l.ext_id, l.t_event)"
    " AND r.erased_by IS NULL AND (r.content_sha256 = l.content OR r.kind = 'screen.video'"
    " AND (r.t_captured = l.t_captured OR EXISTS (SELECT 1 FROM record_seen s WHERE s.seq = r.seq AND s.t_captured = l.t_captured))"
    " AND NOT EXISTS (SELECT 1 FROM records e WHERE e.batch_sha256 = %s AND e.erased_by IS NOT NULL"
    " AND (e.source_id, e.kind, e.ext_id, e.t_event, e.t_captured) = (l.source_id, l.kind, l.ext_id, l.t_event, l.t_captured))"
    " AND EXISTS (SELECT 1 FROM erase_files f JOIN (SELECT b->>'sha256' AS sha256, (i - 1)::text AS place"
    " FROM jsonb_array_elements(l.blobs) WITH ORDINALITY AS e(b, i) WHERE b->>'role' = 'original' ORDER BY i LIMIT 1) o ON right(f.from_key, 64) = o.sha256"
    " WHERE r.content_sha256 = record_content(jsonb_set(l.payload, '{frames}', (SELECT jsonb_agg("
    "CASE WHEN r.payload->'frames'->i @> '{\"erased\": true}'"
    " THEN coalesce(l.payload->'frames'->i, r.payload->'frames'->i) || '{\"erased\": true}' ELSE l.payload->'frames'->i END ORDER BY i)"
    " FROM generate_series(0, greatest(jsonb_array_length(l.payload->'frames'), jsonb_array_length(r.payload->'frames')) - 1) AS i)),"
    " l.gone, l.t_event, l.t_event_end, l.tz_offset_min, jsonb_set(l.blobs, ARRAY[o.place, 'sha256'], to_jsonb(right(f.key, 64))))))"
    " ORDER BY r.content_sha256 = l.content DESC, r.batch_sha256 = %s DESC LIMIT 1) AS version"
    " FROM (SELECT u.*, record_content(u.payload, u.gone, u.t_event, u.t_event_end, u.tz_offset_min, u.blobs) AS content"
    " FROM unnest(%s::text[], %s::text[], %s::text[], %s::timestamptz[], %s::timestamptz[], %s::int[], %s::timestamptz[], %s::boolean[], %s::jsonb[], %s::jsonb[])"
    " WITH ORDINALITY AS u(source_id, kind, ext_id, t_event, t_event_end, tz_offset_min, t_captured, gone, payload, blobs, n)) l ORDER BY l.n"
)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_Moment = tuple[str, str, str, datetime]      # what an erase picks archived lines by: identity and t_event


def _row_moment(row: Mapping[str, Any]) -> _Moment:
    return row["source_id"], row["kind"], row["ext_id"], row["t_event"]


def _open_batch(raw: bytes, object_key: str) -> tuple[bytes, list[tuple[bytes, _Moment]]]:
    """(header line or empty, record lines), read by ingest's own parsers, which alone decide which batch formats exist.

    ValueError says what is wrong without quoting content.
    """
    try:
        suffix, lines = ingest.batch_lines(raw)
        heads = [line for line, record in lines if record is None]
        if heads:
            ingest.parse_batch(heads[0], len(heads[0]))
        found = [(line, (*ingest.identity(record), record["t_event"])) for line, record in lines if record is not None]
    except Exception:       # whatever the parser trips over, the file is not a readable batch
        raise ValueError("not a readable batch") from None
    if len(heads) > 1 or (heads and lines[0][1] is not None):
        raise ValueError("invalid batch header")
    if not object_key.endswith(suffix):
        raise ValueError("content does not match its compression suffix")
    return heads[0] if heads else b"", found


def _dropped_by_erase(conn: Any, moments: Iterable[_Moment]) -> set[_Moment]:
    """Which of these an erase removes from an archive, decided by the erase itself on lines that carry no payload."""
    from . import erase       # it loads the secretary, which only a backup being created needs

    moments = set(moments)
    raw = b"".join(ingest.canonical({"source": s, "kind": k, "ext_id": x, "t_event_ms": (t - _EPOCH) / timedelta(milliseconds=1)}) + b"\n"
                   for s, k, x, t in moments)
    return moments - {moment for _, moment in _open_batch(erase._without_erased(conn, raw), ".jsonl")[1]}


def _live_versions(conn: Any, batch_sha: str, head: bytes, lines: list[bytes]) -> list[str]:
    """The content fingerprint of the live version that each of these lines is, by the ledger's own function. ValueError if one is none."""
    if not lines:
        return []
    try:
        body = b"\n".join([head, *lines])
        records = ingest.parse_batch(body, len(body)).records
    except ingest.BatchError:
        raise ValueError("a surviving line is no longer a valid record") from None
    columns = [[r[name] for r in records] for name in ("source", "kind", "ext_id", "t_event", "t_event_end", "tz_offset_min", "t_captured", "gone")]
    columns += [[Jsonb(r[name]) for r in records] for name in ("payload", "blobs")]
    versions = [row["version"] for row in conn.execute(_LINE_VERSIONS_SQL, [batch_sha, batch_sha, *columns]).fetchall()]
    if None in versions or len(versions) != len(lines):
        raise ValueError("holds erased content, or a line that cannot be shown to match the ledger")
    return versions


def _judge_batch(conn: Any, batch: BatchRecord, raw: bytes, own: list[Mapping[str, Any]]) -> None:
    """ValueError unless raw holds exactly what the ledger says may survive of this batch. own: the ledger's rows for its lines.

    Every line that an erase would drop by its identity and time must be a live version all the same. What an erase would leave must
    be there. The upload itself needs no more than that, because its hash proves the content. A rewritten file has no recorded
    hash, so there each line has to be a live version, each surviving row needs a line of its own version, and lines beyond the rows
    can only be as many as arrived without getting one. Capture times are not compared: for what this Mac wrote itself, and for rows
    older than migration 024, the ledger lawfully holds another one than the line.
    """
    head, lines = _open_batch(raw, batch.object_key)
    received = batch.received_lines or 0
    rewritten = hashlib.sha256(raw).hexdigest() != batch.batch_sha256
    if rewritten and len(lines) >= received:
        raise ValueError("content changed although no line was removed")
    live = [row for row in own if row["live"]]
    dropped = _dropped_by_erase(conn, {moment for _, moment in lines} | {_row_moment(row) for row in live})
    checked = [(line, moment) for line, moment in lines if rewritten or moment in dropped]
    versions = _live_versions(conn, batch.batch_sha256, head, [line for line, _ in checked])
    if rewritten:
        found = Counter((moment, version) for (_, moment), version in zip(checked, versions))
        rows = Counter((_row_moment(row), row["content_sha256"]) for row in live)
    else:
        found = Counter((moment, "") for _, moment in lines)
        rows = Counter((_row_moment(row), "") for row in live)
    if any(found[entry] < n for entry, n in rows.items() if entry[0] not in dropped):
        raise ValueError("lines the ledger still requires are gone")
    if rewritten:
        if (found - rows).total() > received - len(own):
            raise ValueError("holds more lines than the batch had")
    elif repeats := {moment for moment, _ in found.keys() - rows.keys()} - dropped:       # said again exactly: no row of its own, but the version it repeats is there
        ids = [list(column) for column in zip(*{moment[:3] for moment in repeats})]
        if repeats - {_row_moment(row) for row in conn.execute(_LIVE_SQL, ids)}:
            raise ValueError("holds a line the ledger does not know")


def check_batches(conn: Any, batches: Iterable[BatchRecord], read: Callable[[BatchRecord], bytes]) -> Iterator[tuple[BatchRecord, str, str | None, bool]]:
    """Judge archived batches inside the snapshot's own transaction. Yields (batch, sha256 of the bytes judged, problem, unrecorded).

    unrecorded: lines refused on arrival or repeated exactly left no ledger row, so in a rewritten file their absence proves nothing.
    """
    batches = sorted(batches, key=lambda b: b.batch_sha256)
    with conn.cursor(name="archived_lines") as rows:       # on the server: a ledger can hold millions of these
        rows.execute(_ARCHIVED_SQL, ([b.batch_sha256 for b in batches],))
        groups = groupby(rows, key=lambda row: row["batch_sha256"])
        sha, group = next(groups, (None, iter(())))
        for batch in batches:
            own: list[Mapping[str, Any]] = []
            if sha == batch.batch_sha256:
                own = list(group)
                sha, group = next(groups, (None, iter(())))
            raw, problem = read(batch), None
            try:
                _judge_batch(conn, batch, raw, own)
            except ValueError as exc:
                problem = str(exc)
            actual = hashlib.sha256(raw).hexdigest()
            yield batch, actual, problem, actual != batch.batch_sha256 and (batch.received_lines or 0) > len(own)


# ─────────────────────── Verified Encrypted-Volume Protection ───────────────────────


@dataclass(frozen=True)
class VolumeEncryptionStatus:
    encrypted: bool
    mechanism: str = "unknown"


@dataclass(frozen=True)
class ProtectionConfig:
    """Explicit static-encryption configuration (encrypted-volume only)."""

    mode: str = SUPPORTED_PROTECTION_MODE
    volume_probe: Callable[[Path], VolumeEncryptionStatus] | None = None


def parse_diskutil_encryption_plist(raw: bytes, device: str | None = None) -> VolumeEncryptionStatus:
    """Pure, fail-closed parser for ``diskutil info -plist`` output.

    Only FileVault counts, which is also what diskutil calls encryption of an external APFS volume. diskutil(8) says that
    machines with hardware encryption report "encrypted at rest" with FileVault off; no passphrase protects such a volume.
    """
    try:
        info = plistlib.loads(raw)
    except Exception:
        return VolumeEncryptionStatus(False, "invalid-plist")
    if not isinstance(info, dict):
        return VolumeEncryptionStatus(False, "invalid-plist")
    if device is not None and info.get("DeviceIdentifier") != device:
        return VolumeEncryptionStatus(False, "volume-mismatch")
    if info.get("FileVault") is True:
        return VolumeEncryptionStatus(True, "filevault")
    if info.get("Encryption") is True:
        return VolumeEncryptionStatus(False, "encrypted-at-rest-without-filevault")
    return VolumeEncryptionStatus(False, "unencrypted-volume")


def _volume_device(dest: Path) -> str | None:
    """BSD name (``disk3s5``) of the one local volume holding dest; None for network mounts or any doubt."""
    dev = os.stat(dest).st_dev
    with os.scandir("/dev") as it:
        names = [e.name for e in it if _DISK_RE.fullmatch(e.name) and os.stat(e.path).st_rdev == dev]
    return names[0] if len(names) == 1 else None


def probe_macos_encrypted_volume(dest: Path) -> VolumeEncryptionStatus:
    """Read-only host probe. diskutil takes a device, not a folder, so dest is first resolved to its volume."""
    try:
        device = _volume_device(dest)
        if device is None:
            return VolumeEncryptionStatus(False, "volume-not-identified")
        proc = subprocess.run([DISKUTIL, "info", "-plist", f"/dev/{device}"], stdin=subprocess.DEVNULL, capture_output=True, check=True, timeout=15)
    except (OSError, subprocess.SubprocessError):
        return VolumeEncryptionStatus(False, "diskutil-probe-failed")
    return parse_diskutil_encryption_plist(proc.stdout, device)


def host_volume_probe() -> Callable[[Path], VolumeEncryptionStatus] | None:
    """The platform probe for the command line, or None where there is no reliable one, in which case create refuses."""
    return probe_macos_encrypted_volume if sys.platform == "darwin" and os.access(DISKUTIL, os.X_OK) else None


def _is_valid_mechanism(mechanism: Any) -> bool:
    return isinstance(mechanism, str) and mechanism.strip().lower() not in {"", "unknown", "none", "unencrypted", "unencrypted-volume"}


def _verify_volume_protection(protection: ProtectionConfig | None, media: _Media, stage: str) -> dict[str, Any]:
    if not isinstance(protection, ProtectionConfig) or protection.mode != SUPPORTED_PROTECTION_MODE:
        _fail("UNSUPPORTED_PROTECTION", "Only explicitly verified 'encrypted-volume' protection is supported.", stage)
    if protection.volume_probe is None:
        _fail("VOLUME_PROTECTION_UNVERIFIED", "An explicit volume_probe verifier is required for encrypted-volume protection.", stage, mode=protection.mode)
    try:
        status = protection.volume_probe(media.path)
    except Exception as exc:
        _fail("UNPROTECTED_DESTINATION", "Volume encryption verification failed.", stage, retryable=True, cause=exc, mode=protection.mode, where=where(exc))
    with _sanitized_io(stage):
        media.check()       # the probe goes by name, so its answer counts only if the name still leads to the held directory
    if not isinstance(status, VolumeEncryptionStatus) or status.encrypted is not True or not _is_valid_mechanism(status.mechanism):
        mech = status.mechanism if isinstance(status, VolumeEncryptionStatus) else "invalid"
        _fail("UNPROTECTED_DESTINATION", "Destination volume is not verified as encrypted at rest.", stage, mode=protection.mode, mechanism=mech)
    return {"mode": SUPPORTED_PROTECTION_MODE, "verified_at_create": True, "volume_mechanism": status.mechanism.strip()}


# ─────────────────────── Destination: One Held Directory ───────────────────────


def _destination_fingerprint(dest: Path) -> str:
    return hashlib.sha256(str(dest).encode("utf-8")).hexdigest()[:16]


def _in_sync_root(path: Path) -> bool:
    parts = [part.lower() for part in path.parts]
    return not CLOUD_SYNC_PATH_MARKERS.isdisjoint(parts) or MACOS_SYNC_ROOT in zip(parts, parts[1:])


def _is_inside(path: Path, folder: Path) -> bool:
    """Whether path is this very file or folder, or anything below it, there already or not. The one rule for where a path is.

    The filesystem says which names lead to one place, whatever their case, Unicode form or links. Nothing that exists is inside a folder
    that does not, so only then are the names compared. A lookup that fails for any reason but absence is raised: then nobody knows.
    """
    def look_up(p: Path) -> os.stat_result | None:
        try:
            return p.stat()
        except (FileNotFoundError, NotADirectoryError):
            return None

    path, folder = Path(os.path.realpath(path)), Path(os.path.realpath(folder))
    place = look_up(folder)
    if place is None:
        return path.is_relative_to(folder)
    return any((st := look_up(p)) is not None and os.path.samestat(st, place) for p in (path, *path.parents))


def _paths_overlap(a: Path, b: Path) -> bool:
    return _is_inside(a, b) or _is_inside(b, a)


_OS_FAILURES: Mapping[int, tuple[str, str]] = {
    errno.ENOSPC: ("INSUFFICIENT_SPACE", "Destination media ran out of free space."),
    errno.EDQUOT: ("INSUFFICIENT_SPACE", "Destination media ran out of free space."),
    errno.ELOOP: ("UNSAFE_DESTINATION_ENTRY", "Refusing a symlinked destination entry."),
    errno.EEXIST: ("UNSAFE_DESTINATION_ENTRY", "Something else took the name of a new destination entry; it was left unchanged."),
    errno.ESTALE: ("DESTINATION_REPLACED", "The chosen destination's name now leads to another directory; nothing was written to it."),
}


def _classify_os_error(exc: OSError, stage: str) -> BackupFailure:
    code, summary = _OS_FAILURES.get(exc.errno or 0, ("DESTINATION_UNAVAILABLE", "Destination media became unavailable or unwritable."))
    return BackupFailure(code, summary, stage=stage, details={"errno": exc.errno, "where": where(exc)}, retryable=True, cause=exc)


def _as_failure(exc: BaseException, stage: str) -> BackupFailure:
    """Any exception as a structured failure. Its own text may carry private paths or content, so only its place is kept."""
    if isinstance(exc, BackupFailure):
        return exc
    if isinstance(exc, KeyboardInterrupt):
        return BackupFailure("INTERRUPTED", "Backup was interrupted before it was finished.", stage=stage, retryable=True, cause=exc)
    if isinstance(exc, OSError):
        return _classify_os_error(exc, stage)
    return BackupFailure("BACKUP_INTERNAL_ERROR", "Unexpected error during the backup operation.", stage=stage, details={"where": where(exc)}, cause=exc)


@contextmanager
def _sanitized_io(stage: str):
    """Turn a stray OSError, whose text carries private paths, into a structured failure."""
    try:
        yield
    except OSError as exc:
        raise _classify_os_error(exc, stage) from None


@contextmanager
def _source_io(code: str, summary: str, stage: str, **details: Any):
    """The same around work on a source alone. An OSError that nothing names counts as the destination's, so the source's are named here,
    where nothing but the source is touched. Never put it around a write: for reads that a write drives, see ``_chunks``.

    An OperationalError is what a database has instead: the server or the connection failed, not a statement of ours."""
    try:
        yield
    except (OSError, psycopg.OperationalError) as exc:
        _fail(code, summary, stage, retryable=True, cause=exc, **details, errno=getattr(exc, "errno", None), where=where(exc))


_from_db = partial(_source_io, "DB_DUMP_FAILED", "The database snapshot or its dump could not be read.")


def validate_destination(
    destination: str | Path | None, *, sources: BackupSources | None = None,
    repo_root: Path = ROOT, media_probe: Callable[[Path], bool] | None = None,
) -> tuple[Path, str]:
    """Validate an explicitly chosen destination path, writing nothing; never invent an implicit default."""
    if destination is None or (isinstance(destination, str) and not destination.strip()):
        _fail("IMPLICIT_DESTINATION_FORBIDDEN", "An explicit absolute backup destination must be provided.")
    dest_path = Path(destination)
    if not dest_path.is_absolute():
        _fail("INVALID_DESTINATION_PATH", "Backup destination must be an absolute path.")
    if _in_sync_root(dest_path):
        _fail("CLOUD_SYNC_DESTINATION_FORBIDDEN", "Cloud-synced directories are forbidden as backup destinations.")
    if media_probe is not None:
        with _sanitized_io("preflight"):
            avail = bool(media_probe(dest_path))
        if not avail:
            _fail("DESTINATION_UNAVAILABLE", "Chosen destination media is unavailable.", retryable=True)
    try:
        st = dest_path.stat()
        resolved = dest_path.resolve(strict=True)
    except OSError as exc:
        _fail("DESTINATION_UNAVAILABLE", "Chosen destination does not exist or media is offline.", retryable=True, cause=exc, errno=exc.errno, where=where(exc))
    if not stat.S_ISDIR(st.st_mode):
        _fail("DESTINATION_UNAVAILABLE", "Chosen backup destination is not a directory.")
    if _in_sync_root(resolved):
        _fail("CLOUD_SYNC_DESTINATION_FORBIDDEN", "Resolved destination points into a cloud-synced directory.")
    if _paths_overlap(resolved, repo_root):
        _fail("REPO_DESTINATION_FORBIDDEN", "Backup destination must be outside the project working tree.")
    if sources is not None:
        with _source_io("SOURCE_FILE_UNREADABLE", "A configured source path could not be looked up, so it is not known whether the destination overlaps it.", "preflight"):
            if any(p is not None and _paths_overlap(resolved, p) for p in (sources.blob_dir, sources.secretary_dir, sources.errand_dir, *sources.handfiles.values())):
                _fail("SOURCE_DESTINATION_OVERLAP", "Destination must not overlap the source archive, secret dirs or handfiles.")
    return resolved, _destination_fingerprint(resolved)


@dataclass(frozen=True)
class _WrittenArtifact:
    sha256: str
    byte_size: int


def _encode_json(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, indent=2, ensure_ascii=False).encode("utf-8") + b"\n"


def _chunks(stream: BinaryIO, reading: AbstractContextManager[Any] = nullcontext()) -> Iterator[bytes]:
    """A generator runs only while its next chunk is fetched and never sees what its consumer raises, so ``reading`` covers the reads alone."""
    with reading:
        yield from iter(lambda: stream.read(HASH_CHUNK_BYTES), b"")


def _mark(st: os.stat_result) -> tuple[int, int, int]:
    """Tells one very file from any other, and from itself once somebody has changed it."""
    return st.st_ino, st.st_size, st.st_mtime_ns


class _Media:
    """The chosen destination, held open as one directory for a whole operation. Entries are named relative to it.

    Every read and change goes through the held descriptor, so a directory or volume that later takes over the name can
    receive nothing, whenever the swap happens. ``check`` tells whether the name still leads here. Each change asks it first,
    so a swap also stops the run, cleanup included, instead of finishing in a place the name no longer shows.
    """

    _NOFOLLOW = getattr(os, "O_NOFOLLOW_ANY", os.O_NOFOLLOW)      # on macOS no component may be a symlink, not only the last

    def __init__(self, path: Path):
        self.path, self.fp = path, _destination_fingerprint(path)
        with _sanitized_io("preflight"):
            self.fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        st = os.fstat(self.fd)
        self.ident = (st.st_dev, st.st_ino)
        self.made: set[tuple[int, int, int]] = set()       # every file that this very process wrote here

    def __enter__(self) -> "_Media":
        return self

    def __exit__(self, *_: Any) -> None:
        os.close(self.fd)

    def check(self) -> None:
        st = os.stat(self.path)
        if (st.st_dev, st.st_ino) != self.ident:
            raise OSError(errno.ESTALE, "destination replaced")

    # Reading.
    def open(self, rel: str, flags: int = os.O_RDONLY) -> int:
        return os.open(rel, flags | self._NOFOLLOW, 0o600, dir_fd=self.fd)

    def lstat(self, rel: str) -> os.stat_result:
        return os.stat(rel, dir_fd=self.fd, follow_symlinks=False)

    def exists(self, rel: str) -> bool:
        try:
            self.lstat(rel)
        except FileNotFoundError:
            return False
        return True

    def bucket(self, name: str, *, create: bool = False) -> bool:
        """Whether one of the tool's own top folders is there. It must be a real directory on the same medium."""
        if create:
            self.mkdir(name)
        elif not self.exists(name):
            return False
        st = self.lstat(name)
        if not stat.S_ISDIR(st.st_mode) or st.st_dev != self.ident[0]:
            _fail("UNSAFE_DESTINATION_ENTRY", f"Refusing destination {name}/: not a plain directory on the chosen medium.")
        return True

    def _reader(self, rel: str) -> BinaryIO:
        """Only a regular file is ever opened for its content. Opening a pipe would wait for whoever writes to it."""
        if not stat.S_ISREG(self.lstat(rel).st_mode):
            raise OSError(errno.EINVAL, "not a regular file")
        return os.fdopen(self.open(rel), "rb")

    def read(self, rel: str) -> bytes:
        with self._reader(rel) as fp:
            return fp.read()

    def hash(self, rel: str) -> _WrittenArtifact:
        hasher, total = hashlib.sha256(), 0
        with self._reader(rel) as fp:
            for chunk in _chunks(fp):
                hasher.update(chunk)
                total += len(chunk)
        return _WrittenArtifact(hasher.hexdigest(), total)

    def children(self, rel: str) -> dict[str, int]:
        """Name → mode of everything directly in a real directory. Symlinks are reported as such."""
        fd = self.open(rel, os.O_RDONLY | os.O_DIRECTORY)
        try:
            return {name: os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode for name in sorted(os.listdir(fd))}
        finally:
            os.close(fd)

    def walk(self, rel: str) -> Iterator[tuple[str, int]]:
        """Everything below a directory, each folder after its content. Symlinks are never entered."""
        for name, mode in self.children(rel).items():
            if stat.S_ISDIR(mode):
                yield from self.walk(f"{rel}/{name}")
            yield f"{rel}/{name}", mode

    # Changing.
    def write(self, rel: str, chunks: Iterable[bytes], *, tmp: str = ".tmp-", durable: bool = True, new: bool = False) -> _WrittenArtifact:
        """Write one file whole: a flushed temporary sibling, then a rename. new: over nothing, whoever has taken the name."""
        self.check()
        parent = rel.rpartition("/")[0]
        part = f"{parent}/{tmp}{secrets.token_hex(8)}".lstrip("/")
        hasher, total = hashlib.sha256(), 0
        fd = self.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        try:
            with os.fdopen(fd, "wb") as fp:
                for chunk in chunks:
                    hasher.update(chunk)
                    fp.write(chunk)
                    total += len(chunk)
                fp.flush()
                os.fsync(fp.fileno())
                self.made.add(_mark(os.fstat(fp.fileno())))
            if new and self.exists(rel):
                raise FileExistsError(errno.EEXIST, "name taken")
            self.replace(part, rel)
            if durable:
                self.sync(parent)
        except BaseException:
            with suppress(OSError):       # our own temporary, still reached through the held directory
                os.unlink(part, dir_fd=self.fd)
            raise
        return _WrittenArtifact(hasher.hexdigest(), total)

    def write_json(self, rel: str, payload: Mapping[str, Any]) -> None:
        self.write(rel, [_encode_json(payload)])

    def mkdir(self, rel: str) -> None:
        self.check()
        with suppress(FileExistsError):
            os.mkdir(rel, 0o700, dir_fd=self.fd)
            self.sync(rel.rpartition("/")[0])

    @contextmanager
    def new_folder(self, rel: str) -> Iterator[None]:
        """Make a folder that must not exist yet, for the caller to put its first file into.

        If that fails, the folder goes again, because without the file nobody could ever prove whose it is. It goes only while it is
        still the very folder made here and empty, so this happens now or never: after a restart an empty folder may be anybody's.
        """
        self.check()
        os.mkdir(rel, 0o700, dir_fd=self.fd)
        made, parent = self.open(rel, os.O_RDONLY | os.O_DIRECTORY), rel.rpartition("/")[0]      # held open, so no other folder can get its inode number
        try:
            self.sync(parent)
            yield
        except BaseException:
            with suppress(OSError):       # like a temporary of ours, it is still reached through the held directory
                if os.path.samestat(os.fstat(made), self.lstat(rel)):
                    os.rmdir(rel, dir_fd=self.fd)
                    self.sync(parent)
            raise
        finally:
            os.close(made)

    def replace(self, src: str, dst: str) -> None:
        self.check()
        os.replace(src, dst, src_dir_fd=self.fd, dst_dir_fd=self.fd)

    def unlink(self, rel: str) -> None:
        self.check()
        with suppress(FileNotFoundError):
            os.unlink(rel, dir_fd=self.fd)

    def rmdir(self, rel: str) -> None:
        self.check()
        os.rmdir(rel, dir_fd=self.fd)

    def sync(self, rel: str) -> None:
        """Flush a folder's entries. It writes nothing, so it goes by name; the checks make sure that the name was ours."""
        self.check()
        sync(self.path / rel)
        self.check()


@contextmanager
def _destination_lock(media: _Media):
    with _sanitized_io("preflight"):
        fd = media.open(".lock", os.O_CREAT | os.O_RDWR)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            _fail("BACKUP_IN_PROGRESS", "Another backup operation holds the destination lock.", retryable=True)
        yield
    finally:
        os.close(fd)      # releases the lock


def _assert_not_secret_path(candidate: Path, sources: BackupSources, slot: str) -> None:
    try:
        if stat.S_ISLNK(os.lstat(candidate).st_mode):
            _fail("SECRET_MATERIAL_FORBIDDEN", "Refusing symlinked source path.", "consistent_point", slot=slot)
    except FileNotFoundError:
        pass
    lower = candidate.name.lower()
    if lower in FORBIDDEN_SECRET_NAMES or lower.startswith(".env.") or any(lower.endswith(s) for s in FORBIDDEN_SECRET_SUFFIXES):
        _fail("SECRET_MATERIAL_FORBIDDEN", "Refusing Class C secret key or credential file.", "consistent_point", slot=slot)
    if sources.secretary_dir is not None and _is_inside(candidate, sources.secretary_dir):
        _fail("SECRET_MATERIAL_FORBIDDEN", "Refusing files from Class C secretary directory.", "consistent_point", slot=slot)
    if any(_is_inside(candidate, apns) for apns in sources.apns_key_files):
        _fail("SECRET_MATERIAL_FORBIDDEN", "Refusing Class C APNs private key file.", "consistent_point", slot=slot)


# ─────────────────────── Sanitized Reports ───────────────────────


@dataclass(frozen=True)
class VerifyIssue:
    code: str
    artifact_id: str
    summary: str

    def to_dict(self) -> dict[str, str]:
        return asdict(self)


@dataclass(frozen=True)
class VerifyReport:
    ok: bool
    backup_id: str | None
    state: BackupState | Literal["unknown"]
    verified_at_utc: str
    volume_verified: bool
    files_checked: int
    bytes_checked: int
    error_code: str | None = None
    issues: tuple[VerifyIssue, ...] = ()
    notices: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _fail_verify(
    code: str, artifact_id: str, summary: str, *, verified_at_utc: str,
    backup_id: str | None = None, state: BackupState | Literal["unknown"] = "unknown",
    volume_verified: bool = False, issues: Iterable[VerifyIssue] = (), notices: Iterable[str] = (),
) -> VerifyReport:
    all_issues = (*issues, VerifyIssue(code, artifact_id, summary))
    return VerifyReport(False, backup_id, state, verified_at_utc, volume_verified, 0, 0, all_issues[0].code, all_issues, tuple(notices))


@dataclass(frozen=True)
class BackupReport:
    backup_id: str
    state: BackupState
    destination_fingerprint: str | None
    mode: BackupMode | Literal["unknown"]
    db_scope: DbScope | Literal["unknown"]
    protection_mode: str
    started_at_utc: str
    finished_at_utc: str
    snapshot_at_utc: str | None = None
    schema_version: int | None = None
    manifest_sha256: str | None = None
    artifact_count: int = 0
    stored_bytes: int = 0
    error_code: str | None = None
    error_stage: str | None = None
    error_summary: str | None = None
    error_details: dict[str, Any] = field(default_factory=dict)
    retryable: bool = False
    known_good_backup_id: str | None = None
    known_good_preserved: bool = True
    recovery_required: bool = False
    reconciled_interrupted: tuple[str, ...] = ()
    notices: tuple[str, ...] = ()
    verification: VerifyReport | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _reportable_scope(claimed: Mapping[str, Any]) -> dict[str, Any]:
    """The mode and db_scope that a caller or a state.json names, "unknown" for anything else. Only reports repeat them; they permit nothing."""
    mode, db_scope = claimed.get("mode"), claimed.get("db_scope")
    return {"mode": mode if mode in ("quiet", "online") else "unknown", "db_scope": db_scope if db_scope in ("authoritative", "full") else "unknown"}


def _state_doc(dest_fp: str, backup_id: str, state: BackupState, **extra: Any) -> dict[str, Any]:
    return {
        "backup_format_version": BACKUP_FORMAT_VERSION, "managed_by": MANAGED_BY,
        "destination_fingerprint": dest_fp, "backup_id": backup_id, "state": state, **extra,
    }


def format_report(report: BackupReport | VerifyReport) -> str:
    """Render a concise, human-readable sanitized summary without keys or private paths."""
    if isinstance(report, VerifyReport):
        parts = [
            f"Backup verification: {'VERIFIED' if report.ok else 'FAILED'}",
            f"backup_id={report.backup_id or 'unknown'} state={report.state} "
            f"volume_verified={report.volume_verified} files_checked={report.files_checked} bytes_checked={report.bytes_checked}",
        ]
        if report.error_code:
            parts.append(f"error_code={report.error_code}")
        parts.extend(f"  - [{i.code}] {i.artifact_id}: {i.summary}" for i in report.issues[:20])
        if len(report.issues) > 20:
            parts.append(f"  ... and {len(report.issues) - 20} more issue(s)")
        return "\n".join((*parts, *(f"notice: {n}" for n in report.notices)))

    parts = [
        f"Backup {report.backup_id}: {report.state.upper()}",
        f"mode={report.mode} db_scope={report.db_scope} protection={report.protection_mode} schema_version={report.schema_version}",
    ]
    if report.state == "verified":
        parts.append(
            f"snapshot_at_utc={report.snapshot_at_utc} artifacts={report.artifact_count} "
            f"stored_bytes={report.stored_bytes} manifest_sha256={report.manifest_sha256}"
        )
    else:
        parts.append(
            f"error_code={report.error_code} stage={report.error_stage} "
            f"retryable={report.retryable} recovery_required={report.recovery_required}"
        )
        if report.error_summary:
            parts.append(f"reason: {report.error_summary}")
        if report.known_good_backup_id or not report.known_good_preserved:
            parts.append(f"known_good_backup={report.known_good_backup_id or 'unknown'} preserved={report.known_good_preserved}")
    return "\n".join((*parts, *(f"notice: {n}" for n in report.notices)))


# ─────────────────────── Handfile Byte-for-Byte Stable Read ───────────────────────


@dataclass(frozen=True)
class _PreparedHandfile:
    slot: str
    env_var: str
    versioned: bool
    present: bool
    version: int | None
    required_version: int | None
    raw_bytes: bytes | None


def _marks(text: str) -> tuple[int, ...]:
    """Every version mark in a text, repeats included. handfile.versions gives a set, in which the same mark twice looks like one."""
    return tuple(int(m) for m in handfile.MARK.findall(text))


def _required_versions(snapshot: DatabaseSnapshot) -> dict[str, int]:
    """By slot, the version that the database says the file has reached, all from the snapshot's own transaction."""
    required = {slot: snapshot.memory_export_versions[kind] for slot, kind in MEMORY_EXPORT_KIND_FOR_SLOT.items() if kind in snapshot.memory_export_versions}
    if (marks := snapshot.dictionary_copy_marks) is not None:
        if len(marks) != 1 or marks[0] > snapshot.ledger_max_seq:       # the same judgement as dictionary._version
            _fail("DICTIONARY_COPY_INVALID", "The database's copy of the dictionary has no single valid version mark, so the file cannot be compared with it.",
                  "consistent_point", retryable=True, slot="dictionary", marks_found=len(marks))
        required["dictionary"] = marks[0]
    return required


def _absent_handfiles(slots: Iterable[str]) -> list[str]:
    """What a report says of files that a backup does not hold. Whether one was never made or was removed, a backup cannot know."""
    absent = set(slots)
    names = ",".join(slot for slot, _, _ in HANDFILE_SLOTS if slot in absent)
    return [f"handfiles_not_present={names}: not configured, or no file at its path, when this backup was made. "
            "That is normal for a file never created, and the database records no version of it."] if names else []


def _read_stable_handfile_bytes(path: Path, slot: str) -> tuple[bytes, str]:
    """Read a handfile byte-for-byte (preserving UTF-8 BOM & line endings) with settle check."""
    for _ in range(HANDFILE_STABLE_RETRIES):
        with _source_io("HANDFILE_UNREADABLE", f"Handfile '{slot}' could not be read.", "consistent_point", slot=slot):
            st_a = os.lstat(path)
            if stat.S_ISLNK(st_a.st_mode):
                _fail("SECRET_MATERIAL_FORBIDDEN", f"Refusing symlinked handfile '{slot}'.", "consistent_point", slot=slot)
            if not stat.S_ISREG(st_a.st_mode):
                _fail("HANDFILE_UNREADABLE", f"Handfile '{slot}' is not a regular file.", "consistent_point", slot=slot)
            raw = path.read_bytes()
            st_b = os.lstat(path)
        same = (st_a.st_ino, st_a.st_size, st_a.st_mtime_ns) == (st_b.st_ino, st_b.st_size, st_b.st_mtime_ns)
        if same and not (0 <= time.time() - st_b.st_mtime < handfile.SETTLE):
            if raw.count(0):
                _fail("HANDFILE_UNREADABLE", f"Handfile '{slot}' contains NUL bytes.", "consistent_point", slot=slot)
            try:
                raw.decode("utf-8")
            except UnicodeDecodeError:
                _fail("HANDFILE_UNREADABLE", f"Handfile '{slot}' is not valid complete UTF-8.", "consistent_point", retryable=True, slot=slot)
            return raw, raw.decode("utf-8-sig")
        time.sleep(handfile.SETTLE)
    _fail("HANDFILE_UNREADABLE", f"Handfile '{slot}' did not stabilize during read.", "consistent_point", retryable=True, slot=slot)


def _prepare_handfiles(sources: BackupSources, snapshot: DatabaseSnapshot) -> tuple[_PreparedHandfile, ...]:
    prepared: list[_PreparedHandfile] = []
    required_versions = _required_versions(snapshot)
    for slot, env_var, versioned in HANDFILE_SLOTS:
        hf_path, required = sources.handfiles.get(slot), required_versions.get(slot)
        present = False
        if hf_path is not None:
            try:
                _assert_not_secret_path(hf_path, sources, slot)
                os.lstat(hf_path)
                present = True
            except FileNotFoundError:       # the only error that means absent
                pass
            except OSError as exc:
                _fail("HANDFILE_UNREADABLE", f"Handfile '{slot}' could not be looked up, so it is not known whether it is there.", "consistent_point",
                      retryable=True, cause=exc, slot=slot, where=where(exc))
        if not present:
            if required is not None:
                _fail("REQUIRED_HANDFILE_MISSING", f"Handfile '{slot}' is missing although the database records a version of it.", "consistent_point",
                      slot=slot, expected_min_version=required)
            prepared.append(_PreparedHandfile(slot, env_var, versioned, False, None, None, None))
            continue

        assert hf_path is not None
        raw_bytes, parsed_text = _read_stable_handfile_bytes(hf_path, slot)
        if any(marker in raw_bytes for marker in PRIVATE_KEY_MARKERS):
            _fail("SECRET_MATERIAL_FORBIDDEN", "Detected private key material inside Class A handfile.", "consistent_point", slot=slot)
        file_ver: int | None = None
        if versioned:
            marks = _marks(parsed_text)
            if len(marks) != 1:
                _fail("HANDFILE_INCOMPLETE", f"Versioned handfile '{slot}' lacks a single version mark.", "consistent_point", retryable=True, slot=slot, marks_found=len(marks))
            file_ver = marks[0]
            if required is not None and file_ver < required:
                _fail("HANDFILE_VERSION_REGRESSION", f"Handfile '{slot}' is older than the version the database records.", "consistent_point",
                      retryable=True, slot=slot, file_version=file_ver, db_version=required)
            if slot == "dictionary" and file_ver > snapshot.ledger_max_seq:
                _fail("HANDFILE_VERSION_MISMATCH", "Dictionary version mark exceeds ledger_max_seq.", "consistent_point",
                      slot=slot, file_version=file_ver, ledger_max_seq=snapshot.ledger_max_seq)
        prepared.append(_PreparedHandfile(slot, env_var, versioned, True, file_ver, required, raw_bytes))
    return tuple(prepared)


# ─────────────────────── Provenance, Safe Quarantine & Publication Recovery ───────────────────────


def _read_json(media: _Media, rel: str, stage: str) -> dict[str, Any] | None:
    name = rel.rpartition("/")[2]
    try:
        if not stat.S_ISREG(media.lstat(rel).st_mode):
            _fail("UNSAFE_DESTINATION_ENTRY", f"Destination {name} is not a regular non-symlink file.", stage)
        raw = media.read(rel)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise _classify_os_error(exc, stage) from None
    try:
        return _loads_strict(raw)
    except ValueError as exc:
        _fail("DESTINATION_METADATA_CORRUPTED", f"Destination {name} is unreadable or corrupted.", stage, cause=exc, where=where(exc))


def _read_publish_journal(media: _Media) -> tuple[bool, dict[str, Any] | None]:
    """(whether publish.json exists, its content or None when unreadable). Content is unproven until _is_journal."""
    if not media.exists("publish.json"):
        return False, None
    try:
        return True, _read_json(media, "publish.json", "publish")
    except BackupFailure:
        return True, None


def _read_checksum(media: _Media, run: str) -> str | None:
    """The hash recorded in manifest.sha256, or None unless the file holds exactly one lowercase SHA-256."""
    text = media.read(f"{run}/manifest.sha256").decode("ascii", "replace").strip()
    return text if _is_sha(text) else None


_POINTER_KEYS = frozenset({
    "backup_id", "state", "snapshot_at_utc", "verified_at_utc", "manifest_sha256",
    "schema_version", "mode", "db_scope", "protection_mode", "previous_backup_id",
})
_JOURNAL_KEYS = frozenset({
    "backup_format_version", "managed_by", "destination_fingerprint", "backup_id",
    "manifest_sha256", "new_current", "previous_current", "started_at_utc",
})


def _is_pointer(doc: Any) -> bool:
    """Whether doc is a complete current.json record of this tool. Anything else is not ours to replace."""
    return (
        isinstance(doc, dict) and doc.keys() == _POINTER_KEYS
        and _is_id(doc["backup_id"]) and doc["state"] == "verified" and _is_sha(doc["manifest_sha256"])
        and _is_utc(doc["snapshot_at_utc"]) and _is_utc(doc["verified_at_utc"])
        and _is_count(doc["schema_version"]) and doc["schema_version"] in SUPPORTED_SCHEMA_VERSIONS
        and doc["mode"] in ("quiet", "online") and doc["db_scope"] in ("authoritative", "full")
        and doc["protection_mode"] == SUPPORTED_PROTECTION_MODE
        and (doc["previous_backup_id"] is None or (_is_id(doc["previous_backup_id"]) and doc["previous_backup_id"] != doc["backup_id"]))
    )


def _may_follow(backup_id: str, head: Mapping[str, Any] | None) -> bool:
    """Whether a backup of this ID may replace this head: it is neither the head itself nor the one that the head replaced.

    The head names that one for as long as it is the head, even if its folder was moved away since. Asked before a run begins and again
    of every journal, so that no publication is begun whose journal recovery would refuse.
    """
    return head is None or backup_id not in (head["backup_id"], head["previous_backup_id"])


def _is_journal(doc: Any, dest_fp: str) -> bool:
    """Whether every identifier in publish.json agrees with every other one: one new run, and one different old head or none."""
    if not (
        isinstance(doc, dict) and doc.keys() == _JOURNAL_KEYS
        and doc["managed_by"] == MANAGED_BY and doc["backup_format_version"] == BACKUP_FORMAT_VERSION
        and doc["destination_fingerprint"] == dest_fp and _is_utc(doc["started_at_utc"])
    ):
        return False
    new, prev = doc["new_current"], doc["previous_current"]
    if not _is_pointer(new) or (new["backup_id"], new["manifest_sha256"]) != (doc["backup_id"], doc["manifest_sha256"]):
        return False
    if prev is None:
        return new["previous_backup_id"] is None
    return (
        _is_pointer(prev) and new["previous_backup_id"] == prev["backup_id"] and _may_follow(new["backup_id"], prev)
        and prev["manifest_sha256"] != new["manifest_sha256"]
    )


def _load_current(media: _Media, stage: str = "preflight") -> dict[str, Any] | None:
    """current.json, or None when absent. Content this tool did not write is refused, never treated as absent."""
    doc = _read_json(media, "current.json", stage)
    if doc is not None and not _is_pointer(doc):
        _fail("CURRENT_POINTER_UNTRUSTED", "current.json is not a backup pointer written by this tool; it was left unchanged.", stage)
    return doc


def _state_problem(doc: Mapping[str, Any] | None, run_id: str, states: Iterable[str], dest_fp: str | None = None) -> tuple[str, str] | None:
    """(code, what is wrong) unless doc is this tool's state.json of exactly this run in one of these states.

    dest_fp: also written at this destination, which whoever moves, removes or overwrites something has to ask. The fingerprint is that
    of the path, so reading does without it: a medium that is mounted elsewhere still verifies.
    """
    if doc is None:
        return "STATE_MISSING", "Backup state metadata is missing."
    if not _is_id(run_id) or [doc.get(k) for k in ("managed_by", "backup_format_version", "backup_id")] != [MANAGED_BY, BACKUP_FORMAT_VERSION, run_id]:
        return "STATE_CORRUPTED", "state.json is not this tool's record of this run."
    if dest_fp is not None and doc.get("destination_fingerprint") != dest_fp:
        return "STATE_CORRUPTED", "state.json was written for another destination."
    if doc.get("state") not in (states := tuple(states)):
        return "INVALID_BACKUP_STATE", f"The state in state.json is not '{states[0]}'."
    return None


def _prove_state(media: _Media, run: str, states: Iterable[str], stage: str, dest_fp: str | None = None) -> dict[str, Any]:
    doc = _read_json(media, f"{run}/state.json", stage)
    if problem := _state_problem(doc, run.rpartition("/")[2], states, dest_fp):
        _fail("BACKUP_IDENTITY_MISMATCH", f"Backup run on media is not provably this tool's: {problem[1]}", stage)
    assert doc is not None
    return doc


def _replace_state(media: _Media, run: str, states: Iterable[str], at: str, state: BackupState, /, **extra: Any) -> None:
    """Write state.json anew, over nothing but this run's own."""
    _prove_state(media, run, states, at, media.fp)
    media.write_json(f"{run}/state.json", _state_doc(media.fp, run.rpartition("/")[2], state, **extra))


def _has_report(media: _Media, run: str, kind: str, state: Mapping[str, Any], stage: str) -> bool:
    """Whether the run's report of this kind is there. Any file of its name that state.json does not record is somebody else's, and refused."""
    rel = f"{run}/{kind}.json"
    try:
        mode = media.lstat(rel).st_mode
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(mode) or media.hash(rel).sha256 != state.get(f"{kind}_sha256"):
        _fail("BACKUP_IDENTITY_MISMATCH", f"{kind}.json is not the report that this run's state.json records; it was left unchanged.", stage)
    return True


def _file_report(
    media: _Media, run: str, kind: str, report: BackupReport | VerifyReport, states: Iterable[str], at: str, state: BackupState, /, **extra: Any,
) -> None:
    """Record a report in state.json together with the run's new state, then write it. Safe to repeat after a cut anywhere: a report that
    is there already was filed by an earlier attempt and stays as it is."""
    if _has_report(media, run, kind, _prove_state(media, run, states, at, media.fp), at):
        media.sync(run)       # that attempt may have been cut before this
        return
    raw = _encode_json(report.to_dict())
    _replace_state(media, run, states, at, state, **extra, **{f"{kind}_sha256": hashlib.sha256(raw).hexdigest()})
    media.write(f"{run}/{kind}.json", [raw], new=True)


def _prove_run_identity(media: _Media, run: str, pointer: Mapping[str, Any], states: Iterable[str], stage: str) -> None:
    """Prove, read-only, that run is exactly the one a pointer names. Says nothing about its payload."""

    def refuse(part: str) -> NoReturn:
        _fail("BACKUP_IDENTITY_MISMATCH", f"Backup run on media does not match its reference ({part}).", stage)

    try:
        for rel, is_kind in ((run, stat.S_ISDIR), (f"{run}/manifest.json", stat.S_ISREG), (f"{run}/manifest.sha256", stat.S_ISREG)):
            if not is_kind(media.lstat(rel).st_mode):
                refuse("entry type")
        raw, recorded = media.read(f"{run}/manifest.json"), _read_checksum(media, run)
        manifest = _loads_strict(raw)
    except (FileNotFoundError, ValueError):
        refuse("manifest missing or unreadable")
    except OSError as exc:
        raise _classify_os_error(exc, stage) from None
    if not hashlib.sha256(raw).hexdigest() == recorded == pointer["manifest_sha256"]:
        refuse("manifest hash")
    state = _prove_state(media, run, states, stage)
    if state["state"] == "verified" and any(state.get(k) != pointer[k] for k in ("manifest_sha256", "verified_at_utc", "schema_version")):
        refuse("state details")
    point = manifest.get("consistent_point")
    if not isinstance(point, dict) or (
        [manifest.get(k) for k in ("backup_id", "mode", "db_scope")] + [point.get(k) for k in ("snapshot_at_utc", "schema_version")]
        != [pointer[k] for k in ("backup_id", "mode", "db_scope", "snapshot_at_utc", "schema_version")]
    ):
        refuse("manifest details")


def _manifest_files(media: _Media, run: str) -> dict[str, _WrittenArtifact] | None:
    """The payload files that the run's manifest lists, with their content. None if there is no manifest.

    Empty if it cannot vouch for anything: it is damaged or another run's, or only its checksum is left.
    """
    try:
        raw = media.read(f"{run}/manifest.json")
    except FileNotFoundError:
        return {} if media.exists(f"{run}/manifest.sha256") else None
    try:
        doc = _loads_strict(raw)
        if doc["backup_id"] != run.rpartition("/")[2] or (
            media.exists(f"{run}/manifest.sha256") and _read_checksum(media, run) != hashlib.sha256(raw).hexdigest()       # written after the manifest
        ):
            return {}
        return {f"{run}/{a['relative_path']}": _WrittenArtifact(a["stored_sha256"], a["stored_bytes"]) for a in doc["artifacts"]}
    except (KeyError, TypeError, ValueError):
        return {}


@dataclass(frozen=True)
class _ManagedRun:
    state: dict[str, Any]
    payload: list[tuple[str, int]]                # everything in payload/, each folder after its content, itself last
    listed: dict[str, _WrittenArtifact] | None    # see _manifest_files

    @property
    def files(self) -> list[tuple[str, int]]:
        """What holds bytes, or leads to some. A folder holds none, and rmdir takes only an empty one."""
        return [(rel, mode) for rel, mode in self.payload if not stat.S_ISDIR(mode)]

    @property
    def is_contradicted(self) -> bool:
        """Whether something in payload/ certainly is not the run's. Asked after a restart, and by names alone, because a listing asks it too."""
        return any(not stat.S_ISREG(mode) or (self.listed is not None and rel not in self.listed) for rel, mode in self.files)


def _prove_managed_run(media: _Media, run: str, states: Iterable[str]) -> _ManagedRun:
    """Prove that a run was made here and that nothing foreign lies beside its payload. Whose the payload is, _owns_payload says."""
    state = _prove_state(media, run, states, "preflight", media.fp)
    payload: list[tuple[str, int]] = []
    for name, mode in media.children(run).items():
        if name == "payload" and stat.S_ISDIR(mode):
            payload = [*media.walk(f"{run}/payload"), (f"{run}/payload", mode)]
        elif name == "verify_report.json":
            _has_report(media, run, "verify_report", state, "preflight")
        elif not stat.S_ISREG(mode) or (name not in _ALLOWED_RUN_TOP_FILES and not name.startswith(".tmp-")):
            _fail("BACKUP_IDENTITY_MISMATCH", "Backup run on media holds a foreign top-level entry.")
    return _ManagedRun(state, payload, _manifest_files(media, run))


def _owns_payload(media: _Media, found: _ManagedRun) -> bool:
    """The one rule for whose a payload is: this process wrote each file of it, or the file is exactly what the run's own manifest lists."""

    def is_own(rel: str) -> bool:
        with suppress(OSError):       # what cannot be read is not proven
            return _mark(media.lstat(rel)) in media.made or (found.listed is not None and rel in found.listed and media.hash(rel) == found.listed[rel])
        return False

    return all(stat.S_ISREG(mode) and is_own(rel) for rel, mode in found.files)


def _quarantine_run(media: _Media, run: str, report: BackupReport, *, states: Iterable[str], may_remove: bool) -> BackupReport:
    """The one way into failed/. Returns the report as filed there. Whatever it refuses or cannot finish is raised, and is safe to repeat.

    The payload is removed first only if the caller may do without it and all of it is the run's own. Otherwise it goes along, whole.
    """
    failed = f"failed/{report.backup_id}"
    found = _prove_managed_run(media, run, states)
    media.bucket("failed", create=True)
    if media.exists(failed):
        _fail("QUARANTINE_CONFLICT", "failed/ already has an entry of this name; nothing was moved.", "recover")
    if not found.files or (may_remove and _owns_payload(media, found)):       # without a file there is nothing to keep
        for rel, mode in found.payload:
            (media.rmdir if stat.S_ISDIR(mode) else media.unlink)(rel)
    media.replace(run, failed)
    media.sync("failed")
    media.sync(run.rpartition("/")[0])
    return _mark_failed(media, failed, report)


def _mark_failed(media: _Media, failed: str, report: BackupReport) -> BackupReport:
    if media.exists(f"{failed}/payload"):
        report = replace(report, notices=(*report.notices, PAYLOAD_KEPT))
    _file_report(media, failed, "failure_report", report, ("writing", "verified", "failed"), "recover", "failed",
                 failed_at_utc=report.finished_at_utc, error_code=report.error_code, error_stage=report.error_stage)
    return report


@dataclass(frozen=True)
class _HeadCheck:
    """One look at the backup that should be the current one: what reading it completely found, and after that what current.json says."""

    expected: dict[str, Any] | None      # None: there should be no current.json
    report: VerifyReport | None          # None: there was nothing to read, or the caller did without
    current: Any                         # the pointer, None when absent, or the failure to read it as one, which equals neither

    @property
    def in_place(self) -> bool:
        return self.current == self.expected

    @property
    def whole(self) -> bool:
        """Nothing is known against it. Without a head there was nothing to lose."""
        return self.report is None or self.report.ok

    @property
    def is_other_copy(self) -> bool:
        """There is a whole backup and current.json leads to it. Only then may the payload of a complete run go."""
        return self.in_place and self.report is not None and self.report.ok

    @property
    def facts(self) -> dict[str, Any]:
        return {"known_good_backup_id": self.expected["backup_id"] if self.expected and self.whole else None, "known_good_preserved": self.in_place and self.whole}


def _check_head(media: _Media, expected: dict[str, Any] | None, read_head: Callable[[dict[str, Any]], VerifyReport] | None) -> _HeadCheck:
    """Asked before a publication is reported, before a payload goes because another backup is good, and before a journal goes."""
    report = read_head(expected) if expected is not None and read_head is not None else None
    try:
        return _HeadCheck(expected, report, _load_current(media, "publish"))
    except BackupFailure as exc:
        return _HeadCheck(expected, report, exc)


def _withdraw(
    media: _Media, run: str, report: BackupReport, previous: dict[str, Any] | None, read_head: Callable[[dict[str, Any]], VerifyReport],
    *, partial_write: bool = False,
) -> tuple[bool, BackupReport]:
    """Take a run that was never published out of writing/, right after its failure or after a restart. (whether failed/ has it, its report)

    partial_write: the process that wrote it is still here and knows that it never came to its manifest, so it needs no other copy.
    Any other run may be the only whole copy. The previous head is read only if a manifest is there, without which nothing is removed.
    """
    try:
        ask_head = not partial_write and media.exists(f"{run}/manifest.json")
        head = _check_head(media, previous, read_head if ask_head else None)
        report = replace(report, **head.facts, notices=(*report.notices, NOT_REREAD) if previous and not ask_head else report.notices)
        return True, _quarantine_run(media, run, report, states=("writing",), may_remove=partial_write or head.is_other_copy)
    except (OSError, BackupFailure):
        with suppress(OSError):
            if not media.exists(run):       # its folder went again with the first file it never got, or it moved but its report could not follow
                return False, report
    return False, replace(report, notices=(*report.notices, RUN_LEFT))


def _reconcile_interrupted_locked(media: _Media, contract: InventoryContract, *, clock: Callable[[], datetime] | None = None) -> tuple[str, ...]:
    """Quarantine proven orphaned writing/* runs; fail closed and retain any foreign/symlinked entry."""
    if not media.bucket("writing"):
        return ()
    proven: dict[str, dict[str, Any]] = {}
    entries = media.children("writing")
    for name in entries:
        with suppress(OSError, BackupFailure):
            if not (found := _prove_managed_run(media, f"writing/{name}", ("writing",))).is_contradicted:
                proven[name] = found.state
    if foreign := len(entries) - len(proven):
        _fail("FOREIGN_WRITING_ENTRY", "Found foreign, unproven, or symlinked entry in writing/; refusing to modify or delete it.", unknown_entries=foreign)

    current = _load_current(media)
    read_once = cache(lambda: _verify_head(media, current, contract=contract, clock=clock))       # however many runs there are
    for name, state in proven.items():
        now_utc, started, stage = _format_utc(_now_utc(clock)), state.get("started_at_utc"), state.get("stage")
        orphan_report = BackupReport(
            name, "failed", media.fp, **_reportable_scope(state), protection_mode=SUPPORTED_PROTECTION_MODE,
            started_at_utc=_format_utc(_parse_utc(started)) if _is_utc(started) else now_utc, finished_at_utc=now_utc,
            error_code="INTERRUPTED", error_stage=stage if stage in _RUN_STAGES else "unknown",
            error_summary="Previous backup run was interrupted while in writing state and quarantined.",
            retryable=True, known_good_preserved=False,
        )
        if not _withdraw(media, f"writing/{name}", orphan_report, current, lambda _: read_once())[0]:
            _fail("QUARANTINE_CONFLICT", "Unable to quarantine interrupted run without overwriting existing entries.")
    return tuple(proven)


@_sanitized_io("reconcile")
def reconcile_interrupted(
    destination: str | Path, *, inventory_doc: Path = DEFAULT_INVENTORY_DOC, repo_root: Path = ROOT,
    media_probe: Callable[[Path], bool] | None = None,
) -> tuple[str, ...]:
    """Quarantine proven orphaned writing/* runs into failed/* while holding the destination lock."""
    dest, _ = validate_destination(destination, repo_root=repo_root, media_probe=media_probe)
    contract = load_inventory_contract(inventory_doc)
    with _Media(dest) as media, _destination_lock(media):
        if _read_publish_journal(media)[0]:
            _fail("PUBLICATION_AMBIGUOUS", "Interrupted publication journal exists; run recover_publication first.")
        return _reconcile_interrupted_locked(media, contract)


@_sanitized_io("inspect")
def inspect_destination(
    destination: str | Path, *, repo_root: Path = ROOT, media_probe: Callable[[Path], bool] | None = None
) -> dict[str, Any]:
    """A sanitized list of what the small records at the destination say: the head, a pending publication, and the runs by folder.

    No payload is read, so a run under "verified" is one that was published as verified, not one that is whole today. Only verify_backup says that.
    """
    dest, _ = validate_destination(destination, repo_root=repo_root, media_probe=media_probe)
    with _Media(dest) as media:
        pub_exists, pub_doc = _read_publish_journal(media)
        if not _is_journal(pub_doc, media.fp):
            pub_doc = None
        try:
            current, head_status = _load_current(media), "ok"
        except BackupFailure:
            current, head_status = None, "untrusted"

        def _is_run(bucket: str, name: str) -> bool:
            """Whose run this is and in which state, from its small records alone."""
            run, states = f"{bucket}/{name}", ("verified",) if bucket == "verified" else ("writing", "verified", "failed")
            try:
                if bucket == "writing":
                    pending = pub_doc is not None and pub_doc["backup_id"] == name
                    return not _prove_managed_run(media, run, ("writing", "verified") if pending else ("writing",)).is_contradicted
                state = _prove_state(media, run, states, "inspect")
                return bucket == "failed" or (
                    _read_checksum(media, run) == state.get("manifest_sha256") and media.exists(f"{run}/manifest.json") and media.exists(f"{run}/payload"))
            except (OSError, BackupFailure):
                return False

        def _scan(bucket: str) -> tuple[list[str], int]:
            """(the runs of this tool, how many entries are something else)"""
            try:
                entries = media.children(bucket)
            except FileNotFoundError:
                return [], 0
            except OSError as exc:
                if exc.errno not in (errno.ELOOP, errno.ENOTDIR):
                    raise
                return [], 1
            names = [name for name, mode in entries.items() if stat.S_ISDIR(mode) and _is_id(name) and _is_run(bucket, name)]
            return names, len(entries) - len(names)

        (verified_ids, unknown_verified), (writing_ids, unknown_writing), (failed_ids, unknown_failed) = map(_scan, ("verified", "writing", "failed"))
        pub_summary = None
        if pub_exists:
            pub_summary = {"corrupted": True} if pub_doc is None else {
                "backup_id": pub_doc["backup_id"],
                "previous_backup_id": pub_doc["new_current"]["previous_backup_id"],
                "manifest_sha256": pub_doc["manifest_sha256"],
                "started_at_utc": pub_doc["started_at_utc"],
            }
        overview = {
            "destination_fingerprint": media.fp, "head_status": "ambiguous" if pub_exists else head_status,
            "recovery_required": pub_exists, "publication_pending": pub_summary, "current": current,
            "verified": verified_ids, "writing": writing_ids, "failed": failed_ids,
            "unknown_verified_entries": unknown_verified, "unknown_writing_entries": unknown_writing, "unknown_failed_entries": unknown_failed,
            "failed_with_payload": [name for name in failed_ids if media.exists(f"failed/{name}/payload")],
        }
        media.check()
        return overview


@dataclass(frozen=True)
class _Publication:
    """One promotion: the head it makes, the head it replaces, and the folder its run is in. publish.json records the first two."""

    new: dict[str, Any]
    previous: dict[str, Any] | None
    started_at_utc: str
    bucket: str = "writing"

    @property
    def run(self) -> str:
        return f"{self.bucket}/{self.new['backup_id']}"

    def journal(self, dest_fp: str) -> dict[str, Any]:
        return {
            "backup_format_version": BACKUP_FORMAT_VERSION, "managed_by": MANAGED_BY,
            "destination_fingerprint": dest_fp, "backup_id": self.new["backup_id"], "manifest_sha256": self.new["manifest_sha256"],
            "new_current": self.new, "previous_current": self.previous, "started_at_utc": self.started_at_utc,
        }


def _require_verified(report: VerifyReport, summary: str) -> None:
    if not report.ok:
        _fail(report.error_code or "VERIFICATION_FAILED", summary, "verify", retryable=True,
              issues=[i.to_dict() for i in report.issues[:20]], issue_count=len(report.issues))


def _roll_forward(
    media: _Media, pub: _Publication, checked: VerifyReport, read_head: Callable[[dict[str, Any]], VerifyReport],
    emit: Callable[[str, str], None] = lambda *_: None,
) -> VerifyReport:
    """Finish a journaled promotion from wherever its run is: file its report, move it, switch the head, read it back, then drop the journal.

    The read-back comes last, so whatever changed after the first verification fails here, while the journal is still there. It asks
    what default verification will ask, of current.json too, so that a success reported here is one that verification repeats.
    """
    final, verified_at = f"verified/{pub.new['backup_id']}", pub.new["verified_at_utc"]
    _file_report(media, pub.run, "verify_report", replace(checked, state="verified", verified_at_utc=verified_at), ("writing", "verified"), "publish", "verified",
                 started_at_utc=pub.started_at_utc, verified_at_utc=verified_at, manifest_sha256=pub.new["manifest_sha256"], schema_version=pub.new["schema_version"])
    if pub.bucket == "writing":
        media.bucket("verified", create=True)
        media.replace(pub.run, final)
        media.sync("verified")
        media.sync("writing")
    emit("after_promote_move", final)
    emit("before_current_replace", final)
    if _load_current(media, "publish") not in (pub.previous, pub.new):
        _fail("CURRENT_POINTER_MISMATCH", "current.json changed during the backup; it was left unchanged.", "publish")
    media.write("current.json", [_encode_json(pub.new)], durable=False)
    emit("after_current_replace", final)
    media.sync("")
    head = _check_head(media, pub.new, read_head)
    assert head.report is not None
    _require_verified(head.report, "The promoted backup failed when it was read back; it is not the current backup.")
    if not head.in_place:
        _fail("CURRENT_POINTER_MISMATCH", "current.json no longer names the backup that was just read back; it was left unchanged.", "publish")
    media.unlink("publish.json")
    media.sync("")
    return head.report


def _restore_current_head(media: _Media, pub: _Publication, current: Any) -> None:
    """Durably point current.json, as just read, back at the previous head. Only the new head is ever replaced; any other content stays."""
    if current == pub.new and pub.previous is not None:
        media.write_json("current.json", pub.previous)
    elif current == pub.new:
        media.unlink("current.json")
    media.sync("")


def _roll_back(
    media: _Media, pub: _Publication, read_head: Callable[[dict[str, Any]], VerifyReport], report: Callable[[_HeadCheck], BackupReport],
    *, switched: bool = True,
) -> tuple[_HeadCheck, BackupReport | BackupFailure]:
    """Undo a journaled promotion, live or after a restart: the previous head back, confirmed, the run to failed/, then the journal.

    Returns what is known of the previous head, and the report as filed or why the run and its journal had to stay.
    switched: this publication may have replaced current.json, so content that is neither head contradicts the journal, which stays with both
    heads for whoever resolves it. Only the publishing process itself can know that it had not: then that content was never its own.
    """
    head = _check_head(media, pub.previous, read_head)
    try:
        if head.whole:       # never lead back to a backup that is not
            _restore_current_head(media, pub, head.current)
            if head.current == pub.new:       # it was changed just now, so what it leads to is read again before the other copy may go
                switched, head = True, _check_head(media, pub.previous, read_head)
        if not head.whole:
            _fail("PREVIOUS_HEAD_UNVERIFIABLE", "The previous backup failed verification, so the interrupted run was not removed. Try complete instead.", "recover",
                  previous_backup_id=pub.new["previous_backup_id"], error_code=head.report.error_code if head.report else None)
        if switched and not head.in_place:
            _fail("CURRENT_POINTER_MISMATCH", "current.json does not read back as the previous head, which publish.json records; the interrupted run was not removed.", "recover")
        if pub.bucket == "failed":       # an earlier rollback got this far; a report that it filed stays
            filed = _mark_failed(media, pub.run, report(head))
        else:
            filed = _quarantine_run(media, pub.run, report(head), states=("writing", "verified"), may_remove=head.is_other_copy)
        media.unlink("publish.json")
        media.sync("")
        return head, filed
    except (OSError, BackupFailure) as exc:
        return head, _as_failure(exc, "recover")


def _prove_publication(media: _Media) -> _Publication:
    """Read-only. One contradiction anywhere refuses recovery, because acting on it could destroy the good copy."""
    doc = _read_publish_journal(media)[1]
    if not _is_journal(doc, media.fp):
        _fail("PUBLICATION_JOURNAL_CORRUPTED", "Publication journal is damaged or contradicts itself; nothing was changed.", "recover")
    assert doc is not None
    new, previous = doc["new_current"], doc["previous_current"]

    head = _load_current(media, "recover")
    if head not in (previous, new):
        _fail("CURRENT_POINTER_MISMATCH", "current.json is neither the old nor the new head of this publication, both of which publish.json records; nothing was changed.", "recover")

    states = {"verified": ("verified",), "writing": ("writing", "verified"), "failed": ("writing", "verified", "failed")}      # failed: an earlier rollback got this far
    found = [bucket for bucket in states if media.bucket(bucket) and media.exists(f"{bucket}/{new['backup_id']}")]
    if len(found) != 1 or (head == new and found[0] != "verified"):
        _fail("PUBLICATION_AMBIGUOUS", "The interrupted run is missing, duplicated, or not where the head says; nothing was changed.", "recover")
    pub = _Publication(new, previous, doc["started_at_utc"], found[0])
    _prove_run_identity(media, pub.run, new, states[pub.bucket], "recover")

    if pub.bucket != "failed":       # both ways out move the run, and one of them removes its payload
        try:
            contradicted = _prove_managed_run(media, pub.run, states[pub.bucket]).is_contradicted
        except (OSError, BackupFailure):
            contradicted = True
        if contradicted:
            _fail("QUARANTINE_CONFLICT", "The interrupted run holds entries it did not write; nothing was changed.", "recover")

    if previous is not None:
        _prove_run_identity(media, f"verified/{previous['backup_id']}", previous, ("verified",), "recover")
    return pub


@_sanitized_io("recover")
def recover_publication(
    destination: str | Path, *, action: RecoveryAction = "rollback",
    protection: ProtectionConfig | None = None, inventory_doc: Path = DEFAULT_INVENTORY_DOC,
    repo_root: Path = ROOT, media_probe: Callable[[Path], bool] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Explicitly finish or undo an interrupted publication. All proof comes first; only then is anything changed."""
    if action not in ("rollback", "complete"):
        _fail("INVALID_RECOVERY_ACTION", "The recovery action must be rollback or complete.", "recover")
    dest, _ = validate_destination(destination, repo_root=repo_root, media_probe=media_probe)
    contract = load_inventory_contract(inventory_doc)
    with _Media(dest) as media:
        if protection is not None:
            _verify_volume_protection(protection, media, "recover")
        with _destination_lock(media):
            if not _read_publish_journal(media)[0]:
                head = _load_current(media, "recover")
                return {"ok": True, "status": "no_pending_publication", "action": action,
                        "active_backup_id": head["backup_id"] if head else None, "recovery_required": False}
            pub = _prove_publication(media)
            run_id, prev_id = pub.new["backup_id"], pub.previous["backup_id"] if pub.previous else None

            read_head = partial(_verify_head, media, contract=contract, protection=protection, clock=clock)

            if action == "complete":
                if pub.bucket == "failed":
                    _fail("PUBLICATION_CANNOT_COMPLETE", "The interrupted run was already rolled back; use rollback to finish that.", "recover")
                vrep = _verify_backup_dir(media, pub.run, contract=contract, protection=protection, states=("writing", "verified"), clock=clock)
                if not vrep.ok:
                    _fail("PUBLICATION_CANNOT_COMPLETE", "The interrupted backup failed verification; refusing to complete.", "recover", error_code=vrep.error_code)
                _roll_forward(media, pub, vrep, read_head)
                return {"ok": True, "status": "completed", "action": "complete", "active_backup_id": run_id, "recovery_required": False}

            undone = _roll_back(media, pub, read_head, lambda head: BackupReport(
                run_id, "failed", media.fp, pub.new["mode"], pub.new["db_scope"], SUPPORTED_PROTECTION_MODE,
                pub.started_at_utc, _format_utc(_now_utc(clock)),
                error_code="INTERRUPTED_PUBLICATION", error_stage="publish",
                error_summary="Interrupted publication was rolled back to the previous valid head.",
                retryable=True, **head.facts,
            ))[1]
            if isinstance(undone, BackupFailure):
                raise undone
            return {"ok": True, "status": "rolled_back", "action": "rollback", "rolled_back_backup_id": run_id, "active_backup_id": prev_id,
                    "payload_kept": media.exists(f"failed/{run_id}/payload"), "recovery_required": False}


# ─────────────────────── L1 + L2 Verification ───────────────────────


_INVENTORY_FIELDS = frozenset({
    "tables_included", "tables_class_a", "tables_class_b_excluded", "tables_class_d_excluded",
    "ddl_views_noted", "ddl_guards", "db_dump", "blobs", "batches", "handfiles",
})
_POINT_COUNTS = frozenset({
    "schema_version", "ledger_max_seq", "ledger_record_count", "tombstones_count", "erase_scopes_count",
    "erased_blobs_count", "synonyms_count", "sources_count", "blobs_count", "batches_count",
})
_POINT_FIELDS = _POINT_COUNTS | {
    "snapshot_at_utc", "applied_migrations", "latest_erase_seq", "sources_cursors_digest",
    "auth_baseline", "destination_revalidation_required", "pending_queues",
}
_AUTH_COUNTS = frozenset({"devices_count", "revoked_devices_count", "tokens_count", "revoked_tokens_count", "tool_access_count"})
_PENDING_COUNTS = frozenset({"erase_files", "diary_days", "errand_folders", "screenpipe_ranges", "tmp_batch_marks"})
_MISSING_ARTIFACT = {"db": "L1_DB_DUMP_MISSING", "blob": "L1_BLOB_MISSING", "batch": "L1_BATCH_MISSING", "handfile": "L1_HANDFILE_MISSING"}


def _batch_rewrite_problem(raw: bytes, object_key: str, received: int, required: int) -> str | None:
    """Why a stored copy cannot be a batch rewritten by an erase, as far as that shows without the ledger; None when it can be.

    Which lines may survive was decided at creation (check_batches), and the manifest's hash holds the copy to those bytes. This
    repeats what the copy itself can show: a format ingest accepts, fewer lines than received, and no fewer than required.
    """
    try:
        lines = _open_batch(raw, object_key)[1]
    except ValueError as exc:
        return str(exc)
    if len(lines) >= received:
        return "content changed although no line was removed"
    if len(lines) < required:
        return "lines the ledger still requires are gone"
    return None


def _check_manifest(manifest: dict[str, Any], contract: InventoryContract, err: Callable[[str, str, str], None]) -> dict[str, dict[str, Any]]:
    """L1: every section is explicit, and inventory and artifact list name exactly the same files.

    Returns the artifacts whose metadata agrees, by id, with paths derived from the inventory rather than trusted.
    Raises KeyError/TypeError/ValueError/AttributeError on structure it cannot interpret.
    """
    point, inv = manifest.get("consistent_point"), manifest.get("inventory")
    explicit = True
    for name, section, fields in (("consistent_point", point, _POINT_FIELDS), ("inventory", inv, _INVENTORY_FIELDS)):
        absent = fields - section.keys() if isinstance(section, dict) else fields
        if absent:
            explicit = False
            err("L1_INVENTORY_FIELD_MISSING", "manifest.json", f"Manifest {name} lacks required field(s): {', '.join(sorted(absent))}.")
    if not explicit:
        return {}

    try:
        _parse_utc(point["snapshot_at_utc"], "snapshot_at_utc")
    except BackupFailure as exc:
        err(exc.code, "manifest.json", exc.summary)
    mode, db_scope = manifest["mode"], manifest["db_scope"]
    if mode not in ("quiet", "online") or db_scope not in ("authoritative", "full"):
        raise ValueError("mode or scope")
    try:
        required = _required_inventory(contract, point["schema_version"], db_scope)
    except BackupFailure as exc:       # nothing below means anything for a version that the inventory does not cover
        err(exc.code, "manifest.json", exc.summary)
        return {}
    schema_ver, applied, erase_seq = point["schema_version"], point["applied_migrations"], point["latest_erase_seq"]
    auth, pending = point["auth_baseline"], point["pending_queues"]
    if not (
        all(_is_count(point[k]) for k in _POINT_COUNTS)
        and all(_is_count(v) for v in applied) and applied == sorted(set(applied)) and applied[-1:] == [schema_ver]
        and (erase_seq is None or (_is_count(erase_seq) and erase_seq <= point["ledger_max_seq"]))
        and _is_sha(point["sources_cursors_digest"])
        and auth.keys() == required.auth_counts and all(_is_count(v) for v in auth.values())
        and pending.keys() == _PENDING_COUNTS and all(_is_count(v) for v in pending.values())
        and point["ledger_record_count"] <= point["ledger_max_seq"]
        and auth["revoked_devices_count"] <= auth["devices_count"] and auth["revoked_tokens_count"] <= auth["tokens_count"]
    ):
        raise ValueError("consistent point")
    if pending["erase_files"] or (mode == "quiet" and any(pending[k] for k in ("diary_days", "errand_folders", "tmp_batch_marks"))):
        err("PENDING_QUEUE_NOT_CLEAN", "manifest.json", "Manifest records unfinished erase work at the consistent point.")
    if point["synonyms_count"] < len(contract.synonym_seeds):
        err("MISSING_SYNONYM_SEEDS", "manifest.json", "Manifest records fewer synonyms than migration 001 alone writes.")

    included, class_a, class_b, class_d = set(inv["tables_included"]), set(required.class_a_tables), set(required.class_b_tables), set(required.class_d_tables)
    if class_a - included:
        err("L1_MISSING_CLASS_A_TABLE", "manifest.json", f"Manifest omits {len(class_a - included)} Class A table(s).")
    if included & class_d:
        err("L1_CLASS_D_TABLE_INCLUDED", "manifest.json", "Manifest includes transient Class D table(s).")
    if included - (class_a | class_b | class_d):
        err("L1_UNKNOWN_TABLE_INCLUDED", "manifest.json", "Manifest includes unclassified table(s).")
    if (
        inv["tables_included"] != list(required.tables_to_backup) or inv["tables_class_a"] != list(required.class_a_tables)
        or inv["tables_class_b_excluded"] != (list(required.class_b_tables) if db_scope == "authoritative" else [])
        or inv["tables_class_d_excluded"] != list(required.class_d_tables)
    ):
        err("L1_TABLE_SCOPE_MISMATCH", "manifest.json", "Manifest table lists disagree with the inventory for this scope.")
    if (inv["ddl_views_noted"], inv["ddl_guards"]) != (list(required.ddl_views_noted), list(required.ddl_guards)):
        err("L1_AUTHORIZATION_DDL_MISMATCH", "manifest.json", "Manifest does not list exactly the views, functions and triggers that enforce the decisions at this version.")
    if point["destination_revalidation_required"] is not required.destination_revalidation_required:
        err("L1_MISSING_REVALIDATION_FLAG", "manifest.json", "destination_revalidation_required must be set exactly when this version declares destinations.")
    db_dump = inv["db_dump"]
    if (
        not isinstance(db_dump, dict) or db_dump.get("dump_strategy") != DUMP_STRATEGY
        or db_dump.get("schema_included") is not True
        or db_dump.get("tables_data_included") != list(required.tables_to_backup)
        or db_dump.get("tables_data_excluded") != list(required.tables_data_excluded)
    ):
        err("L1_INVALID_DB_DUMP_PLAN", "db:snapshot", "Manifest db_dump plan is missing or disagrees with inventory.")

    # What must exist, derived from the inventory: id → (category, path, sha256, bytes); the dump's own hash is only in its artifact.
    want: dict[str, tuple[str, str, str | None, int | None]] = {"db:snapshot": ("db", DB_RELPATH, None, None)}

    def expect(aid: str, *entry: Any) -> None:
        if aid in want or not all((_is_sha(entry[2]), _is_count(entry[3]))):
            err("MANIFEST_INVALID", _opaque_label(aid), "Duplicate or malformed inventory entry.")
        want[aid] = entry      # type: ignore[assignment]

    blobs, batches, handfiles, artifacts = inv["blobs"], inv["batches"], inv["handfiles"], manifest["artifacts"]
    if not all(isinstance(x, list) for x in (blobs, batches, handfiles, artifacts)):
        raise ValueError("inventory lists")
    if (len(blobs), len(batches)) != (point["blobs_count"], point["batches_count"]):
        err("L1_COUNT_MISMATCH", "manifest.json", "Inventory lists disagree with the counts taken at the consistent point.")
    for b in blobs:
        if not _is_sha(b["sha256"]):
            raise ValueError("blob id")
        expect(f"blob:{b['sha256']}", "blob", f"payload/{blob_key(b['sha256'])}", b["sha256"], b["byte_size"])
    for bt in batches:
        sha, key = bt["batch_sha256"], bt["object_key"]
        if not _is_sha(sha) or not _is_batch_key(key, sha):
            raise ValueError("batch id")
        rewritten = bt["snapshot_sha256"] != sha
        if (
            bt["rewritten_after_erase"] is not rewritten or not _is_count(bt["recorded_byte_size"])
            or not (_is_count(bt["received_lines"]) and _is_count(bt["required_lines"]))
            or (not rewritten and bt["snapshot_byte_size"] != bt["recorded_byte_size"])
        ):
            err("L1_BATCH_METADATA_MISMATCH", f"batch:{sha[:16]}", "Batch metadata contradicts itself.")
        expect(f"batch:{sha}", "batch", f"payload/{key}", bt["snapshot_sha256"], bt["snapshot_byte_size"])
    slots = [h["slot"] for h in handfiles]
    for slot, env_var, versioned in HANDFILE_SLOTS:
        if slot not in slots:
            err("L1_HANDFILE_UNACCOUNTED", f"handfile:{slot}", "Handfile slot missing from inventory.")
            continue
        h = handfiles[slots.index(slot)]
        present, version, required = h["present"], h["version"], h["required_version"]
        if present and versioned:
            sound = _is_count(version) and (required is None or _is_count(required) and required <= version) and (slot != "dictionary" or version <= point["ledger_max_seq"])
        else:
            sound = version is None and required is None
        if not isinstance(present, bool) or h["env_var"] != env_var or not sound:
            err("L1_HANDFILE_METADATA_MISMATCH", f"handfile:{slot}", "Handfile metadata contradicts itself.")
        if present:
            expect(f"handfile:{slot}", "handfile", f"payload/handfiles/{slot}.md", h["plaintext_sha256"], h["plaintext_bytes"])
    if len(slots) != len(set(slots)) or set(slots) - HANDFILE_SLOT_NAMES:
        err("MANIFEST_INVALID", "manifest.json", "Duplicate or unknown handfile slot.")

    have = {a["artifact_id"]: a for a in artifacts}
    if len(have) != len(artifacts) or len({a["relative_path"] for a in artifacts}) != len(artifacts):
        err("MANIFEST_INVALID", "manifest.json", "Duplicate artifact id or path.")
    if have.keys() - want.keys():
        err("L1_UNLISTED_ARTIFACT", "manifest.json", f"{len(have.keys() - want.keys())} artifact(s) are not in the inventory.")
    agreed: dict[str, dict[str, Any]] = {}
    for aid, (category, rel, sha, size) in want.items():
        label, art = _opaque_label(aid), have.get(aid)
        if art is None:
            err(_MISSING_ARTIFACT[category], label, "Inventory entry missing from artifact list.")
        elif category == "db" and 0 in (art["plaintext_bytes"], art["stored_bytes"]):
            err("EMPTY_DB_DUMP", label, "Database snapshot dump must be non-empty.")
        elif (
            (art["category"], art["relative_path"]) != (category, rel)
            or not _is_sha(art["stored_sha256"]) or not _is_count(art["stored_bytes"])
            or (art["plaintext_sha256"], art["plaintext_bytes"]) != (art["stored_sha256"], art["stored_bytes"])
            or (category != "db" and (sha, size) != (art["stored_sha256"], art["stored_bytes"]))
        ):
            err("L1_BLOB_METADATA_MISMATCH" if category == "blob" else "L1_ARTIFACT_METADATA_MISMATCH", label, "Artifact metadata disagrees with the inventory.")
        else:
            agreed[aid] = art
    return agreed


def _verify_backup_dir(
    media: _Media, run: str, *, contract: InventoryContract, protection: ProtectionConfig | None = None,
    states: Iterable[str] = ("verified",), clock: Callable[[], datetime] | None = None,
) -> VerifyReport:
    """Read one run completely and compare it with its manifest. The only verification there is: every caller uses this one.

    states: which ones the run may be in. Asked for a verified backup and nothing else, it also wants the report that state.json records.
    """
    now_utc = _format_utc(_now_utc(clock))
    states = tuple(states)
    issues: list[VerifyIssue] = []
    notices: list[str] = []
    files_checked = bytes_checked = 0
    volume_verified = False
    run_id = run.rpartition("/")[2]
    backup_id = run_id if _is_id(run_id) else None
    observed_state: BackupState | Literal["unknown"] = "unknown"

    def err(code: str, art: str, msg: str) -> None:
        issues.append(VerifyIssue(code, art, msg))

    def stop(code: str, art: str, msg: str) -> VerifyReport:
        return _fail_verify(code, art, msg, backup_id=backup_id, state=observed_state, verified_at_utc=now_utc,
                            volume_verified=volume_verified, issues=issues, notices=notices)

    try:
        if not stat.S_ISDIR(media.lstat(run).st_mode):
            return stop("UNSAFE_DESTINATION_ENTRY", "backup", "Backup directory is symlinked or invalid.")
    except OSError:
        return stop("BACKUP_DIR_MISSING", "backup", "Backup directory does not exist.")

    # 1. state.json check.
    state_doc = None
    try:
        state_doc = _read_json(media, f"{run}/state.json", "verify")
        problem = _state_problem(state_doc, run_id, states)
    except BackupFailure as exc:
        problem = "STATE_CORRUPTED", exc.summary
    if state_doc is not None and state_doc.get("state") in ("writing", "verified", "failed"):
        observed_state = state_doc["state"]
    if problem:
        err(problem[0], "state.json", problem[1])

    # 2. manifest.json + manifest.sha256 check.
    try:
        manifest_bytes = media.read(f"{run}/manifest.json")
    except FileNotFoundError:
        return stop("MANIFEST_MISSING", "manifest.json", "Manifest file is missing.")
    except OSError:
        return stop("MANIFEST_UNREADABLE", "manifest.json", "Manifest is unreadable or not a regular file.")

    actual_sha = hashlib.sha256(manifest_bytes).hexdigest()
    try:
        if _read_checksum(media, run) != actual_sha:
            err("MANIFEST_CORRUPTED", "manifest.json", "Manifest SHA-256 mismatch.")
    except FileNotFoundError:
        err("MANIFEST_SHA_MISSING", "manifest.sha256", "Manifest checksum file is missing.")
    except OSError:
        err("MANIFEST_CORRUPTED", "manifest.sha256", "Manifest checksum file is unreadable or not a regular file.")

    try:
        manifest = _loads_strict(manifest_bytes)
    except ValueError:
        return stop("MANIFEST_CORRUPTED", "manifest.json", "Manifest is not valid UTF-8 JSON.")

    if not _is_count(manifest.get("backup_format_version")) or manifest["backup_format_version"] != BACKUP_FORMAT_VERSION:
        err("UNSUPPORTED_FORMAT", "manifest.json", "Unsupported backup format version.")
    if backup_id is None or manifest.get("backup_id") != backup_id:
        err("MANIFEST_INVALID", "manifest.json", "Backup directory name disagrees with the manifest's backup_id.")

    # 3. Single verified encrypted-volume protection check.
    prot_meta = manifest.get("protection")
    if (
        not isinstance(prot_meta, dict) or prot_meta.get("mode") != SUPPORTED_PROTECTION_MODE
        or prot_meta.get("verified_at_create") is not True or not _is_valid_mechanism(prot_meta.get("volume_mechanism"))
    ):
        err("UNSUPPORTED_PROTECTION", "manifest.json", "Manifest does not declare valid verified encrypted-volume protection.")
    if protection is not None:
        try:
            _verify_volume_protection(protection, media, "verify")
            volume_verified = True
        except BackupFailure as exc:
            err(exc.code, "protection", exc.summary)
    else:
        notices.append("volume_encryption_not_reprobed: standalone L1/L2 verification did not re-probe volume encryption.")

    # 4. L1: explicit sections, and inventory and artifacts that match in both directions.
    if not isinstance(manifest.get("artifacts"), list) or not manifest["artifacts"]:
        return stop("L1_NO_ARTIFACTS", "manifest.json", "Manifest contains no artifacts.")
    try:
        by_id = _check_manifest(manifest, contract, err)
    except (AttributeError, KeyError, TypeError, ValueError):
        by_id = {}
        if not any(i.code == "L1_INVENTORY_FIELD_MISSING" for i in issues):
            err("MANIFEST_INVALID", "manifest.json", "Manifest structure is malformed.")
    rewrites: dict[str, dict[str, Any]] = {}
    versions: dict[str, int] = {}
    if by_id:       # only then has the manifest been checked, and nothing from an unchecked one may enter a report
        inv = manifest["inventory"]
        rewrites = {f"batch:{bt['batch_sha256']}": bt for bt in inv["batches"] if bt["rewritten_after_erase"]}
        versions = {f"handfile:{h['slot']}": h["version"] for h in inv["handfiles"] if h.get("version") is not None}
        notices.extend(_absent_handfiles(h["slot"] for h in inv["handfiles"] if h.get("present") is False))
        if pending_sp := manifest["consistent_point"]["pending_queues"]["screenpipe_ranges"]:
            notices.append(f"pending_screenpipe_ranges={pending_sp}: verify upstream Screenpipe deletion state on restore.")

    # 5. L2 Full byte-for-byte SHA-256 verification + stray/symlink detection.
    try:
        found = {rel.removeprefix(f"{run}/"): mode for rel, mode in media.walk(f"{run}/payload")}
    except (FileNotFoundError, NotADirectoryError):
        return stop("PAYLOAD_DIR_MISSING", "payload", "Backup payload directory is missing or symlinked.")
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            return stop("PAYLOAD_DIR_MISSING", "payload", "Backup payload directory is missing or symlinked.")
        return stop("ARTIFACT_UNREADABLE", "payload", "A payload directory could not be listed.")
    files = {rel for rel, mode in found.items() if not stat.S_ISDIR(mode)}
    if any(not stat.S_ISREG(found[rel]) for rel in files):
        err("UNEXPECTED_SYMLINK", "payload", "Unexpected symlink or special file inside backup payload.")
    if strays := files - {a["relative_path"] for a in by_id.values()}:
        err("L1_STRAY_PAYLOAD_FILES", "payload", f"Found {len(strays)} unlisted file(s) in payload.")

    for aid, art in by_id.items():
        label, rel = _opaque_label(aid), art["relative_path"]
        if rel not in files:
            err("ARTIFACT_MISSING", label, "Required backup artifact is missing on media.")
            continue
        if not stat.S_ISREG(found[rel]):
            err("UNEXPECTED_SYMLINK", label, "Artifact path is symlinked or non-regular.")
            continue
        try:
            raw = media.read(f"{run}/{rel}") if aid in rewrites or aid in versions else None
            got = _WrittenArtifact(hashlib.sha256(raw).hexdigest(), len(raw)) if raw is not None else media.hash(f"{run}/{rel}")
        except OSError:
            err("ARTIFACT_UNREADABLE", label, "Required backup artifact could not be read.")
            continue
        files_checked += 1
        bytes_checked += got.byte_size
        if aid == "db:snapshot" and got.byte_size <= 0:
            err("EMPTY_DB_DUMP", label, "Database snapshot file on media is zero bytes.")
        elif got.byte_size != art["stored_bytes"]:
            err("ARTIFACT_SIZE_MISMATCH", label, f"Byte length mismatch (expected {art['stored_bytes']}, got {got.byte_size}).")
        elif got.sha256 != art["stored_sha256"]:
            err("ARTIFACT_CORRUPTED", label, "Stored SHA-256 mismatch (at least one byte changed on media).")
        elif raw is not None and aid in versions:
            if _marks(raw.decode("utf-8", "replace")) != (versions[aid],):
                err("L1_HANDFILE_VERSION_MISMATCH", label, "Handfile does not carry the version mark that the manifest records.")
        elif raw is not None:
            bt = rewrites[aid]
            if damage := _batch_rewrite_problem(raw, bt["object_key"], bt["received_lines"], bt["required_lines"]):
                err("L1_BATCH_REWRITE_INVALID", label, f"Batch is neither the original nor a valid erase rewrite: {damage}.")

    if state_doc is not None and observed_state == "verified" and (
        state_doc.get("manifest_sha256") != actual_sha or (by_id and state_doc.get("schema_version") != manifest["consistent_point"]["schema_version"])
    ):
        err("STATE_CORRUPTED", "state.json", "Backup state describes a different manifest.")
    if states == ("verified",) and not problem:       # last, and by state.json as it is now: the payload took its time
        try:
            if not _has_report(media, run, "verify_report", _prove_state(media, run, states, "verify"), "verify"):
                err("VERIFY_REPORT_MISSING", "verify_report.json", "The report that this backup was published with is missing.")
        except (OSError, BackupFailure) as exc:
            failure = _as_failure(exc, "verify")
            err(failure.code, "verify_report.json", failure.summary)

    ok = not issues
    return VerifyReport(ok, backup_id, observed_state, now_utc, volume_verified, files_checked, bytes_checked, None if ok else issues[0].code, tuple(issues), tuple(notices))


def _verify_head(
    media: _Media, head: Mapping[str, Any], *, contract: InventoryContract,
    protection: ProtectionConfig | None = None, clock: Callable[[], datetime] | None = None,
) -> VerifyReport:
    """The whole proof of a head: its run reads back completely, and then still is exactly the one that the pointer names.

    Default verification asks this of current.json. Verification by name asks only the first half, so that a damaged pointer does not
    make a good backup look bad. _check_head adds that current.json is this pointer.
    """
    run = f"verified/{head['backup_id']}"
    report = _verify_backup_dir(media, run, contract=contract, protection=protection, clock=clock)
    if report.ok:
        try:
            _prove_run_identity(media, run, head, ("verified",), "verify")
        except BackupFailure:
            issue = VerifyIssue("CURRENT_POINTER_MISMATCH", "current.json", "current.json disagrees with the verified backup it names.")
            return replace(report, ok=False, error_code=issue.code, issues=(issue,))
    return report


def verify_backup(
    destination: str | Path, *, backup_id: str | None = None,
    protection: ProtectionConfig | None = None, inventory_doc: Path = DEFAULT_INVENTORY_DOC,
    repo_root: Path = ROOT, media_probe: Callable[[Path], bool] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> VerifyReport:
    """Independently verify a backup in ``verified/<backup_id>`` (or ``current.json``)."""
    now_utc = _format_utc(_now_utc(clock))
    try:
        with _sanitized_io("verify"):
            dest, _ = validate_destination(destination, repo_root=repo_root, media_probe=media_probe)
            contract = load_inventory_contract(inventory_doc)
            with _Media(dest) as media:
                report = _verify_target(media, contract, backup_id, protection, clock, now_utc)
                media.check()
                return report
    except BackupFailure as exc:
        return _fail_verify(exc.code, "destination", exc.summary, backup_id=backup_id if _is_id(backup_id) else None, verified_at_utc=now_utc)


def _verify_target(
    media: _Media, contract: InventoryContract, backup_id: str | None,
    protection: ProtectionConfig | None, clock: Callable[[], datetime] | None, now_utc: str,
) -> VerifyReport:
    pub_exists, pub_doc = _read_publish_journal(media)
    pending_id = pub_doc["backup_id"] if pub_doc is not None and _is_journal(pub_doc, media.fp) else None
    extra_notices: list[str] = []
    target_id, head = backup_id, None

    if target_id is None:
        if pub_exists:
            return _fail_verify(
                "PUBLICATION_AMBIGUOUS", "publish.json",
                "Interrupted publication requires explicit recovery before trusting current.json.",
                backup_id=pending_id, verified_at_utc=now_utc,
            )
        try:
            head = _load_current(media, "verify")
        except BackupFailure as exc:
            return _fail_verify(exc.code, "current.json", exc.summary, verified_at_utc=now_utc)
        if head is None:
            return _fail_verify("NO_VERIFIED_BACKUP", "current.json", "No verified current backup found.", verified_at_utc=now_utc)
        target_id = head["backup_id"]
    elif pub_exists:
        if pending_id is None or target_id == pending_id:
            return _fail_verify(
                "PUBLICATION_AMBIGUOUS", "publish.json",
                "Requested backup has an unfinalized publication journal; run recover_publication first.",
                backup_id=target_id if _is_id(target_id) else None, verified_at_utc=now_utc,
            )
        extra_notices.append("publication_pending: explicit recovery required before trusting current.json.")

    if not _is_id(target_id):
        return _fail_verify("INVALID_BACKUP_ID", "backup", "Backup ID contains invalid characters.", verified_at_utc=now_utc)

    run = f"verified/{target_id}"
    if not media.bucket("verified") or not media.exists(run):
        for other in ("writing", "failed"):
            if media.exists(f"{other}/{target_id}"):
                return _fail_verify("INVALID_BACKUP_STATE", "state.json", f"Backup is in '{other}' state and is not verified.", backup_id=target_id, state=other, verified_at_utc=now_utc)  # type: ignore[arg-type]

    if head is not None:
        report = _verify_head(media, head, contract=contract, protection=protection, clock=clock)
    else:
        report = _verify_backup_dir(media, run, contract=contract, protection=protection, clock=clock)
    return replace(report, notices=(*report.notices, *extra_notices)) if extra_notices else report


# ─────────────────────── Backup Creation & Journaled Publication ───────────────────────


def _check_space(media: _Media, payload_bytes: int, safety_margin: float, min_overhead: int, probe: Callable[[Path], int] | None, stage: str) -> None:
    with _sanitized_io(stage):
        available = int(probe(media.path) if probe else shutil.disk_usage(media.fd).free)
    required = max(min_overhead, math.ceil((payload_bytes + min_overhead) * safety_margin))
    if available < required:
        _fail("INSUFFICIENT_SPACE", "Insufficient free space on backup destination (including safety margin).", stage, retryable=True,
              available_bytes=available, required_bytes=required, shortfall_bytes=required - available, safety_margin=safety_margin)


def _archived_size(store: BlobStore, key: str, artifact_id: str) -> int | None:
    """How large a file of the archive really is, None if it is not there. Asked of every one before any is read, so what is no file is refused here."""
    with _source_io("SOURCE_FILE_UNREADABLE", f"Source file for {artifact_id} could not be looked up.", "consistent_point", artifact_id=artifact_id):
        try:
            store.stat(key)
        except NotAFile:
            _fail("SECRET_MATERIAL_FORBIDDEN", "Refusing a source that is no regular file of the archive.", "consistent_point", artifact_id=artifact_id)
        return store.size(key)


def _validate_source_inventory(store: BlobStore, snap: DatabaseSnapshot, prepared_hfs: tuple[_PreparedHandfile, ...]) -> int:
    """Require every file that the database lists. Returns the bytes that all files of the backup take beside the dump, by their real sizes."""
    total = 0
    seen_blobs: set[str] = set()
    for b in snap.blobs:
        if not _is_sha(b.sha256) or b.sha256 in seen_blobs or not _is_count(b.byte_size) or not _BLOB_KEY_RE.fullmatch(blob_key(b.sha256)):
            _fail("INVALID_BLOB_RECORD", "Invalid or duplicate blob entry in DB inventory.", "consistent_point")
        seen_blobs.add(b.sha256)
        artifact_id = f"blob:{b.sha256[:16]}"
        actual_sz = _archived_size(store, blob_key(b.sha256), artifact_id)
        if actual_sz is None:
            _fail("SOURCE_BLOB_MISSING", "Authoritative blob missing from archive.", "consistent_point", artifact_id=artifact_id)
        if actual_sz != b.byte_size:
            _fail("SOURCE_BLOB_SIZE_MISMATCH", "Authoritative blob size disagrees with DB.", "consistent_point",
                  artifact_id=artifact_id, expected_bytes=b.byte_size, actual_bytes=actual_sz)
        total += actual_sz

    seen_batches: set[str] = set()
    for bt in snap.batches:
        if (
            not _is_sha(bt.batch_sha256) or bt.batch_sha256 in seen_batches or not _is_batch_key(bt.object_key, bt.batch_sha256)
            or not all(_is_count(n) for n in (bt.byte_size, bt.received_lines, bt.required_lines))
        ):
            _fail("INVALID_BATCH_RECORD", "Invalid or duplicate batch entry in DB inventory.", "consistent_point")      # what is no digest can say anything
        seen_batches.add(bt.batch_sha256)
        artifact_id = f"batch:{bt.batch_sha256[:16]}"
        actual_sz = _archived_size(store, bt.object_key, artifact_id)
        if actual_sz is None:
            _fail("SOURCE_BATCH_MISSING", "Authoritative batch missing from archive.", "consistent_point", artifact_id=artifact_id)
        total += actual_sz
    return total + sum(len(hf.raw_bytes) for hf in prepared_hfs if hf.present and hf.raw_bytes is not None)


def _stream_verified_source_file(
    sources: BackupSources, key: str, store: Callable[[Iterable[bytes]], _WrittenArtifact], artifact_id: str, *,
    expected_sha256: str, expected_size: int | None = None, mismatch_code: str = "SOURCE_HASH_MISMATCH",
) -> _WrittenArtifact:
    path, opaque = sources.blob_dir / key, _opaque_label(artifact_id)
    reading = partial(_source_io, "SOURCE_FILE_UNREADABLE", f"Source file for {opaque} could not be read.", "write_artifacts", artifact_id=opaque)
    with reading():
        _assert_not_secret_path(path, sources, opaque)
        try:
            st_before = os.lstat(path)
        except FileNotFoundError as exc:
            _fail("SOURCE_FILE_MISSING", f"Required source file for {opaque} is missing.", "write_artifacts", retryable=True, cause=exc, artifact_id=opaque, errno=exc.errno)
    if stat.S_ISLNK(st_before.st_mode) or not stat.S_ISREG(st_before.st_mode):
        _fail("SECRET_MATERIAL_FORBIDDEN", f"Refusing symlink or non-regular source file for {opaque}.", "write_artifacts", artifact_id=opaque)
    if expected_size is not None and st_before.st_size != expected_size:
        _fail("SOURCE_SIZE_MISMATCH", f"Source file size mismatch for {opaque}.", "write_artifacts", artifact_id=opaque, expected_bytes=expected_size, actual_bytes=st_before.st_size)

    with reading():
        fp = path.open("rb")
    with fp:
        stats = store(_chunks(fp, reading()))

    try:
        st_after = os.lstat(path)
    except OSError as exc:
        _fail("CONCURRENT_SOURCE_MUTATION", f"Source file for {opaque} disappeared during copy.", "write_artifacts", retryable=True, cause=exc, artifact_id=opaque)
    if (st_before.st_ino, st_before.st_size, st_before.st_mtime_ns) != (st_after.st_ino, st_after.st_size, st_after.st_mtime_ns):
        _fail("CONCURRENT_SOURCE_MUTATION", f"Source file for {opaque} changed during copy.", "write_artifacts", retryable=True, artifact_id=opaque)
    if expected_size is not None and stats.byte_size != expected_size:
        _fail("SOURCE_SIZE_MISMATCH", f"Read byte count mismatch for {opaque}.", "write_artifacts", artifact_id=opaque)
    if stats.sha256 != expected_sha256:
        _fail(mismatch_code, f"Source content fingerprint mismatch for {opaque}.", "write_artifacts", artifact_id=opaque)
    return stats


def _judge_batches(sources: BackupSources, snap: DatabaseSnapshot, notices: list[str]) -> dict[str, str]:
    """The SHA-256 that each batch's archive must have, by batch. Runs while the snapshot's transaction is open.

    Where every received line must still be there, that is the batch's own hash. The others may lawfully differ and are judged
    against the ledger, whether or not they do: an archive from before an erase still has its original hash.
    """
    expected = {bt.batch_sha256: bt.batch_sha256 for bt in snap.batches}
    doubtful = [bt for bt in snap.batches if bt.received_lines != bt.required_lines]
    if doubtful and snap.check_batches is None:
        _fail("BATCH_EVIDENCE_MISSING", "The snapshot cannot say which lines of an erased batch may survive.", "consistent_point", batches=len(doubtful))

    def read(bt: BatchRecord) -> bytes:
        with _source_io("SOURCE_BATCH_MISSING", "Authoritative batch could not be read.", "consistent_point"):
            return (sources.blob_dir / bt.object_key).read_bytes()

    uncertain = 0
    with _from_db("consistent_point"):       # it asks the ledger about each batch
        for bt, sha, problem, unrecorded in snap.check_batches(doubtful, read) if doubtful and snap.check_batches else ():
            if problem:
                _fail("SOURCE_BATCH_DAMAGED", f"Sealed batch is neither the original nor what the ledger lets an erase leave: {problem}.", "consistent_point",
                      artifact_id=f"batch:{bt.batch_sha256[:16]}")
            expected[bt.batch_sha256] = sha
            uncertain += unrecorded
    if uncertain:
        notices.append(f"rewritten_batches_with_unrecorded_lines={uncertain}: lines refused on arrival or repeated exactly have no ledger row, so their absence was not checked.")
    return expected


def _publish(
    media: _Media, pub: _Publication, checked: VerifyReport, read_head: Callable[..., VerifyReport],
    emit: Callable[[str, str], None], failed: Callable[..., BackupReport],
) -> tuple[VerifyReport | None, BackupReport | None]:
    """Journaled publication: (the read-back, None), or (None, a failure report) with the previous head back or the journal left."""
    run_id, switched = pub.new["backup_id"], False

    def _emit(name: str, target: str) -> None:
        nonlocal switched
        switched = switched or name == "after_current_replace"
        emit(name, target)

    try:
        media.write_json("publish.json", pub.journal(media.fp))
        return _roll_forward(media, pub, checked, read_head, _emit), None
    except (Exception, KeyboardInterrupt) as exc:
        cause = _as_failure(exc, "publish")

    with suppress(OSError):
        if media.exists(f"verified/{run_id}"):
            pub = replace(pub, bucket="verified")
    head, undone = _roll_back(media, pub, partial(read_head, protection=None), lambda known: failed(cause, **known.facts, recovery_required=False), switched=switched)
    if isinstance(undone, BackupReport):
        return None, undone
    pending = True
    with suppress(OSError):       # recovery starts from the journal: put it back if only its removal had succeeded
        if media.exists(f"verified/{run_id}") and not media.exists("publish.json"):
            media.write_json("publish.json", pub.journal(media.fp))
    with suppress(OSError):
        pending = media.exists("publish.json")
    if not pending:       # it was never written, or cannot be put back: either way there is nothing that recovery could work from
        return None, failed(cause, **head.facts, recovery_required=False)
    return None, failed(BackupFailure(
        "PUBLICATION_AMBIGUOUS", "Publication failed and could not be undone completely. No copy was removed that might be the only whole one; run recover_publication.",
        stage="publish", details={"underlying_code": cause.code, "not_undone_code": undone.code, **cause.details}, retryable=True,
    ), **{**head.facts, "known_good_preserved": False}, recovery_required=True)


def create_backup(
    *,
    destination: str | Path | None, sources: BackupSources, snapshot_provider: SnapshotProvider,
    protection: ProtectionConfig, mode: BackupMode = "quiet", db_scope: DbScope = "authoritative",
    backup_id: str | None = None, deletion_freeze: DeletionFreezeGuard | None = None,
    inventory_doc: Path = DEFAULT_INVENTORY_DOC, sql_dir: Path = DEFAULT_SQL_DIR,
    repo_root: Path = ROOT, safety_margin: float = DEFAULT_SAFETY_MARGIN,
    min_overhead_bytes: int = DEFAULT_MIN_OVERHEAD_BYTES, media_probe: Callable[[Path], bool] | None = None,
    space_probe: Callable[[Path], int] | None = None, on_stage: Callable[[str, Path], None] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> BackupReport:
    """Create a protected, L1+L2-verified backup at an explicitly chosen destination."""
    started_at = _format_utc(_now_utc(clock))
    run_id = backup_id or f"{_now_utc(clock).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(4)}"
    run = f"writing/{run_id}"
    notices: list[str] = []
    stage = "preflight"
    facts: dict[str, Any] = {}       # what every report of this run can already say, filled in as it is learned
    begun = {"started_at_utc": started_at, **_reportable_scope({"mode": mode, "db_scope": db_scope})}       # in every report, and in state.json for whoever finds the run interrupted

    def _report(state: BackupState, **more: Any) -> BackupReport:
        return BackupReport(**{
            "backup_id": run_id if _is_id(run_id) else "invalid", "state": state, "destination_fingerprint": None,
            "protection_mode": SUPPORTED_PROTECTION_MODE if isinstance(protection, ProtectionConfig) and protection.mode == SUPPORTED_PROTECTION_MODE else "unknown",
            "finished_at_utc": _format_utc(_now_utc(clock)), "notices": tuple(notices), **begun, **facts, **more,
        })

    def _failed(exc: BaseException, **more: Any) -> BackupReport:
        cause = _as_failure(exc, stage)
        return _report("failed", error_code=cause.code, error_stage=cause.stage, error_summary=cause.summary, error_details=cause.details,
                       retryable=cause.retryable, **more)

    try:
        if not _is_id(run_id):
            _fail("INVALID_BACKUP_ID", "Backup ID must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$.")
        if mode not in ("quiet", "online"):
            _fail("UNSUPPORTED_BACKUP_MODE", "Backup mode must be quiet or online.")
        if mode == "online" and deletion_freeze is None:
            _fail("DELETION_FREEZE_REQUIRED", "Online consistent-point backup requires an explicit deletion-freeze guard.")
        dest, facts["destination_fingerprint"] = validate_destination(destination, sources=sources, repo_root=repo_root, media_probe=media_probe)
        contract = load_inventory_contract(inventory_doc, sql_dir)
        with _Media(dest) as media:
            protection_meta = _verify_volume_protection(protection, media, "preflight")
            with _destination_lock(media):
                complete = False    # whether the run may be a whole backup: from the moment that its manifest is begun
                owned = False       # whether writing/<id> is this run's to withdraw: from its first file until its publication is journaled
                try:
                    facts.update(recovery_required=_read_publish_journal(media)[0], known_good_preserved=False)      # until the head is proven
                    if facts["recovery_required"]:
                        _fail("PUBLICATION_AMBIGUOUS", "Previous publication was interrupted; run recover_publication first.", retryable=True)
                    previous = _load_current(media)
                    if previous is not None:
                        _prove_run_identity(media, f"verified/{previous['backup_id']}", previous, ("verified",), "preflight")
                        facts["known_good_backup_id"] = previous["backup_id"]
                    facts["known_good_preserved"] = True

                    facts["reconciled_interrupted"] = _reconcile_interrupted_locked(media, contract, clock=clock)
                    if facts["reconciled_interrupted"]:
                        notices.append(f"reconciled_interrupted_runs={len(facts['reconciled_interrupted'])}")
                        if kept := sum(media.exists(f"failed/{name}/payload") for name in facts["reconciled_interrupted"]):
                            notices.append(f"interrupted_payloads_kept={kept}: they take up space in failed/ until you have looked at them and removed them.")
                    if not _may_follow(run_id, previous) or any(media.bucket(bucket) and media.exists(f"{bucket}/{run_id}") for bucket in ("verified", "writing", "failed")):
                        _fail("BACKUP_ID_CONFLICT", "Backup ID is taken: a run at the destination has it, or current.json names it as the previous backup.")
                    if not os.access(".", os.W_OK | os.X_OK, dir_fd=media.fd):       # say so now, not after everything has been copied
                        _fail("DESTINATION_UNAVAILABLE", "Chosen destination is not writable.", retryable=True)
                    def _emit(name: str, target: str) -> None:
                        nonlocal stage
                        stage = name
                        if on_stage is not None:
                            on_stage(name, media.path / target)

                    def _assert_freeze(cur_stage: str) -> None:
                        if mode == "online" and (deletion_freeze is None or not deletion_freeze.active):
                            _fail("DELETION_FREEZE_LOST", "Deletion-freeze guard did not remain active through verification.", cur_stage, retryable=True)

                    def _step(name: str, *, state_stage: str | None = None) -> None:
                        _assert_freeze(state_stage or name)
                        _replace_state(media, run, ("writing",), stage, "writing", stage=state_stage or name, **begun, updated_at_utc=_format_utc(_now_utc(clock)))
                        _emit(name, run)

                    read_head = partial(_verify_head, media, contract=contract, protection=protection, clock=clock)

                    artifacts: list[dict[str, Any]] = []

                    def _store(artifact_id: str, category: str, rel: str, chunks: Iterable[bytes]) -> _WrittenArtifact:
                        folder = run
                        for part in rel.split("/")[:-1]:
                            folder += f"/{part}"
                            media.mkdir(folder)
                        stats = media.write(f"{run}/{rel}", chunks, tmp=".part-", new=True)
                        artifacts.append({
                            "artifact_id": artifact_id, "category": category, "relative_path": rel,
                            "plaintext_sha256": stats.sha256, "plaintext_bytes": stats.byte_size,
                            "stored_sha256": stats.sha256, "stored_bytes": stats.byte_size,
                        })
                        return stats

                    media.bucket("writing", create=True)
                    with media.new_folder(run):
                        owned = True
                        media.write_json(f"{run}/state.json", _state_doc(
                            media.fp, run_id, "writing", stage="preflight", **begun, updated_at_utc=_format_utc(_now_utc(clock))))
                    _emit("preflight", run)
                    media.mkdir(f"{run}/payload")
                    with _source_io("SOURCE_ARCHIVE_UNAVAILABLE", "Source archive directory is missing or offline.", "consistent_point"):
                        store = BlobStore(str(sources.blob_dir))

                    point: dict[str, Any] = {}       # what is learned while the snapshot's transaction is open

                    # Hold deletion freeze from BEFORE snapshot coordinate sampling THROUGH pre-promote verification.
                    with deletion_freeze if mode == "online" and deletion_freeze is not None else nullcontext():
                        if mode == "online" and not deletion_freeze.active:
                            _fail("DELETION_FREEZE_REQUIRED", "Deletion-freeze guard is not active upon entering online consistent point.")
                        guard_entered_dt = _now_utc(clock)

                        # The provider calls these two, and all that they do at the destination is named as such before it could pass for the provider's.
                        @_sanitized_io("consistent_point")
                        def _prepare_point(snap: DatabaseSnapshot) -> DbDumpPlan:
                            _step("consistent_point")
                            facts["schema_version"] = snap.schema_version
                            facts["snapshot_at_utc"] = _format_utc(min(_parse_utc(snap.snapshot_at_utc, "snapshot_at_utc"), guard_entered_dt))
                            resolved = resolve_db_inventory(
                                contract, schema_version=snap.schema_version, applied_migrations=snap.applied_migrations,
                                base_tables=snap.base_tables, views=snap.views, guards=snap.guards, db_scope=db_scope, sql_dir=sql_dir,
                            )
                            _check_synonym_seed(contract, snap)
                            if unscripted := sorted(set(snap.applied_migrations) - _sql_scripts(sql_dir).keys()):
                                notices.append(f"applied_migrations_without_local_script={unscripted}: recorded in manifest.")
                            with _source_io("SOURCE_ARCHIVE_UNAVAILABLE", "Failed to inspect archive tmp dir.", "consistent_point"):
                                tmp_marks = sum(name.startswith(ingest.PENDING) for name in os.listdir(store.tmp_dir()))      # glob hides a folder it may not list
                            pending = {**asdict(snap.pending), "tmp_batch_marks": tmp_marks}
                            if mode == "quiet" and any(n for queue, n in pending.items() if queue != "screenpipe_ranges"):
                                _fail("PENDING_QUEUE_NOT_CLEAN", "Quiet consistent point requires zero pending queues.", "consistent_point", retryable=True, **pending)
                            if mode == "online" and snap.pending.erase_files > 0:
                                _fail("PENDING_ERASE_IN_PROGRESS", "Cannot capture online consistent point while erase_files is non-empty.", "consistent_point", retryable=True, erase_files=snap.pending.erase_files)
                            if snap.pending.screenpipe_ranges > 0:
                                notices.append(f"pending_screenpipe_ranges={snap.pending.screenpipe_ranges}: recorded in manifest; verify upstream deletion on restore.")

                            hfs = _prepare_handfiles(sources, snap)
                            notices.extend(_absent_handfiles(hf.slot for hf in hfs if not hf.present))
                            files_bytes = _validate_source_inventory(store, snap, hfs)
                            _check_space(media, max(0, int(snap.estimated_dump_bytes)) + files_bytes, safety_margin, min_overhead_bytes, space_probe, "space_check")
                            point.update(snapshot=snap, resolved=resolved, pending=pending, handfiles=hfs, files_bytes=files_bytes, batches=_judge_batches(sources, snap, notices))
                            return resolved.dump_plan()

                        @_sanitized_io("write_db")
                        def _consume_dump(dump_stream: BinaryIO) -> None:
                            _step("write_db")
                            if _store("db:snapshot", "db", DB_RELPATH, _chunks(dump_stream, _from_db("write_db"))).byte_size <= 0:
                                _fail("EMPTY_DB_DUMP", "Database snapshot dump is zero bytes; refusing to proceed.", "write_db", retryable=True)

                        with _from_db("write_db"):
                            snapshot_provider.capture(_prepare_point, _consume_dump)
                        if not point or not artifacts:
                            _fail("SNAPSHOT_INCOMPLETE", "Snapshot provider returned without a complete dump.", "write_db")

                        snapshot, resolved, prepared_hfs = point["snapshot"], point["resolved"], point["handfiles"]       # the one that was checked
                        _check_space(media, point["files_bytes"], safety_margin, min_overhead_bytes, space_probe, "space_check")

                        _step("write_blobs")
                        for b in snapshot.blobs:
                            bkey = blob_key(b.sha256)
                            _stream_verified_source_file(sources, bkey, partial(_store, f"blob:{b.sha256}", "blob", f"payload/{bkey}"),
                                                         f"blob:{b.sha256}", expected_sha256=b.sha256, expected_size=b.byte_size)

                        _step("write_batches")
                        inv_batches = []
                        for bt in snapshot.batches:
                            bt_stats = _stream_verified_source_file(
                                sources, bt.object_key, partial(_store, f"batch:{bt.batch_sha256}", "batch", f"payload/{bt.object_key}"),
                                f"batch:{bt.batch_sha256}", expected_sha256=point["batches"][bt.batch_sha256], mismatch_code="SOURCE_BATCH_DAMAGED")
                            inv_batches.append({
                                "batch_sha256": bt.batch_sha256, "object_key": bt.object_key,
                                "recorded_byte_size": bt.byte_size, "snapshot_byte_size": bt_stats.byte_size,
                                "snapshot_sha256": bt_stats.sha256, "rewritten_after_erase": bt_stats.sha256 != bt.batch_sha256,
                                "received_lines": bt.received_lines, "required_lines": bt.required_lines,
                            })

                        _step("write_handfiles")
                        inv_handfiles = []
                        for hf in prepared_hfs:
                            entry = {"slot": hf.slot, "env_var": hf.env_var, "present": hf.present, "version": hf.version, "required_version": hf.required_version}
                            if hf.present and hf.raw_bytes is not None:
                                hf_stats = _store(f"handfile:{hf.slot}", "handfile", f"payload/handfiles/{hf.slot}.md", [hf.raw_bytes])
                                entry |= {"plaintext_sha256": hf_stats.sha256, "plaintext_bytes": hf_stats.byte_size}
                            inv_handfiles.append(entry)

                        _step("write_manifest")
                        auth = asdict(snapshot.auth_baseline)
                        manifest_bytes = _canonical_json({
                            "backup_format_version": BACKUP_FORMAT_VERSION, "backup_id": run_id,
                            "mode": mode, "db_scope": db_scope, "destination_fingerprint": media.fp,
                            "inventory_contract_sha256": contract.contract_sha256, "protection": protection_meta,
                            "consistent_point": {
                                "snapshot_at_utc": facts["snapshot_at_utc"], "schema_version": resolved.schema_version,
                                "applied_migrations": sorted(snapshot.applied_migrations),
                                "blobs_count": len(snapshot.blobs), "batches_count": len(snapshot.batches),
                                "ledger_max_seq": snapshot.ledger_max_seq, "ledger_record_count": snapshot.ledger_record_count,
                                "latest_erase_seq": snapshot.latest_erase_seq, "tombstones_count": snapshot.tombstones_count,
                                "erase_scopes_count": snapshot.erase_scopes_count, "erased_blobs_count": snapshot.erased_blobs_count,
                                "synonyms_count": len(snapshot.synonym_pairs), "sources_count": snapshot.sources_count,
                                "sources_cursors_digest": snapshot.sources_cursors_digest,
                                "auth_baseline": {k: auth[k] for k in resolved.auth_counts},
                                "destination_revalidation_required": resolved.destination_revalidation_required, "pending_queues": point["pending"],
                            },
                            "inventory": {
                                "tables_included": list(resolved.tables_to_backup), "tables_class_a": list(resolved.class_a_tables),
                                "tables_class_b_excluded": list(resolved.class_b_tables) if db_scope == "authoritative" else [],
                                "tables_class_d_excluded": list(resolved.class_d_tables), "ddl_views_noted": list(resolved.ddl_views_noted),
                                "ddl_guards": list(resolved.ddl_guards),
                                "db_dump": {
                                    "format": "pg_dump-custom", "dump_strategy": DUMP_STRATEGY, "schema_included": True,
                                    "tables_data_included": list(resolved.tables_to_backup), "tables_data_excluded": list(resolved.tables_data_excluded),
                                    "target_requirements": {
                                        "blank_target_prerequisites": ["empty_database", "dedicated_non_superuser_role", "extension:vector"],
                                        "optional_extensions": ["timescaledb"],
                                        "same_version_preprovisioned_schema_required": False,
                                        "restore_drill_scope": "deferred_to_issue_23",
                                    },
                                },
                                "blobs": [{"sha256": b.sha256, "byte_size": b.byte_size} for b in snapshot.blobs],
                                "batches": inv_batches, "handfiles": inv_handfiles,
                            },
                            "artifacts": artifacts,
                        }) + b"\n"
                        manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
                        complete = True
                        media.write(f"{run}/manifest.json", [manifest_bytes], new=True)
                        media.write(f"{run}/manifest.sha256", [f"{manifest_sha}\n".encode("ascii")], new=True)

                        _step("before_verify", state_stage="verifying")
                        checked = _verify_backup_dir(media, run, contract=contract, protection=protection, states=("writing",), clock=clock)
                        _assert_freeze("verify")
                        _require_verified(checked, "Post-write L1/L2 verification failed; rejected before promotion.")

                    pub = _Publication({
                        "backup_id": run_id, "state": "verified", "snapshot_at_utc": facts["snapshot_at_utc"],
                        "verified_at_utc": _format_utc(_now_utc(clock)), "manifest_sha256": manifest_sha,
                        "schema_version": resolved.schema_version, "mode": mode, "db_scope": db_scope,
                        "protection_mode": SUPPORTED_PROTECTION_MODE, "previous_backup_id": previous["backup_id"] if previous else None,
                    }, previous, started_at)
                    _emit("before_promote", run)
                    facts["recovery_required"] = media.exists("publish.json")
                    if facts["recovery_required"]:
                        _fail("PUBLICATION_AMBIGUOUS", "A publication journal appeared during the backup; it was left unchanged.", "publish")
                    if _load_current(media, "publish") != previous:
                        _fail("CURRENT_POINTER_MISMATCH", "current.json changed during the backup; it was left unchanged.", "publish")
                    _prove_state(media, run, ("writing",), "publish", media.fp)      # before a journal says that this run is about to be the head
                    owned = False       # from here on only this publication, or recovery, may move or remove it
                    facts.update(recovery_required=True, known_good_preserved=False)
                    done, failure = _publish(media, pub, checked, read_head, _emit, _failed)
                    if failure is not None:
                        return failure
                    return _report(
                        "verified", manifest_sha256=manifest_sha, artifact_count=len(artifacts), stored_bytes=sum(a["stored_bytes"] for a in artifacts),
                        verification=done, known_good_backup_id=run_id, known_good_preserved=True, recovery_required=False)
                except (Exception, KeyboardInterrupt) as exc:
                    if owned:
                        facts["known_good_preserved"] = False       # until _withdraw has looked, should it be interrupted too
                        return _withdraw(media, run, _failed(exc), previous, partial(read_head, protection=None), partial_write=not complete)[1]
                    if facts.get("known_good_backup_id") and facts["known_good_preserved"]:
                        notices.append(NOT_REREAD)
                    return _failed(exc)
    except (Exception, KeyboardInterrupt) as exc:
        return _failed(exc)


# ─────────────────────── CLI Entry Point ───────────────────────


def cli_main(
    argv: list[str] | None = None, *, repo_root: Path = ROOT,
    volume_probe: Callable[[Path], VolumeEncryptionStatus] | None = None,
) -> int:
    """Command line. Real entry points pass ``host_volume_probe()``; without a probe nothing touches a disk and create refuses."""
    parser = argparse.ArgumentParser(prog="local-helper backup", description="Verifiable protected backup and verification (explicit destination required).")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_create = sub.add_parser(
        "create", help="Create and verify a protected backup.",
        description="Create and verify a protected backup. You have to ensure two things that this command cannot check: that no sync service "
                    "covers the destination (only known sync folders are refused), and in quiet mode that every writer and deletion worker is "
                    "stopped until the backup has finished.")
    p_create.add_argument("--protection", default=SUPPORTED_PROTECTION_MODE)
    p_create.add_argument("--mode", choices=("quiet", "online"), default="quiet")
    p_create.add_argument("--db-scope", choices=("authoritative", "full"), default="authoritative")
    p_create.add_argument("--backup-id")
    p_create.add_argument("--json", action="store_true", dest="as_json")

    p_verify = sub.add_parser("verify", help="Verify an existing backup at an explicit destination.")
    p_verify.add_argument("--backup-id")
    p_verify.add_argument("--protection")
    p_verify.add_argument("--json", action="store_true", dest="as_json")

    p_inspect = sub.add_parser(
        "inspect", help="List head status, verified, writing, and failed runs, as recorded.",
        description="List head status, verified, writing, and failed runs, as their small records say. The list reads no payload: a run in "
                    "it as verified was verified when it was published. Whether it is whole now, only verify says.")
    p_inspect.add_argument("--reconcile-interrupted", action="store_true",
                           help="First move interrupted runs from writing/ to failed/. Files that cannot be proven to be the run's own, or that may be the "
                                "only whole copy, are kept there: see failed_with_payload.")

    p_recover = sub.add_parser("recover", help="Explicitly recover an interrupted/ambiguous publication.")
    p_recover.add_argument("--action", dest="recovery_action", choices=("rollback", "complete"), default="rollback",
                           help="rollback: back to the previous backup, if it verifies. complete: finish the interrupted one, if it verifies.")
    for p in (p_create, p_verify, p_inspect, p_recover):
        p.add_argument("--destination", required=True)

    args = parser.parse_args(argv)
    try:
        return _run_command(args, repo_root, volume_probe)
    except (Exception, KeyboardInterrupt) as exc:       # a traceback would print private paths
        failure = _as_failure(exc, args.cmd)
        print(json.dumps({"error_code": failure.code, "reason": failure.summary}, ensure_ascii=False), file=sys.stderr)
        return 1


def _run_command(args: argparse.Namespace, repo_root: Path, volume_probe: Callable[[Path], VolumeEncryptionStatus] | None) -> int:
    protection = ProtectionConfig(getattr(args, "protection", None) or SUPPORTED_PROTECTION_MODE, volume_probe)
    probed = protection if volume_probe is not None or getattr(args, "protection", None) is not None else None
    if args.cmd in ("inspect", "recover"):
        if args.cmd == "recover":
            result = recover_publication(args.destination, action=args.recovery_action, protection=probed, repo_root=repo_root)
        else:
            reconciled = reconcile_interrupted(args.destination, repo_root=repo_root) if args.reconcile_interrupted else None
            result = inspect_destination(args.destination, repo_root=repo_root)
            if reconciled is not None:
                result["reconciled_interrupted"] = list(reconciled)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    report: BackupReport | VerifyReport
    if args.cmd == "verify":
        report = verify_backup(args.destination, backup_id=args.backup_id, protection=probed, repo_root=repo_root)
    else:
        settings = Settings.from_env()
        report = create_backup(
            destination=args.destination, sources=BackupSources.from_settings(settings), snapshot_provider=PostgresSnapshotProvider(settings.dsn),
            protection=replace(protection, mode=args.protection), mode=args.mode, db_scope=args.db_scope, backup_id=args.backup_id, repo_root=repo_root,
        )
    print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2) if args.as_json else format_report(report))
    return 0 if (report.ok if isinstance(report, VerifyReport) else report.state == "verified") else 1


if __name__ == "__main__":
    sys.exit(cli_main(volume_probe=host_volume_probe()))
