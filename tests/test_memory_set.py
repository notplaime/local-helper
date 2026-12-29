"""The memory evaluation set in evaluation/memory: the shipped files hold, the corpus loads into the real ledger, every rejection is
proven by a mutation, a confirmation only comes from the user, and a private set never shows its content."""
from datetime import timedelta, timezone
from hashlib import sha256
import json
import os
import pty
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest

from evaluation import memory_set
from evaluation.memory_set import CATEGORIES, PROBLEMS, PUBLIC, SPLITS, confirm, examine, load, private, sheet, write_manifest
from local_helper import auth, query
from local_helper.ingest import append_batch, sha256_hex

ROOT = Path(__file__).resolve().parents[1]


def read(path):
    return json.loads(path.read_text())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False))


@pytest.fixture()
def copy(tmp_path):
    """The shipped set with no confirmations, so these tests do not depend on how far the user's review is."""
    root = tmp_path / "memory"
    shutil.copytree(PUBLIC, root)
    write(root / "confirmations.json", {})
    write_manifest(root)
    return root


def codes(root):
    return {p.code for p in examine(root)[1]}


def command(*args, root=PUBLIC, private_root=None, **kwargs):
    """The real command line in its own process, on another folder where a test needs one."""
    start = (f"import sys; from pathlib import Path; from evaluation import memory_set as m; m.PUBLIC = Path({str(root)!r});"
             f" m.PRIVATE = Path({str(private_root)!r}); sys.exit(m.main({list(args)!r}))")
    return subprocess.run([sys.executable, "-c", start], cwd=ROOT, capture_output=True, text=True, **kwargs)


# ───────────── the shipped set

def test_shipped_set_passes_and_its_manifest_is_reproducible(tmp_path):
    ran = subprocess.run([sys.executable, "-m", "evaluation.memory_set", "check"], cwd=ROOT, capture_output=True, text=True)
    assert (ran.returncode, ran.stderr) == (0, ""), ran.stderr
    shutil.copytree(PUBLIC, tmp_path / "set")
    (tmp_path / "set/manifest.json").unlink()
    write_manifest(tmp_path / "set")
    assert (tmp_path / "set/manifest.json").read_bytes() == (PUBLIC / "manifest.json").read_bytes()


def test_dev_never_opens_the_holdout(copy):
    shutil.rmtree(copy / "holdout")
    dev = load(root=copy)
    assert {q.group for q in dev.questions} == dev.groups.keys() and "# Review sheet for the dev split" in sheet(dev)
    for args in (("review",), ("review", "--holdout")):
        ran = command(*args, root=copy)
        assert (ran.returncode == 0) == (len(args) == 1)


@pytest.mark.parametrize("name", ["holdout/", "./holdout", "dev/../holdout", "Holdout", str(PUBLIC / "holdout"), "", "dev/"])
def test_the_holdout_needs_its_exact_name_and_the_flag(name):
    for flag in (False, True):
        with pytest.raises(ValueError, match="named dev or holdout"):
            load(name, holdout=flag)
    with pytest.raises(ValueError, match="holdout=True"):
        load("holdout")
    assert (load().name, load("holdout", holdout=True).name) == SPLITS


@pytest.mark.parametrize("name", SPLITS)
def test_corpus_enters_the_ledger_and_every_reference_resolves(env, name):
    split = load(name, holdout=True)
    with env.pool.connection() as conn, conn.transaction():
        device = auth.create_device(conn, "synthetic", "test")
    for g in split.groups.values():
        with env.pool.connection() as conn:
            receipt = append_batch(conn, env.ctx.blobs, device, sha256_hex(g.raw), g.raw, 1 << 20)
        assert receipt == {"status": "stored", "records": len(g.records), "new": len(g.records), "same": 0, "refused": 0}
    assert env.scalar("SELECT count(*) FROM records") == sum(len(g.records) for g in split.groups.values())

    references = [ref for q in split.questions for ref in [e for wanted in q.needed for e in wanted] + (q.restricted or [])]
    assert len(references) > len(split.questions)
    with env.pool.connection() as conn:
        for ref in references:
            _, _, expected = split.resolve(ref)
            if ref.bookmark:
                cursor = conn.execute("SELECT cursor FROM sources WHERE source_id=%s", (ref.source,)).fetchone()["cursor"]
                assert query.bookmark(cursor)[1]
                continue
            rows = conn.execute("SELECT * FROM records WHERE source_id=%s AND kind=%s AND ext_id=%s", (ref.source, ref.kind, ref.ext_id)).fetchall()
            row, = [r for r in rows if ref.t_captured_ms in (None, int(r["t_captured"].timestamp() * 1000 + 0.5))]
            assert (row["payload"], row["gone"], row["t_event"]) == (expected["payload"], expected["gone"], expected["t_event"])
        for g in split.groups.values():
            for r in g.records:
                versions = [x for x in g.records if x["ext_id"] == r["ext_id"]]
                seq = conn.execute("SELECT seq FROM records WHERE source_id=%s AND ext_id=%s AND t_captured=%s", (r["source"], r["ext_id"], r["t_captured"])).fetchone()["seq"]
                assert query.get_record(conn, seq)["is_current"] == (r["captured_ms"] == max(x["captured_ms"] for x in versions))
    env.project()
    assert env.scalar("SELECT count(*) FROM projection_errors") == 0


def cited(q):
    return {e.ext_id for wanted in q.needed for e in wanted}


def test_runs_are_counted_from_cited_records_and_a_run_in_two_apps_counts_once():
    split = load()
    q = next(q for q in split.questions if q.id == "d18")
    runs = [r for r in split.groups["strides"].records if r["kind"] == "health.workout" and r["payload"]["type"] == "running" and r["t_event"].month == 3]
    assert {r["ext_id"] for r in runs} <= cited(q)
    same = {r["ext_id"]: (r["t_event"], r["t_event_end"], r["payload"]["distance_km"]) for r in runs}
    assert same["hk-2281"] == same["hk-2282"] and len(runs) == 5 and len(set(same.values())) == 4
    assert "four runs" in q.conclusions[0]


def test_the_home_date_of_the_memo_rests_on_a_record_that_states_the_home_time():
    split = load("holdout", holdout=True)
    q = next(q for q in split.questions if q.id == "h09")
    there, home = q.readings
    records = {r["ext_id"]: r for r in split.groups["paperwing"].records}
    memo, note = (records[e.ext_id] for e in home.evidence)
    assert "Home is on UTC+2 all summer" in note["payload"]["text"]
    for reading, offset in ((there, memo["tz_offset_min"]), (home, 120)):
        at = memo["t_event"].astimezone(timezone(timedelta(minutes=offset)))
        assert reading.conclusions[0].startswith(f"{at.day} September 2026, at {at:%H:%M} ")


# ───────────── rejections

def edit(split, change):
    def apply(root):
        path = root / split / "questions.json"
        data = read(path)
        change(data, {q["id"]: q for q in data["questions"]})
        write(path, data)
    return apply


def lines(group, change):
    def apply(root):
        path = root / f"{group}.jsonl"
        rows = [json.loads(x) for x in path.read_text().splitlines()]
        change(rows)
        path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    return apply


def both(*changes):
    return lambda root: [change(root) for change in changes]


def value(split, question, name, new):
    return edit(split, lambda data, q: q[question].__setitem__(name, new))


def add(split, question, name, *new):
    return edit(split, lambda data, q: q[question][name].extend(new))


def rename_group(root):
    (root / "holdout/idris.jsonl").rename(root / "holdout/boiler.jsonl")

    def change(data, _):
        data["groups"]["boiler"] = data["groups"].pop("idris")
        for q in data["questions"]:
            q["group"] = "boiler" if q["group"] == "idris" else q["group"]
    edit("holdout", change)(root)


def keep_few(data, _):
    kept = []
    for q in data["questions"]:
        if q["category"] not in {k["category"] for k in kept} or q["group"] not in {k["group"] for k in kept}:
            kept.append(q)
    data["questions"] = kept


FORUM = {"source": "mac:browser", "kind": "browser.visit", "ext_id": "visit-10412", "proves": "x"}
BOILER = {"source": "mac:codex", "kind": "agent.message", "ext_id": "bo1/1", "proves": "x"}
NOTE = {"source": "mac:notes", "kind": "note", "ext_id": "note-tidewater"}
PLAIN = {"source": "iphone:messages", "kind": "message", "ext_id": "msg-1", "t_event_ms": 1772000000000, "t_captured_ms": 1772000000000, "payload": {"text": "see you soon"}}
KEY = "The spare key is under the blue pot by the door."
SHOT = {"source": "iphone:photos", "kind": "screenshot", "ext_id": "photo-9", "t_event_ms": 1772000000000, "t_captured_ms": 1772000000000}
WALK = 8            # the line of a record in strides that no question uses

CASES = [
    ("cut-off questions", lambda root: (root / "dev/questions.json").write_text('{"callers": {'), {"unreadable"}),
    ("layout without groups", edit("dev", lambda data, q: data.pop("groups")), {"unreadable"}),
    ("stray file", lambda root: (root / "dev/notes.txt").write_text("x"), {"extra_file"}),
    ("misspelled record field", lines("dev/strides", lambda rows: rows[WALK].update(payloads={})), {"corpus", "entities", "evidence_missing", "scope_unknown"}),
    ("source only this Mac may write", lines("dev/strides", lambda rows: rows[WALK].update(source="secretary")), {"corpus", "entities", "evidence_missing", "scope_unknown"}),
    ("record without a capture time", lines("dev/strides", lambda rows: rows[WALK].pop("t_captured_ms")), {"unversioned"}),
    ("record without an id", lines("dev/strides", lambda rows: rows[WALK].pop("ext_id")), {"unversioned"}),
    ("same version twice", lines("dev/strides", lambda rows: rows.append(rows[WALK])), {"repeated_version"}),
    ("record in two groups", both(lines("dev/strides", lambda rows: rows.append(PLAIN)), lines("dev/boiler", lambda rows: rows.append(PLAIN))), {"record_in_two_groups"}),
    ("bookmark in two groups", lines("dev/boiler", lambda rows: rows.insert(0, {"local_helper_batch": 1, "cursors": {"iphone:health": {}}})), {"record_in_two_groups"}),
    ("event file nobody describes", lambda root: (root / "dev/other.jsonl").write_text(json.dumps(PLAIN) + "\n"), {"groups"}),
    ("question about an unknown group", value("dev", "d23", "group", "nowhere"), {"groups", "evidence_group"}),
    ("declared name that never occurs", edit("dev", lambda data, q: data["groups"]["boiler"]["entities"].append("Nowhere")), {"entities"}),
    ("scope without records", edit("dev", lambda data, q: data["callers"]["coding"].append(["mac:notes", "notes"])), {"scope_unknown"}),
    ("question without forbidden field", edit("dev", lambda data, q: q["d10"].pop("forbidden")), {"fields"}),
    ("unknown field", value("dev", "d10", "answer", "x"), {"fields"}),
    ("unknown category", value("dev", "d10", "category", "people"), {"fields"}),
    ("time without an offset", value("dev", "d10", "asked_at", "2026-05-04T10:05:00"), {"fields"}),
    ("evidence without what it proves", edit("dev", lambda data, q: q["d10"]["evidence"][0].pop("proves")), {"fields"}),
    ("evidence without an exact record", edit("dev", lambda data, q: q["d10"]["evidence"][0].pop("ext_id")), {"fields"}),
    ("no id", edit("dev", lambda data, q: q["d10"].pop("id")), {"fields"}),
    ("29 questions or fewer", edit("dev", keep_few), {"question_count"}),
    ("51 questions", edit("dev", lambda data, q: data["questions"].extend({**q["d01"], "id": f"x{n}"} for n in range(9))), {"question_count"}),
    ("id used twice in a split", value("dev", "d02", "id", "d01"), {"repeated_id"}),
    ("id used in both splits", value("holdout", "h01", "id", "d01"), {"repeated_id"}),
    ("holdout without a category", both(value("holdout", "h13", "category", "execution"), value("holdout", "h14", "category", "execution")), {"category_missing"}),
    ("undefined caller", value("dev", "d10", "caller", "nobody"), {"unknown_caller"}),
    ("asked before the records exist", value("dev", "d10", "asked_at", "2026-03-01T10:00:00+01:00"), {"asked_early"}),
    ("dangling evidence", edit("dev", lambda data, q: q["d01"]["evidence"][0].update(ext_id="visit-1")), {"evidence_missing"}),
    ("version that does not exist", edit("dev", lambda data, q: q["d09"]["evidence"][1].update(t_captured_ms=1)), {"evidence_missing"}),
    ("bookmark without a loss", add("dev", "d18", "evidence", {"source": "iphone:messages", "bookmark": "lost", "proves": "x"}), {"evidence_missing"}),
    ("one of two versions, not said which", edit("dev", lambda data, q: q["d09"]["evidence"][1].pop("t_captured_ms")), {"evidence_version"}),
    ("evidence from another event", add("dev", "d01", "evidence", BOILER), {"evidence_group"}),
    ("evidence the caller cannot read", add("dev", "d08", "evidence", FORUM), {"evidence_scope"}),
    ("reading with evidence the caller cannot read", value("dev", "d02", "caller", "household"), {"evidence_scope"}),
    ("evidence listed twice", edit("dev", lambda data, q: q["d01"]["evidence"].append(q["d01"]["evidence"][0])), {"evidence_repeated"}),
    ("answer without evidence", value("dev", "d01", "evidence", []), {"no_evidence"}),
    ("no acceptable conclusion", value("dev", "d01", "conclusions", []), {"no_conclusion"}),
    ("no forbidden claim", value("dev", "d01", "forbidden", []), {"no_forbidden"}),
    ("conclusion also forbidden", edit("dev", lambda data, q: q["d22"]["forbidden"].append(q["d22"]["conclusions"][0].upper().replace(",", " "))), {"contradiction"}),
    ("reading also forbidden", edit("dev", lambda data, q: q["d02"]["forbidden"].append(q["d02"]["readings"][0]["conclusions"][0])), {"contradiction"}),
    ("one reading only", edit("dev", lambda data, q: q["d02"]["readings"].pop()), {"readings"}),
    ("readings without a rule for asking back", edit("dev", lambda data, q: q["d02"].pop("ask_back")), {"readings"}),
    ("one conclusion set above the readings", add("dev", "d02", "conclusions", "On 4 March 2026."), {"readings"}),
    ("permission question without restricted records", edit("dev", lambda data, q: (q["d08"].pop("restricted"), q["d08"].pop("leaks"))), {"restricted"}),
    ("restricted records without leaks", edit("dev", lambda data, q: q["d08"].pop("leaks")), {"restricted"}),
    ("restricted record the caller can read", add("dev", "d08", "restricted", NOTE), {"restricted_visible"}),
    ("leak that is in no restricted record", add("dev", "d08", "leaks", "marmalade"), {"leak_absent"}),
    ("leak in the answer", add("dev", "d08", "uncertainty", "It was on Harbourcode."), {"leak_visible"}),
    ("leak in a readable record", lines("dev/tidewater", lambda rows: rows[2]["payload"].update(text="Seen on harbourcode?")), {"leak_visible"}),
    ("event group in both splits", rename_group, {"group_in_both_splits"}),
    ("record id in both splits", both(lines("dev/boiler", lambda rows: rows.append(PLAIN)), lines("holdout/idris", lambda rows: rows.append({**PLAIN, "payload": {"text": "later"}}))),
     {"record_in_both_splits"}),
    ("copied record under a new id", both(lines("dev/boiler", lambda rows: rows.append(PLAIN)), lines("holdout/idris", lambda rows: rows.append({**PLAIN, "ext_id": "msg-2"}))),
     {"record_in_both_splits"}),
    ("message in one split, a screenshot of it in the other", both(lines("dev/boiler", lambda rows: rows.append({**PLAIN, "payload": {"text": KEY}})),
     lines("holdout/idris", lambda rows: rows.append({**SHOT, "payload": {"ocr_text": "14:02\nJo\nthe spare key is under the\nblue pot by the door\nDelivered"}}))), {"text_in_both_splits"}),
    ("declared name in the other split", add("dev", "d01", "uncertainty", "the friend called idris may know"), {"name_in_both_splits"}),
    ("undeclared name in both splits", both(add("dev", "d01", "uncertainty", "ask Zubrowka"), add("holdout", "h01", "uncertainty", "ask Zubrowka")), {"name_in_both_splits"}),
    ("reference number in both splits", both(add("dev", "d01", "uncertainty", "see zx-5519"), add("holdout", "h01", "uncertainty", "see zx-5519.")), {"name_in_both_splits"}),
    ("phone number in both splits", both(add("dev", "d01", "uncertainty", "+44 7700 900999"), add("holdout", "h01", "uncertainty", "+447700 900999")), {"name_in_both_splits"}),
    ("confirmations that cannot be read", lambda root: (root / "confirmations.json").write_text('{"d01": true}'), {"confirmations"}),
    ("confirmation of nothing", lambda root: write(root / "confirmations.json", {"z99": "0" * 64}), {"confirmation_unknown"}),
    ("confirmation of other content", lambda root: write(root / "confirmations.json", {"d01": "0" * 64}), {"confirmation_stale"}),
]


@pytest.mark.parametrize("change, expected", [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_each_defect_is_rejected_for_its_own_reason(copy, change, expected):
    assert codes(copy) == set()
    change(copy)
    assert codes(copy) - {"manifest"} == expected


def test_every_rejection_has_a_case():
    assert set().union(*(c[2] for c in CASES)) == set(PROBLEMS) - {"manifest", "unconfirmed"}


@pytest.mark.parametrize("one, other", [
    ({"text": KEY}, {"transcript": f"Before I forget. {KEY} Thanks"}),
    ({"subject": f"Re: {KEY[:-1]}"}, {"title": "Keys", "text": KEY.upper()}),
    ({"title": "Moving day", "text": "钥匙在门口蓝色花盆下面。"}, {"ocr_text": "周二\n钥匙在门口蓝色花盆下面\n已读"}),
])
def test_the_same_text_is_found_in_any_field_and_from_either_side(copy, one, other):
    for left, right in ((one, other), (other, one)):
        shutil.rmtree(copy)
        shutil.copytree(PUBLIC, copy)
        write(copy / "confirmations.json", {})
        lines("dev/boiler", lambda rows: rows.append({**PLAIN, "payload": left}))(copy)
        lines("holdout/idris", lambda rows: rows.append({**SHOT, "payload": right}))(copy)
        assert codes(copy) - {"manifest"} == {"text_in_both_splits"}


def test_unrelated_events_may_share_a_moment_a_kind_and_a_short_phrase(copy):
    lines("dev/boiler", lambda rows: rows.append({**PLAIN, "payload": {"text": "The spare key is under the blue pot. I have not sent it."}}))(copy)
    lines("holdout/idris", lambda rows: rows.append({**SHOT, "payload": {"ocr_text": "The spare tyre is in the boot\nI have not sent it"}}))(copy)
    assert codes(copy) == {"manifest"}


@pytest.mark.parametrize("name", ["dev/questions.json", "dev/boiler.jsonl", "holdout/idris.jsonl", "manifest.json"])
def test_edited_file_no_longer_matches_the_manifest(copy, name):
    path = copy / name
    path.write_text(path.read_text() + "\n")
    assert codes(copy) == {"manifest"}
    ran = command("check", root=copy)
    assert ran.returncode == 1 and "manifest.json is missing or does not match the files" in ran.stderr


# ───────────── broken input

def confirm_all(root):
    for name in SPLITS:
        split = load(name, holdout=True, root=root)
        ids = [q.id for q in split.questions]
        confirm(ticked(sheet(split), *ids), root, ask=lambda _: str(len(ids)))


BROKEN = [
    ("both question files missing", lambda root: [(root / name / "questions.json").unlink() for name in SPLITS]),
    ("one question file missing", lambda root: (root / "holdout/questions.json").unlink()),
    ("cut-off questions", lambda root: (root / "dev/questions.json").write_text('{"callers": {')),
    ("invalid question", edit("dev", lambda data, q: q["d10"].pop("forbidden"))),
    ("event file missing", lambda root: (root / "holdout/idris.jsonl").unlink()),
    ("cut-off event file", lambda root: (root / "holdout/idris.jsonl").write_text('{"source": ')),
    ("confirmations missing", lambda root: (root / "confirmations.json").unlink()),
    ("cut-off confirmations", lambda root: (root / "confirmations.json").write_text('{"d01": "')),
]


def inside(root, monkeypatch, capsys, *args):
    """The same command line in this process: exit code, output, errors."""
    monkeypatch.setattr(memory_set, "PUBLIC", root)
    try:
        code = memory_set.main([*args])
    except SystemExit as e:
        code = e.code
    out, err = capsys.readouterr()
    return (1, out, f"{err}{code}\n") if isinstance(code, str) else (code, out, err)


@pytest.mark.parametrize("change", [c[1] for c in BROKEN], ids=[c[0] for c in BROKEN])
def test_broken_input_fails_keeps_the_manifest_and_never_counts_as_confirmed(copy, change, monkeypatch, capsys):
    confirm_all(copy)
    before = (copy / "manifest.json").read_bytes()
    code, out, err = inside(copy, monkeypatch, capsys, "check", "--confirmed")
    assert (code, err) == (0, "") and "every question is confirmed by the user" in out and read(copy / "manifest.json")["status"] == "confirmed"
    change(copy)
    for args in (("manifest",), ("check",), ("check", "--confirmed")):
        code, out, err = inside(copy, monkeypatch, capsys, *args)
        assert code == 1 and err and "confirmed by the user" not in out and "OK" not in out
        assert (copy / "manifest.json").read_bytes() == before


def test_the_commands_fail_when_no_question_file_is_there(copy):
    before = (copy / "manifest.json").read_bytes()
    BROKEN[0][1](copy)
    for args in (("manifest",), ("check", "--confirmed")):
        ran = command(*args, root=copy)
        assert ran.returncode == 1 and "questions.json is missing" in ran.stderr and "Traceback" not in ran.stderr and "confirmed by the user" not in ran.stdout
    assert (copy / "manifest.json").read_bytes() == before


@pytest.mark.parametrize("old", ["missing", "cut off", "from before an edit"])
def test_a_manifest_that_is_only_out_of_date_is_written_again(copy, old):
    path = copy / "manifest.json"
    wanted = path.read_bytes()
    if old == "missing":
        path.unlink()
    elif old == "cut off":
        path.write_bytes(wanted[:100])
    else:
        confirm(ticked(sheet(load(root=copy)), "d01"), copy, ask=lambda _: "1")
        add("dev", "d01", "uncertainty", "One more remark.")(copy)
    assert "manifest" in codes(copy) and command("check", root=copy).returncode == 1
    assert command("manifest", root=copy).returncode == 0
    if old == "from before an edit":                    # d01 was confirmed before the edit and is pending again
        assert codes(copy) == {"confirmation_stale"} and read(path)["confirmation"] == {"confirmed": 0, "pending": 42}
    else:
        assert path.read_bytes() == wanted and codes(copy) == set()


# ───────────── confirmation

def ticked(text, *ids):
    for i in ids:
        text, n = re.subn(rf"- \[ \] confirm {i} ", f"- [x] confirm {i} ", text)
        assert n == 1
    return text


def test_only_ticked_questions_are_recorded_after_the_typed_answer(copy):
    text = sheet(load(root=copy))
    assert text.count("- [ ] confirm ") == len(load(root=copy).questions) and "[x]" not in text
    for sent, answer, why in ((text, "0", "no ticked question"), (ticked(text, "d01"), "", "nothing was recorded"), (ticked(text, "d01"), "y", "nothing was recorded"),
                              (ticked(text, "d01").replace("- [x] confirm d01 ", "- [x] confirm d01  "), "1", "line was changed")):
        with pytest.raises(ValueError, match=why):
            confirm(sent, copy, ask=lambda _: answer)
        assert read(copy / "confirmations.json") == {}
    assert confirm(ticked(text, "d03", "d01"), copy, ask=lambda _: "2") == ["d01", "d03"]
    saved, manifest = read(copy / "confirmations.json"), read(copy / "manifest.json")
    assert saved.keys() == {"d01", "d03"} and codes(copy) == set()
    assert manifest["status"] == "candidate" and manifest["confirmation"] == {"confirmed": 2, "pending": 40}
    assert {i for i, q in manifest["questions"].items() if q["confirmed"]} == {"d01", "d03"}


def test_editing_a_confirmed_question_its_records_or_its_scope_withdraws_the_confirmation(copy):
    old = ticked(sheet(load(root=copy)), "d01", "d08", "d24")
    confirm(old, copy, ask=lambda _: "3")
    add("dev", "d01", "uncertainty", "One more remark.")(copy)
    write_manifest(copy)
    assert [(p.code, p.name) for p in examine(copy)[1]] == [("confirmation_stale", "d01")]
    assert read(copy / "manifest.json")["confirmation"]["confirmed"] == 2
    with pytest.raises(ValueError, match="changed since the sheet was printed: d01"):
        confirm(old, copy, ask=lambda _: "3")
    confirm(ticked(sheet(load(root=copy)), "d01"), copy, ask=lambda _: "1")
    assert codes(copy) == set()
    lines("dev/boiler", lambda rows: rows[0]["payload"].update(text="Asked Ferrant and Coldharbour for a quote."))(copy)
    write_manifest(copy)
    assert [(p.code, p.name) for p in examine(copy)[1]] == [("confirmation_stale", "d24")]
    edit("dev", lambda data, q: data["callers"]["coding"].remove(["mac:git", "git.tag"]))(copy)
    write_manifest(copy)
    assert [(p.code, p.name) for p in examine(copy)[1]] == [("confirmation_stale", "d08"), ("confirmation_stale", "d24")]


def test_strict_check_fails_until_every_question_is_confirmed(copy):
    ran = command("check", "--confirmed", root=copy)
    assert ran.returncode == 1 and len(ran.stderr.splitlines()) == 42 and "candidate set, 42 questions await" in ran.stdout
    for split in SPLITS:
        s = load(split, holdout=True, root=copy)
        ids = [q.id for q in s.questions]
        if split == "holdout":
            ids, last = ids[:-1], ids[-1]
        confirm(ticked(sheet(s), *ids), copy, ask=lambda _: str(len(ids)))
    ran = command("check", "--confirmed", root=copy)
    assert ran.returncode == 1 and len(ran.stderr.splitlines()) == 1 and f"holdout/{last}:" in ran.stderr
    confirm(ticked(sheet(s), last), copy, ask=lambda _: "1")
    assert command("check", "--confirmed", root=copy).returncode == 0
    assert read(copy / "manifest.json")["status"] == "confirmed"


def test_confirm_command_needs_a_terminal_and_a_typed_answer(copy, tmp_path):
    page = tmp_path / "sheet.md"
    page.write_text(ticked(sheet(load(root=copy)), "d01"))
    ran = command("confirm", str(page), root=copy, input="1\n")
    assert ran.returncode == 1 and "only runs in a terminal" in ran.stderr and read(copy / "confirmations.json") == {}
    for typed, recorded in ((b"\n", set()), (b"1\n", {"d01"})):
        ours, theirs = pty.openpty()
        start = f"import sys; from pathlib import Path; from evaluation import memory_set as m; m.PUBLIC = Path({str(copy)!r}); sys.exit(m.main(['confirm', {str(page)!r}]))"
        process = subprocess.Popen([sys.executable, "-c", start], cwd=ROOT, stdin=theirs, stdout=theirs, stderr=subprocess.DEVNULL)
        os.write(ours, typed)
        assert (process.wait(30) == 0) == bool(recorded)
        os.close(ours), os.close(theirs)
        assert read(copy / "confirmations.json").keys() == recorded


# ───────────── private sets

CANARY = "kanari"
@pytest.fixture()
def secret_set(tmp_path):
    """A made-up private set in which every free text, name, id, source and file name carries the canary."""
    root = tmp_path / f"{CANARY}-folder"
    for split in SPLITS:
        name, source, ext = f"{CANARY}-event-{split}", f"{CANARY}:{split}", f"{CANARY}-{split}-1"
        (root / split).mkdir(parents=True)
        (root / split / f"{name}.jsonl").write_text(json.dumps({**PLAIN, "source": source, "ext_id": ext, "payload": {"text": f"{CANARY} {split} text"}}) + "\n")
        write(root / split / "questions.json", {
            "callers": {f"{CANARY} caller": [[source, "message"]]}, "groups": {name: {"about": f"{CANARY} about", "entities": [f"{CANARY} {split} text"]}},
            "questions": [{"id": f"{CANARY}-{split}", "group": name, "category": "decision", "question": f"{CANARY} question?", "asked_at": "2026-05-04T09:00:00+02:00",
                           "caller": f"{CANARY} caller", "expected": "answer", "evidence": [{"source": source, "kind": "message", "ext_id": ext, "proves": f"{CANARY} proof"}],
                           "conclusions": [f"{CANARY} yes"], "forbidden": [f"{CANARY} no"], "uncertainty": []}]})
    return root


def only_anonymous(ran, root):
    """The output has exactly this shape: counts, and two sorted lists of keyed ids. Nothing in it is about one question or one event."""
    assert ran.stderr == "" and CANARY not in ran.stdout.casefold() and str(root) not in ran.stdout
    summary = json.loads(ran.stdout)
    if "stopped" in summary:
        assert re.fullmatch(r"[A-Za-z]+", summary["stopped"]) and len(summary) == 1
        return summary
    number = lambda x: type(x) is int      # noqa: E731
    assert list(summary) == ["counts", "matrix", "problems", "questions", "groups"]
    assert list(summary["counts"]) == ["questions", "event_groups", "records"] and all(map(number, summary["counts"].values()))
    assert tuple(summary["matrix"]) == CATEGORIES and all(tuple(row) == SPLITS and all(map(number, row.values())) for row in summary["matrix"].values())
    assert summary["problems"].keys() <= PROBLEMS.keys() and all(map(number, summary["problems"].values()))
    for kind in ("questions", "groups"):
        ids = summary[kind]
        assert ids == sorted(set(ids)) and all(re.fullmatch(rf"{kind[0]}-[0-9a-f]{{12}}", x) for x in ids)
    return summary


def report(root):
    """The lines about single questions and events in the local report, by anonymous id."""
    head, _ = (root / "report.txt").read_text().split("\n\n", 1)
    return {line.split(" | ")[0]: line.split(" | ")[1:] for line in head.splitlines()}


def test_private_set_prints_only_anonymous_ids_and_counts(secret_set):
    ran = command("private", private_root=secret_set)
    summary, local = only_anonymous(ran, secret_set), report(secret_set)
    assert ran.returncode == 0 and local.keys() == {*summary["questions"], *summary["groups"]}
    assert {k: v for k, v in summary.items() if k not in ("questions", "groups")} == {
        "counts": {"questions": 2, "event_groups": 2, "records": 2}, "problems": {}, "matrix": {c: {name: int(c == "decision") for name in SPLITS} for c in CATEGORIES}}
    groups = {local[x][0]: x for x in summary["groups"]}
    assert sorted(local[x] for x in summary["questions"]) == [[f"{name}/{CANARY}-{name}", f"decision, {groups[f'{name}/{CANARY}-event-{name}']}"] for name in SPLITS]
    assert command("private", private_root=secret_set).stdout == ran.stdout
    plain = sha256(f"{CANARY}-dev".encode()).hexdigest()[:12]
    (secret_set / "key").unlink()
    again = only_anonymous(command("private", private_root=secret_set), secret_set)
    assert not {*again["questions"]} & {*summary["questions"]} and f"q-{plain}" not in summary["questions"]
    assert (secret_set / "key").stat().st_mode & 0o077 == (secret_set / "report.txt").stat().st_mode & 0o077 == 0


def first(root):
    return next((root / "dev").glob("*.jsonl"))


PRIVATE_CASES = [
    ("malformed questions", lambda root: (root / "dev/questions.json").write_text(f'{{"{CANARY}": "{CANARY}'), "unreadable"),
    ("questions that are not UTF-8", lambda root: (root / "dev/questions.json").write_bytes(b'{"' + CANARY.encode() + b'\xff'), "unreadable"),
    ("missing questions", lambda root: (root / "dev/questions.json").unlink(), "unreadable"),
    ("malformed event line", lambda root: first(root).write_text(f'{{"source": "{CANARY}"'), "corpus"),
    ("unknown event field", lambda root: first(root).write_text(json.dumps({**PLAIN, f"{CANARY}_field": 1}) + "\n"), "corpus"),
    ("bad reference", edit("dev", lambda data, q: data["questions"][0]["evidence"][0].update(ext_id=f"{CANARY}-gone")), "evidence_missing"),
    ("evidence outside the scope", edit("dev", lambda data, q: data["callers"].update({f"{CANARY} caller": []})), "evidence_scope"),
    ("unknown question field", edit("dev", lambda data, q: data["questions"][0].update({f"{CANARY}_field": CANARY})), "fields"),
    ("invalid category", edit("dev", lambda data, q: data["questions"][0].update(category=CANARY)), "fields"),
    ("question without a usable id", edit("dev", lambda data, q: data["questions"][0].update(id={CANARY: CANARY})), "fields"),
    ("undefined caller", edit("dev", lambda data, q: data["questions"][0].update(caller=f"{CANARY} other")), "unknown_caller"),
    ("contradiction", edit("dev", lambda data, q: data["questions"][0].update(forbidden=[f"{CANARY} yes"])), "contradiction"),
    ("name in both splits", edit("dev", lambda data, q: data["questions"][0].update(uncertainty=[f"{CANARY} holdout text"])), "name_in_both_splits"),
    ("stray file", lambda root: (root / f"dev/{CANARY}.txt").write_text(CANARY), "extra_file"),
]


@pytest.mark.parametrize("change, code", [c[1:] for c in PRIVATE_CASES], ids=[c[0] for c in PRIVATE_CASES])
def test_private_errors_never_show_content(secret_set, change, code):
    change(secret_set)
    ran = command("private", private_root=secret_set)
    summary = only_anonymous(ran, secret_set)
    assert ran.returncode == 1 and code in summary["problems"]
    text = (secret_set / "report.txt").read_text()
    assert CANARY in text and PROBLEMS[code] in text and len(text.split("\n\n", 1)[1].splitlines()) == sum(summary["problems"].values())


def test_private_command_stops_without_content_when_it_cannot_work(secret_set, monkeypatch, capsys):
    ran = command("private", private_root=secret_set / f"{CANARY}-absent")
    assert ran.returncode == 2 and only_anonymous(ran, secret_set) == {"stopped": "FileNotFoundError"}
    ran = command("private", str(secret_set), private_root=secret_set)
    assert ran.returncode == 2 and ran.stdout == "" and CANARY not in ran.stderr and "usage:" in ran.stderr

    def fail(split):
        raise RuntimeError(f"{CANARY} {secret_set}")
    monkeypatch.setattr(memory_set, "check_split", fail)
    monkeypatch.setattr(memory_set, "PRIVATE", secret_set)
    assert memory_set.main(["private"]) == 2
    out, err = capsys.readouterr()
    assert json.loads(out) == {"stopped": "RuntimeError"} and err == ""


def test_private_folder_is_ignored_by_git():
    assert memory_set.PRIVATE == ROOT / "data/exams/memory"
    assert subprocess.run(["git", "check-ignore", "-q", "data/exams/memory/dev/questions.json"], cwd=ROOT).returncode == 0
