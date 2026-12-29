"""collectors/delivery.py: what a refusal lets it skip, by the request that was refused (#43, shared with #52 and #53). No database. All data is invented.

Real: the client, the batch parser, the check of the bookmark, the version rules. Faked: the network and storage, `Ledger` of tests/test_stream_identity.py.
The same through a file that grows, with the size of what really leaves: tests/test_session_replay.py, and with the real service tests/test_session_replay_ledger.py.

  env -i HOME=… TMPDIR=… PATH=/usr/bin:/bin PYTHONPATH=. python -m pytest --noconftest tests/test_delivery.py"""

from __future__ import annotations

import hashlib
import random
from pathlib import Path

import httpx
import pytest
from test_apple_notes import Store, counts, texts
from test_stream_identity import DAY, SOURCE, Ledger, T

from collectors.delivery import Item, deliver
from local_helper.client import Client, UploadError

TOO_LARGE = "a file is over the size limit"


class Service:
    """The ledger in memory behind limits of its own. `refuse` answers the next request of that kind instead. `asked` has every request and its answer."""

    def __init__(self) -> None:
        self.ledger, self.batch, self.file, self.refuse, self.asked = Ledger(), 1 << 26, 1 << 26, {}, []
        self.client = Client(token="device-a", http=httpx.Client(base_url="http://ledger.invalid", transport=httpx.MockTransport(self.answer)))

    def answer(self, request: httpx.Request) -> httpx.Response:
        path, size = request.url.path, len(request.content)
        kind = path.split("/")[2] if "sha256" not in path else "file" if "/blobs/" in path else "batch"      # exchange, blobs (which are missing), file, batch
        if kind in self.refuse:
            status, body = self.refuse.pop(kind)
            r = httpx.Response(status, text=body) if isinstance(body, str) else httpx.Response(status, json=body)
        elif size > {"file": self.file, "batch": self.batch}.get(kind, size):
            r = httpx.Response(413, json={"detail": "too large"})
        else:
            r = self.ledger.answer(request)
        self.asked.append((kind, r.status_code))
        return r

    def deliver(self, *items: Item) -> dict:
        """From the saved bookmark. `at`: the last item that is accounted for."""
        state = (self.ledger.cursors.get(SOURCE) or {}).get("x") or {"at": None, "stuck": {}}
        return deliver(lambda records, state, files: self.client.upload(records, files, {SOURCE: {"x": state}}), state, list(items),
                       lambda state, items, _sent: state | {"at": items[-1].key}, DAY)

    @property
    def stored(self) -> tuple:
        return {x: len(v) for (_, _, x), v in self.ledger.rows.items()}, (self.ledger.cursors.get(SOURCE) or {}).get("x")


def item(key: str, *files: bytes, text: str = "") -> Item:
    named = {hashlib.sha256(f).hexdigest(): (f, None) for f in files}
    return Item(key, {"source": SOURCE, "kind": "x", "ext_id": key, "t_event_ms": T, "t_captured_ms": T, "payload": {"title": key, "text": text},
                      "blobs": [{"sha256": sha, "role": "original"} for sha in named]}, files=named)


def bad_batch(*lines: int) -> dict:
    return {"error": "bad_batch", "detail": "", "bad": [{"line": n, "error": "too odd"} for n in lines]}


@pytest.mark.parametrize("kind, status, body, why", [
    ("file", 413, {"detail": "这批太大，请拆小"}, TOO_LARGE), ("file", 413, "<html>", TOO_LARGE),      # the words are for people, and those of a proxy are its own
    ("file", 422, {"error": "hash_mismatch"}, None), ("file", 422, bad_batch(), None), ("file", 403, {"detail": "没有 write 权限"}, None), ("file", 500, {}, None),
    ("blobs", 413, {"detail": "文件太大"}, None), ("blobs", 500, {}, None),
    ("batch", 413, {"detail": "文件太大"}, None), ("batch", 413, "", None), ("batch", 422, bad_batch(), None), ("batch", 422, bad_batch(1), None),
    ("batch", 422, bad_batch(1, 2), None), ("batch", 422, bad_batch(2), "too odd"), ("batch", 500, {}, None),
])
def test_only_the_refused_file_or_a_listed_record_is_a_reason_to_go_on_without_an_item(kind, status, body, why):
    """One item with a file, and one refusal. Everything else ends the run where it was, and the next run delivers the item once."""
    s, a = Service(), item("a", b"file")
    assert s.deliver(item("before"))["new"] == 1
    s.refuse[kind], before = (status, body), s.stored
    if why:
        assert s.deliver(a) == {"new": 0, "same": 0, "refused": 0, "stuck": 1, "lost": 0}
        assert s.stored == (before[0], {"at": "a", "stuck": {"a": f"{why} (since {DAY})"}})
        return
    with pytest.raises(UploadError) as e:
        s.deliver(a)
    assert (e.value.status, e.value.body, s.stored) == (status, body, before) and s.asked[-1] == (kind, status)
    assert e.value.blob == (next(iter(a.files)) if kind == "file" else None)
    assert s.deliver(a) == {"new": 1, "same": 0, "refused": 0, "stuck": 0, "lost": 0} and s.stored == ({"before": 1, "a": 1}, {"at": "a", "stuck": {}})


def test_a_refused_file_names_every_item_that_has_it_and_no_other():
    """As the attachments of a note will be (#53): several files in one item, and one file in several. Nothing is split, and the file is tried once."""
    s, big = Service(), b"big" * 100
    s.file = 100
    assert s.deliver(item("a"), item("b", big), item("c", b"small", big), item("d", b"small"), item("e")) == {"new": 3, "same": 0, "refused": 0, "stuck": 2, "lost": 0}
    assert s.stored == ({"a": 1, "d": 1, "e": 1}, {"at": "e", "stuck": dict.fromkeys("bc", f"{TOO_LARGE} (since {DAY})")})
    assert s.asked.count(("file", 413)) == 1 and [x for x in s.asked if x[0] == "batch"] == [("batch", 200)]


def test_a_list_of_missing_files_that_is_too_large_is_split_like_a_batch():
    """Which files are missing is asked for all of them together. Less at once is safe, whatever was too large: nothing is skipped."""
    s = Service()
    s.refuse["blobs"] = 413, {}
    assert s.deliver(item("a", b"1"), item("b", b"2"))["new"] == 2 and s.stored == ({"a": 1, "b": 1}, {"at": "b", "stuck": {}})
    assert [x for x in s.asked if x[0] == "batch"] == [("batch", 200)] * 2


def test_an_error_that_does_not_say_which_request_it_was_skips_nothing():
    """`UploadError(status, body)` is what others raise and read, and it stays as it was."""
    e = UploadError(413, {"detail": "x"})
    assert (e.status, e.body, e.blob, str(e), e.retryable, e.bookmark_changed) == (413, {"detail": "x"}, None, "HTTP 413: {'detail': 'x'}", False, False)

    def save(*_) -> dict:
        raise e
    with pytest.raises(UploadError) as raised:
        deliver(save, {"stuck": {}}, [item("a", b"file")], lambda state, *_: state, DAY)
    assert raised.value is e


@pytest.mark.parametrize("page", [1, 100])
def test_a_note_that_fits_in_no_batch_stops_the_scan_and_arrives_when_it_fits(tmp_path, page):
    """The caller of #52. The notes before it are accepted, it is never called refused, and the later ones wait with it."""
    s = Service()
    store = Store(tmp_path / "notes" / "NoteStore.sqlite", s.ledger)
    store.client = s.client
    a, b, c = store.note(10, "A", "a"), store.note(11, "B", "".join(random.Random(43).choices([chr(n) for n in range(0x4E00, 0x9FA5)], k=30_000))), store.note(12, "C", "c")
    with pytest.raises(UploadError):
        s.batch = 20_000
        store.start(page=page)
    for _ in range(2):
        assert [len(texts(s.ledger, n)) for n in (a, b, c)] == [1, 0, 0] and store.mark["stuck"] == {} and [*store.mark["notes"]] == [a]
        with pytest.raises(UploadError) as e:
            store.scan(page=page)
        assert (e.value.status, e.value.blob) == (413, None)
    s.batch = 1 << 26
    assert store.scan(page=page) == counts(new=2) and store.scan(page=page) == counts()
    assert [len(texts(s.ledger, n)) for n in (a, b, c)] == [1, 1, 1]
