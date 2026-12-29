"""采集端用的客户端。服务器上的采集器直接用它；iPhone App 照着它的步骤用 Swift 写一遍。

上传一批数据的固定步骤：
  1. 问服务器哪些文件它还没有（/v1/blobs/held）
  2. 把没有的文件按指纹传上去（PUT /v1/blobs/sha256:…）
  3. 把记录写成 JSONL、压缩、算指纹，按指纹上传（PUT /v1/batches/sha256:…）
每一步都可以原样重发，结果不变。
接口在本机，送的是原文：直连，不看系统的代理（trust_env=False）。
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Any, Iterator

import httpx
import zstandard

MAX_PAYLOAD_BYTES = 512 * 1024      # 一条记录的 payload 最大多少（docs/protocol.md）
_SURROGATE = re.compile("[\ud800-\udfff]")


class UploadError(Exception):
    """blob：没收的是哪一个文件（指纹），只有 put_blob 抛的有。None：没收的是别的请求（问书签、问缺哪些文件、送这一批），或者抛的人没说。
    413 要靠它分清是这个文件太大还是这一批太大；body 里的说明是给人看的。"""

    def __init__(self, status: int, body, blob: str | None = None):
        super().__init__(f"HTTP {status}: {body}")
        self.status, self.body, self.blob = status, body, blob

    @property
    def retryable(self) -> bool:
        """网络问题、服务器忙：等会儿再试。其余：这批有问题，隔离。"""
        return self.status >= 500 or self.status in (408, 429)

    @property
    def bookmark_changed(self) -> bool:
        """带条件的一批没收：问过书签以后，别的写的换过它。重新问，看清换的是哪一项，再决定接着送还是停；不能不看就拿新的版本再送。"""
        return self.status == 409 and isinstance(self.body, dict) and self.body.get("error") == "bookmark_changed"


def temporary(e: Exception) -> bool:
    """等一会儿、从原来的书签再来就好的：连不上、断在半路、超时，那头 5xx、太忙。
    令牌不对、地址写错不是：等多久都一样，要人来改。"""
    if isinstance(e, UploadError):
        return e.retryable
    if isinstance(e, httpx.HTTPStatusError):
        return UploadError(e.response.status_code, None).retryable
    return isinstance(e, httpx.TransportError) and not isinstance(e, (httpx.UnsupportedProtocol, httpx.LocalProtocolError))


def storable(v: Any) -> Any:
    """总账存得下的样子：PostgreSQL 的 jsonb 不收 NUL（去掉），UTF-8 写不出落单的代理项（换成 �）。
    识别出的字、邮件头里真会有。原样的那一份在文件里。"""
    if isinstance(v, str):
        return _SURROGATE.sub("\ufffd", v.replace("\x00", ""))
    if isinstance(v, dict):
        return {storable(k): storable(x) for k, x in v.items()}
    return [storable(x) for x in v] if isinstance(v, list) else v


def lines(r: httpx.Response) -> Iterator[str]:
    """正在收的回答，一行一行，只按 \\n 分。httpx 的 iter_lines 见了 U+2028、U+0085 这些也分：字里有它们，一行 JSON 就断成两截。"""
    rest = b""
    for part in r.iter_bytes():
        *whole, rest = (rest + part).split(b"\n")
        yield from (x.decode("utf-8", "replace").removesuffix("\r") for x in whole)
    if rest:
        yield rest.decode("utf-8", "replace")


def saved_bookmark(answer: dict, source: str) -> dict:
    """exchange 的回答里这个来源的书签；从没收到过是空的。
    不给看的（denied）不是空的：抛错，和这时送一批带书签的会得到的一样（403 not_authorized）。当成空的就会从头再来，还会盖住存着的书签。"""
    if denied := [d for d in answer.get("denied") or [] if d["source"] == source]:
        raise UploadError(403, {"error": "not_authorized", "denied": denied})
    return (answer["sources"][source] or {}).get("cursor") or {}


def bookmark_version(answer: dict, source: str) -> str | None:
    """同一个回答里，这个来源的书签是哪一版：原样交给 upload 的 if_cursors。没收到过、清空过的也有版本。
    None：这台服务器不会按条件换书签，要靠它的流先停着。不给看的和 saved_bookmark 一样抛错。"""
    saved_bookmark(answer, source)
    return (answer.get("if_cursors") or {}).get(source)


def payload_bytes(payload: dict) -> int:
    return len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


class Client:
    def __init__(self, base_url: str = "", token: str = "", http: httpx.Client | None = None):
        self.http = http or httpx.Client(base_url=base_url, timeout=120, trust_env=False)
        self.headers = {"Authorization": f"Bearer {token}"}

    def _check(self, r: httpx.Response, blob: str | None = None) -> dict:
        if r.status_code >= 400:
            try:
                body = r.json()
            except ValueError:
                body = r.text
            raise UploadError(r.status_code, body, blob)
        return r.json()

    @classmethod
    def pair(cls, base_url: str, code: str, name: str, platform: str,
             http: httpx.Client | None = None) -> tuple["Client", dict]:
        http = http or httpx.Client(base_url=base_url, timeout=120, trust_env=False)
        r = http.post("/v1/pair", json={"code": code, "name": name, "platform": platform})
        if r.status_code >= 400:
            raise UploadError(r.status_code, r.text)
        out = r.json()
        return cls(token=out["token"], http=http), out

    def exchange(self, sources: list[str]) -> dict:
        """接着送以前问书签：回答交给 saved_bookmark 读，不要自己把 null 当成空的。"""
        return self._check(self.http.post("/v1/exchange", json={"sources": sources}, headers=self.headers))

    def status(self) -> dict:
        return self._check(self.http.get("/v1/status", headers=self.headers))

    def put_blob(self, data: bytes, mime: str | None = None, *, source: str) -> str:
        """source：这个文件是哪个来源的。它没被允许采集、保留时，服务器一个字节都不存（403）。"""
        sha = hashlib.sha256(data).hexdigest()
        headers = {**self.headers, "Local-Helper-Source": source}
        if mime:
            headers["Content-Type"] = mime
        self._check(self.http.put(f"/v1/blobs/sha256:{sha}", content=data, headers=headers), sha)
        return sha

    def upload(self, records: list[dict], blobs: dict[str, tuple[bytes, str | None]] | None = None,
               cursors: dict | None = None, compress: bool = True, *, if_cursors: dict[str, str] | None = None) -> dict:
        """records：每条是一个字典（字段见 docs/protocol.md）。
        blobs：{指纹: (内容, 类型)}，是这批记录引用到的文件。
        if_cursors：{来源: bookmark_version}，cursors 里的每个来源都要有。书签还是那一版才收；不是就整批不收，抛 UploadError（bookmark_changed）。
        这一批的文件跟着删，再送要从问缺哪些文件开始：再调一次 upload。
        不写就和以前一样，谁后写算谁的；只有书签里写着只能带条件换的（conditional）换不掉，整批不收（409 bookmark_protected）。"""
        blobs = blobs or {}
        if blobs:
            source = {b["sha256"]: r["source"] for r in records for b in r.get("blobs", [])}
            held = self._check(self.http.post("/v1/blobs/held", json={"sha256": sorted(blobs)},
                                              headers=self.headers))
            for sha in held["missing"]:
                data, mime = blobs[sha]
                self.put_blob(data, mime, source=source[sha])

        header = {"local_helper_batch": 1, "created_ms": int(time.time() * 1000)}
        if cursors:
            header["cursors"] = cursors
        if if_cursors is not None:
            header |= {"local_helper_batch": 2, "if_cursors": if_cursors}      # 2：不会按条件换的服务器整批不收，不会当没看见
        lines = [json.dumps(header, ensure_ascii=False, separators=(",", ":"))]
        lines += [json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in records]
        return self.put_batch(("\n".join(lines) + "\n").encode("utf-8"), compress)

    def put_batch(self, jsonl: bytes, compress: bool = True) -> dict:
        raw = zstandard.ZstdCompressor(level=6).compress(jsonl) if compress else jsonl
        sha = hashlib.sha256(raw).hexdigest()
        return self._check(self.http.put(f"/v1/batches/sha256:{sha}", content=raw, headers=self.headers))

    def get(self, path: str, **params) -> dict:
        return self._check(self.http.get(path, params={k: v for k, v in params.items() if v is not None},
                                         headers=self.headers))
