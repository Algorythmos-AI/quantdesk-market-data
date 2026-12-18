# Ported from trading-lab-research@96b66c09 src/wt/ops/r2.py; changes: httpx without redirects instead of requests, credentials only from qd_ secret files (never the environment), https only, no lease or clock helpers.
"""A minimal S3 client for Cloudflare R2 (AWS Signature V4): GET, HEAD, PUT with If-Match / If-None-Match (a
conditional create is what makes the tape archive write-once), and one page of a ListObjectsV2 listing."""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import re
import urllib.parse
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import httpx
from pydantic import SecretStr
from quantdesk_core.config import SECRETS_DIR, FileSecrets

REGION, SERVICE = "auto", "s3"
EMPTY_SHA256: Final = hashlib.sha256(b"").hexdigest()
_ACCOUNT: Final = re.compile(r"[a-f0-9]{32}")
LIST_MAX_KEYS: Final = 1000  # objects in one listing page (the S3 most)
_LIST_NS: Final = "{http://s3.amazonaws.com/doc/2006-03-01/}"
KEEPALIVE: Final = 32  # connections kept alive (httpx keeps 20 by default): one for each of the archive's workers


class R2Secrets(FileSecrets):
    qd_r2_account_id: SecretStr
    qd_r2_key_id: SecretStr
    qd_r2_secret_key: SecretStr


@dataclass
class Response:
    status: int
    body: bytes
    etag: str | None
    size: int | None = None  # Content-Length, when it is plain digits (a HEAD's answer: the object's size)
    retry_after: float | None = None  # Retry-After in seconds, when it is plain digits (an HTTP date is ignored)


@dataclass(frozen=True)
class Listed:
    """One object of a listing page: its key, its size when plain digits, and its ETag (quotes kept, as HEAD gives)."""

    key: str
    size: int | None
    etag: str | None


@dataclass
class ListPage:
    """One page of ListObjectsV2. `next_token` is set when the listing goes on; `objects` is empty unless status 200.
    `readable` is False for a 200 whose body is not a listing this client can read (the caller proves nothing)."""

    status: int
    objects: list[Listed]
    next_token: str | None = None
    retry_after: float | None = None
    readable: bool = True


def canonical_query(params: dict[str, str]) -> str:
    """The SigV4 canonical query string: names sorted, each name and value URI-encoded (RFC 3986 unreserved kept)."""
    q = urllib.parse.quote
    return "&".join(f"{q(k, safe='-_.~')}={q(v, safe='-_.~')}" for k, v in sorted(params.items()))


def parse_list(body: bytes) -> tuple[list[Listed], str | None] | None:
    """The objects and the continuation token of a ListObjectsV2 body; None when it is not one (no
    `ListBucketResult`, a truncated listing without a token, or a key without text). A body with a document type
    is refused before parsing: without one no entity can be declared, so none can be expanded."""
    if b"<!DOCTYPE" in body.upper() or b"<!ENTITY" in body.upper():
        return None
    try:
        root = ET.fromstring(body)  # noqa: S314 — no DTD can reach here (refused above), so no entity expansion
    except ET.ParseError:
        return None
    if root.tag not in ("ListBucketResult", f"{_LIST_NS}ListBucketResult"):
        return None

    def text(el: ET.Element, name: str) -> str | None:
        found = el.find(f"{_LIST_NS}{name}")
        if found is None:
            found = el.find(name)
        return found.text if found is not None else None

    objects: list[Listed] = []
    for c in [*root.findall(f"{_LIST_NS}Contents"), *root.findall("Contents")]:
        key, size = text(c, "Key"), (text(c, "Size") or "").strip()
        if not key:
            return None
        objects.append(Listed(key, int(size) if size.isascii() and size.isdigit() else None, text(c, "ETag")))
    truncated = (text(root, "IsTruncated") or "").strip().lower() == "true"
    token = text(root, "NextContinuationToken") if truncated else None
    if truncated and not token:
        return None
    return objects, token


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def sign(
    method: str,
    host: str,
    path: str,
    headers: dict[str, str],
    payload_sha256: str,
    access_key: str,
    secret_key: str,
    now: dt.datetime,
    region: str = REGION,
    service: str = SERVICE,
    query: str = "",
) -> dict[str, str]:
    """Headers (including Authorization) for a SigV4-signed request. `path` must already be URI-encoded."""
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    day = now.strftime("%Y%m%d")
    h = {k.lower(): v.strip() for k, v in headers.items()}
    h.update({"host": host, "x-amz-date": amz_date, "x-amz-content-sha256": payload_sha256})
    names = sorted(h)
    canonical = "\n".join(
        [method, path, query, "".join(f"{k}:{h[k]}\n" for k in names), ";".join(names), payload_sha256]
    )
    scope = f"{day}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = _hmac(_hmac(_hmac(_hmac(f"AWS4{secret_key}".encode(), day), region), service), "aws4_request")
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    out = {k: v for k, v in h.items() if k != "host"}
    out["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={';'.join(names)}, Signature={signature}"
    )
    return out


def strong_etag(etag: str | None) -> str | None:
    """Cloudflare marks the ETag of a compressed response weak (W/"..."); R2 refuses a weak tag in If-Match."""
    return etag.removeprefix("W/") if etag else etag


class R2:
    def __init__(
        self, account_id: str, access_key: SecretStr, secret_key: SecretStr, *, client: httpx.Client | None = None
    ) -> None:
        if not _ACCOUNT.fullmatch(account_id):
            raise ValueError("an R2 account id is 32 hex characters")
        self.account = account_id
        self._access, self._secret = access_key, secret_key
        self._client = client or httpx.Client(
            timeout=120.0,
            follow_redirects=False,
            limits=httpx.Limits(max_connections=KEEPALIVE, max_keepalive_connections=KEEPALIVE),
        )

    @classmethod
    def from_secrets(cls, secrets_dir: Path = SECRETS_DIR) -> R2:
        s = R2Secrets.load(secrets_dir)
        return cls(s.qd_r2_account_id.get_secret_value(), s.qd_r2_key_id, s.qd_r2_secret_key)

    def _request(
        self,
        method: str,
        bucket: str,
        key: str | None,
        body: bytes = b"",
        headers: dict[str, str] | None = None,
        query: dict[str, str] | None = None,
    ) -> Response:
        """`key` None: the bucket itself (a listing)."""
        host = f"{self.account}.r2.cloudflarestorage.com"
        path = "/" + urllib.parse.quote(bucket if key is None else f"{bucket}/{key}", safe="/-_.~")
        qs = canonical_query(query or {})
        payload = hashlib.sha256(body).hexdigest() if body else EMPTY_SHA256
        signed = sign(
            method,
            host,
            path,
            headers or {},
            payload,
            self._access.get_secret_value(),
            self._secret.get_secret_value(),
            dt.datetime.now(dt.UTC),
            query=qs,
        )
        url = f"https://{host}{path}" + (f"?{qs}" if qs else "")
        r = self._client.request(method, url, content=body or None, headers=signed)
        length = r.headers.get("Content-Length", "")
        size = int(length) if length.isascii() and length.isdigit() else None
        after = r.headers.get("Retry-After", "").strip()
        retry_after = float(after) if after.isascii() and after.isdigit() and len(after) <= 6 else None
        return Response(r.status_code, r.content, strong_etag(r.headers.get("ETag")), size, retry_after)

    def get(self, bucket: str, key: str) -> Response:
        return self._request("GET", bucket, key)

    def head(self, bucket: str, key: str) -> Response:
        """The object's size and ETag, without its bytes."""
        return self._request("HEAD", bucket, key)

    def list_page(self, bucket: str, prefix: str, token: str | None = None) -> ListPage:
        """One page (up to `LIST_MAX_KEYS` objects) of the keys under `prefix`, in key order, after `token`."""
        query = {"list-type": "2", "prefix": prefix, "max-keys": str(LIST_MAX_KEYS)}
        if token is not None:
            query["continuation-token"] = token
        r = self._request("GET", bucket, None, query=query)
        if r.status != 200:
            return ListPage(r.status, [], retry_after=r.retry_after)
        parsed = parse_list(r.body)
        if parsed is None:
            return ListPage(r.status, [], readable=False)
        return ListPage(r.status, parsed[0], parsed[1])

    def put(
        self,
        bucket: str,
        key: str,
        body: bytes,
        if_match: str | None = None,
        if_none_match: str | None = None,
        content_type: str = "application/octet-stream",
    ) -> Response:
        headers = {"content-type": content_type}
        if if_match:
            headers["if-match"] = if_match
        if if_none_match:
            headers["if-none-match"] = if_none_match
        return self._request("PUT", bucket, key, body, headers)
