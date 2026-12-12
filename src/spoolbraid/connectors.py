import http.client
import os
import sqlite3
import tempfile
import time
from contextlib import closing
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Protocol
from urllib.parse import urlencode

from .contracts import LIMIT, ConnectorSpec, IntegrationError, decode, event, packed


@dataclass(frozen=True)
class Record:
    checkpoint: int
    id: str
    payload: dict


class Connector(Protocol):
    def poll(self, checkpoint: int, count: int) -> list[Record]: ...
    def deliver(self, key: str, body: dict) -> str: ...


def local_path(root, name):
    resolved = (root / name).resolve()
    if not resolved.is_relative_to(root) or resolved == root:
        raise IntegrationError("connector-path-outside-workspace")
    return resolved


def secret(name):
    value = os.environ.get(name, "") if name else ""
    if (
        not value
        or len(value) > 1024
        or not value.isascii()
        or any(ord(ch) <= 32 or ord(ch) > 126 for ch in value)
    ):
        raise IntegrationError("connector-credential-missing-or-invalid")
    return value


class LocalSQLite:
    def __init__(self, root, spec):
        self.path = local_path(root, spec.file)

    def poll(self, checkpoint, count):
        try:
            with closing(
                sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=2)
            ) as conn:
                rows = conn.execute(
                    "SELECT seq, id, payload FROM integration_feed WHERE seq>? ORDER BY seq LIMIT ?",
                    (checkpoint, count),
                )
                return [
                    record(seq, {"id": key, "payload": decode(payload)})
                    for seq, key, payload in rows
                ]
        except sqlite3.OperationalError as exc:
            raise IntegrationError("sqlite-source-unavailable", transient=True) from exc

    def deliver(self, key, body):
        try:
            with closing(sqlite3.connect(self.path, timeout=2)) as conn, conn:
                conn.execute("PRAGMA synchronous=FULL")
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS integration_delivery"
                    "(key TEXT PRIMARY KEY, payload TEXT NOT NULL) STRICT"
                )
                inserted = conn.execute(
                    "INSERT OR IGNORE INTO integration_delivery VALUES (?,?)", (key, packed(body))
                )
                if inserted.rowcount:
                    return "sqlite-inserted"
                saved = conn.execute(
                    "SELECT payload FROM integration_delivery WHERE key=?", (key,)
                ).fetchone()[0]
                if saved != packed(body):
                    raise IntegrationError("sink-idempotency-conflict")
                return "sqlite-already-present"
        except sqlite3.OperationalError as exc:
            raise IntegrationError("sqlite-sink-unavailable", transient=True) from exc


class LocalFile:
    def __init__(self, root, spec):
        self.path = local_path(root, spec.file)

    def poll(self, checkpoint, count):
        out = []
        try:
            with self.path.open("rb") as stream:
                if stream.seek(0, os.SEEK_END) < checkpoint:
                    raise IntegrationError("file-source-truncated")
                stream.seek(checkpoint)
                for _ in range(count):
                    raw = stream.readline(LIMIT + 1)
                    if len(raw) > LIMIT:
                        raise IntegrationError("file-record-too-large")
                    if not raw.endswith(b"\n"):
                        break
                    out.append(record(stream.tell(), decode(raw)))
        except OSError as exc:
            raise IntegrationError("file-source-unavailable", transient=True) from exc
        return out

    def deliver(self, key, body):
        leaf = self.path / (key + ".json")
        encoded = (packed(body) + "\n").encode()
        temp = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=self.path, prefix=".delivery-", delete=False
            ) as stream:
                temp = Path(stream.name)
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temp, leaf, follow_symlinks=False)
                proof = "file-published"
            except FileExistsError:
                fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW)
                with os.fdopen(fd, "rb") as stream:
                    if stream.read(LIMIT + 2) != encoded:
                        raise IntegrationError("sink-idempotency-conflict") from None
                proof = "file-already-present"
            descriptor = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            return proof
        except OSError as exc:
            raise IntegrationError("file-sink-unavailable", transient=True) from exc
        finally:
            if temp:
                temp.unlink(missing_ok=True)


def retry_after(value, now=None):
    if not value:
        return None
    if value.isascii() and value.isdigit():
        digits = value.lstrip("0")
        return 10_000_000_000 if len(digits) > 10 else int(digits or "0")
    try:
        seconds = parsedate_to_datetime(value).timestamp() - (time.time() if now is None else now)
        return max(0, seconds)
    except (ValueError, OverflowError, TypeError, OSError):
        return None


class LocalHTTP:
    def __init__(self, _root, spec):
        self.spec = spec

    def request(self, method, path, data=None, key=None):
        headers = {"Accept": "application/json"}
        if self.spec.credential:
            headers["Authorization"] = "Bearer " + secret(self.spec.credential)
        if key:
            headers |= {"Idempotency-Key": key, "Content-Type": "application/json"}
        conn = http.client.HTTPConnection("127.0.0.1", self.spec.port, timeout=4)
        try:
            conn.request(method, path, data, headers)
            result = conn.getresponse()
            status = result.status
            if status in (408, 425, 429) or 500 <= status <= 599:
                raise IntegrationError(
                    f"http-{status}",
                    transient=True,
                    after=retry_after(result.getheader("Retry-After")),
                )
            if not 200 <= status < 300:
                raise IntegrationError(f"http-{status}")
            content = result.read(LIMIT + 1)
            if len(content) > LIMIT:
                raise IntegrationError("http-response-too-large")
            return status, content
        except (OSError, http.client.HTTPException) as exc:
            raise IntegrationError("http-transport-error", transient=True) from exc
        finally:
            conn.close()

    def poll(self, checkpoint, count):
        _, content = self.request(
            "GET", self.spec.path + "?" + urlencode({"after": checkpoint, "limit": count})
        )
        values = decode(content)
        if not isinstance(values, list) or len(values) > count:
            raise IntegrationError("invalid-http-source-page")
        rows = []
        for item in values:
            if not isinstance(item, dict) or set(item) != {"seq", "id", "payload"}:
                raise IntegrationError("invalid-http-source-envelope")
            rows.append(record(item["seq"], {"id": item["id"], "payload": item["payload"]}))
        return rows

    def deliver(self, key, body):
        if not self.spec.idempotent:
            raise IntegrationError("http-sink-idempotency-is-required")
        status, _ = self.request("POST", self.spec.path, packed(body), key)
        return f"http-{status}"


CONNECTORS = {"sqlite": LocalSQLite, "file": LocalFile, "http": LocalHTTP}


def open_connector(root: Path, spec: ConnectorSpec) -> Connector:
    connector = CONNECTORS.get(spec.kind)
    if not connector:
        raise IntegrationError("unsupported-connector-kind")
    return connector(root, spec)


def record(seq, obj):
    if type(seq) is not int or not 1 <= seq < 2**63:
        raise IntegrationError("invalid-source-checkpoint")
    checked = event(obj)
    return Record(seq, checked["id"], checked["payload"])
