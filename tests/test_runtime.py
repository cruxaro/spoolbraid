import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest

from spoolbraid.connectors import retry_after
from spoolbraid.contracts import IntegrationError, Workflow, packed
from spoolbraid.demo import manifest
from spoolbraid.runtime import Runtime
from spoolbraid.web import app_for, signed

EVENT = {"sku": "BOLT", "count": 5, "department": "office"}
WEBHOOK = {"kind": "webhook", "credential": "TEST_SIGNING_TOKEN"}


@pytest.fixture
def box(tmp_path):
    root = tmp_path / "connectors"
    root.mkdir()
    (root / "archive").mkdir()
    app = Runtime(tmp_path / "work.sqlite", root)
    app.initialize()
    return app


def enable(box, source=None, sink=None):
    wf = manifest(source, sink)
    ref = box.register(wf)
    box.activate(ref)
    return ref


def feed(box, rows):
    with closing(sqlite3.connect(box.root / "source.sqlite")) as cx, cx:
        cx.execute("CREATE TABLE integration_feed(seq INTEGER PRIMARY KEY,id TEXT,payload TEXT)")
        cx.executemany(
            "INSERT INTO integration_feed VALUES (?,?,?)",
            [(seq, key, packed(row)) for seq, key, row in rows],
        )


def sqlite_output(box):
    with closing(sqlite3.connect(box.root / "destination.sqlite")) as cx:
        return [
            (key, json.loads(payload))
            for key, payload in cx.execute(
                "SELECT key,payload FROM integration_delivery ORDER BY key"
            )
        ]


def test_real_sqlite_to_file_and_db_and_input_quarantine(box):
    feed(
        box,
        [
            (1, "good", EVENT | {"department": "warehouse"}),
            (2, "bad", EVENT | {"count": "5"}),
            (3, "office", EVENT),
        ],
    )
    enable(box)
    assert box.poll("stock-feed", now=1)["checkpoint"] == 3
    assert box.poll("stock-feed", now=2)["received"] == 0
    states = [box.step(2)["status"] for _ in range(3)]
    assert states == ["DONE"] * 3
    assert len(sqlite_output(box)) == 2 and len(list((box.root / "archive").glob("*.json"))) == 1
    assert all(payload == {"part": "BOLT", "available": 5} for _, payload in sqlite_output(box))
    bad = next(row for row in box.overview()["jobs"] if row["upstream"] == "bad")
    assert bad["state"] == "DEAD" and bad["result"] == "input-schema-type"


def test_checkpoint_and_delivery_crash_recovery(box):
    feed(box, [(10, "stable-id", EVENT)])
    enable(box)
    inject = """
import os, sys
from pathlib import Path
from spoolbraid import runtime as r
from spoolbraid.connectors import open_connector
box = r.Runtime(Path(sys.argv[1]), Path(sys.argv[2]))
if sys.argv[3] == 'poll':
    original = r.enqueue
    def stop(*args):
        original(*args)
        os._exit(74)
    r.enqueue = stop
    box.poll('stock-feed', now=10)
else:
    claim = box.claim(11)
    route = next(x for x in claim['contract'].routes if x.name == 'inventory')
    open_connector(box.root, route.sink).deliver(claim['id'], {'part':'BOLT','available':5})
    os._exit(75)
"""

    def crash(stage):
        return subprocess.run(
            [sys.executable, "-c", inject, str(box.path), str(box.root), stage], check=False
        ).returncode

    assert crash("poll") == 74
    assert box.overview()["sources"][0]["checkpoint"] == 0
    assert box.overview()["jobs"] == []
    assert box.poll("stock-feed", now=10)["checkpoint"] == 10
    assert crash("job") == 75
    assert box.step(40) is None
    out = box.step(41)
    assert out["status"] == "DONE" and out["detail"] == "sqlite-already-present"
    assert sqlite_output(box) == [(out["id"], {"part": "BOLT", "available": 5})]
    assert {row["status"] for row in box.inspect(out["id"])["history"]} >= {"EXPIRED", "DONE"}


def test_webhook_auth_dedup_and_activation(box, monkeypatch):
    secret = os.urandom(32).hex()
    monkeypatch.setenv("TEST_SIGNING_TOKEN", secret)
    ref = enable(box, WEBHOOK)
    client = app_for(box, os.urandom(32).hex(), os.urandom(32)).test_client()
    stamp = str(int(time.time()))
    data = packed({"id": "hook-1", "payload": EVENT}).encode()

    def post(raw, proof, stamp=stamp):
        return client.post(
            "/hooks/stock-feed",
            base_url="http://127.0.0.1",
            data=raw,
            content_type="application/json",
            headers={"X-Event-Timestamp": stamp, "X-Event-Signature": proof},
        )

    assert post(data, "b" * 64).status_code == 401
    assert post(data, signed(secret, "1700000000", data), "1700000000").status_code == 401
    assert post(data, signed(secret, stamp, data)).json["status"] == "stored"
    assert post(data, signed(secret, stamp, data)).json["status"] == "duplicate"
    different = packed({"id": "hook-1", "payload": EVENT | {"count": 6}}).encode()
    assert post(different, signed(secret, stamp, different)).status_code == 409
    assert "TEST_SIGNING_TOKEN" not in packed(box.overview())
    with pytest.raises(IntegrationError, match="different-content"):
        box.register(Workflow.model_validate(manifest(WEBHOOK).model_dump() | {"max_attempts": 4}))
    assert box.active("stock-feed")[0] == ref


def test_native_http_poll_backoff_and_idempotent_delivery(box, tmp_path, monkeypatch):
    token = os.urandom(32).hex()
    monkeypatch.setenv("TEST_HTTP_TOKEN", token)
    received = []
    receipts = tmp_path / "remote.sqlite"
    with closing(sqlite3.connect(receipts)) as cx:
        cx.execute("CREATE TABLE receipt(id TEXT PRIMARY KEY,data TEXT)")

    class Counterpart(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def headers_for(self, status, retry=None):
            self.send_response(status)
            if retry is not None:
                self.send_header("Retry-After", str(retry))
            self.end_headers()

        def do_GET(self):
            assert self.headers["Authorization"] == "Bearer " + token
            received.append("poll")
            if received.count("poll") == 1:
                self.headers_for(429, retry=9)
                return
            args = parse_qs(urlsplit(self.path).query)
            assert args["limit"] == ["100"]
            self.headers_for(200)
            page = (
                []
                if int(args["after"][0]) >= 8
                else [{"seq": 8, "id": "remote-8", "payload": EVENT}]
            )
            self.wfile.write(packed(page).encode())

        def do_POST(self):
            assert self.headers["Authorization"] == "Bearer " + token
            key = self.headers["Idempotency-Key"]
            body = self.rfile.read(int(self.headers["Content-Length"])).decode()
            with closing(sqlite3.connect(receipts)) as cx, cx:
                cx.execute("INSERT OR IGNORE INTO receipt VALUES (?,?)", (key, body))
            received.append(key)
            # The counterpart has committed the effect, yet its first response is transient.
            self.headers_for(
                503 if received.count(key) == 1 else 200,
                retry=5 if received.count(key) == 1 else None,
            )

    with HTTPServer(("127.0.0.1", 0), Counterpart) as server:
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.03}, daemon=True
        )
        thread.start()
        try:
            common = {"kind": "http", "port": server.server_port, "credential": "TEST_HTTP_TOKEN"}
            enable(box, common | {"path": "/feed"}, common | {"path": "/sink", "idempotent": True})
            with pytest.raises(IntegrationError, match="http-429"):
                box.poll("stock-feed", now=100)
            assert box.poll("stock-feed", now=108)["state"] == "backoff"
            assert box.poll("stock-feed", now=109)["checkpoint"] == 8
            first = box.step(110)
            assert (
                first["status"] == "RETRY" and first["available"] == 115 and box.step(114) is None
            )
            assert box.step(115)["status"] == "DONE"
            assert received[-2:] == [first["id"], first["id"]]
            with closing(sqlite3.connect(receipts)) as cx:
                assert cx.execute("SELECT count(*) FROM receipt").fetchone()[0] == 1
            assert token not in packed(box.inspect(first["id"]))
        finally:
            server.shutdown()
            thread.join(timeout=2)


def test_file_source_partial_write_and_manual_replay(box):
    source_file = box.root / "source.jsonl"
    with source_file.open("w") as file:
        file.write(packed({"id": "arrival", "payload": EVENT}) + "\n")
        file.write(packed({"id": "incomplete", "payload": EVENT}))
    enable(box, {"kind": "file", "file": "source.jsonl"}, {"kind": "file", "file": "missing"})
    first = box.poll("stock-feed", now=1)
    assert first["received"] == 1
    assert box.poll("stock-feed", now=2)["checkpoint"] == first["checkpoint"]
    for when in (2, 3, 5):
        last = box.step(when)
    assert last["status"] == "DEAD"
    (box.root / "missing").mkdir()
    box.replay(last["id"], 6)
    assert box.step(7)["status"] == "DONE"
    assert len(list((box.root / "missing").glob("*.json"))) == 1
    assert box.inspect(last["id"])["total"] == 4
    with source_file.open("a") as file:
        file.write("\n")
    assert box.poll("stock-feed", now=8)["received"] == 1


def test_activation_preserves_checkpoint_and_revision_binding(box):
    feed(box, [(10, "original", EVENT)])
    old = enable(box)
    box.poll("stock-feed", 1)
    revision = manifest().model_dump()
    revision["version"] = "v2"
    revision["routes"][0]["mapping"] = {"part": "sku", "available": "sku"}
    new = box.register(Workflow.model_validate(revision))
    box.activate(new)
    assert box.poll("stock-feed", 2)["checkpoint"] == 10
    assert box.step(3)["status"] == "DONE"
    assert box.inspect(box.overview()["jobs"][0]["id"])["workflow"] == old


def test_retry_header_calendar_and_source_schema():
    assert retry_after("000005", 0) == 5
    assert retry_after("Thu, 01 Jan 1970 00:00:14 GMT", 10) == 4
    from pydantic import ValidationError

    with pytest.raises(ValidationError, match="schema references"):
        Workflow.model_validate(
            manifest().model_dump() | {"input_schema": {"$ref": "https://example.invalid/"}}
        )


def test_failed_initialization_leaves_the_path_available_for_retry(tmp_path, monkeypatch):
    from spoolbraid import runtime as runtime_module

    connector = tmp_path / "connectors"
    connector.mkdir()
    database = tmp_path / "fresh.sqlite"
    runtime = Runtime(database, connector)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(runtime_module, "DDL", "invalid SQL")
        with pytest.raises(sqlite3.OperationalError):
            runtime.initialize()
    assert not database.exists()
    assert {entry.name for entry in tmp_path.iterdir()} == {"connectors"}
    runtime.initialize()
    assert runtime.overview()["counts"] == {}
