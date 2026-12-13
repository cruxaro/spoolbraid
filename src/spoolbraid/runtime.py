import json
import os
import secrets
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from .connectors import CONNECTORS, open_connector
from .contracts import (
    IntegrationError,
    Workflow,
    event,
    fingerprint,
    lookup,
    mapped,
    packed,
    verify,
)

DDL = """
CREATE TABLE workflow (
 ref TEXT PRIMARY KEY, name TEXT NOT NULL, version TEXT NOT NULL, document TEXT NOT NULL,
 UNIQUE(name,version)
) STRICT;
CREATE TABLE active (
 name TEXT PRIMARY KEY, ref TEXT NOT NULL REFERENCES workflow(ref)
) STRICT;
CREATE TABLE cursor (
 ref TEXT PRIMARY KEY REFERENCES workflow(ref), checkpoint INTEGER NOT NULL DEFAULT 0,
 available REAL NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0,
 health TEXT NOT NULL DEFAULT 'new'
) STRICT;
CREATE TABLE input (
 id TEXT PRIMARY KEY, upstream TEXT NOT NULL, workflow TEXT NOT NULL REFERENCES workflow(ref),
 received REAL NOT NULL, payload TEXT NOT NULL, route_status TEXT NOT NULL
) STRICT;
CREATE TABLE job (
 id TEXT PRIMARY KEY, input TEXT NOT NULL REFERENCES input(id), route TEXT NOT NULL,
 state TEXT NOT NULL, available REAL NOT NULL, total INTEGER NOT NULL DEFAULT 0,
 attempt INTEGER NOT NULL DEFAULT 0, claim TEXT, result TEXT, updated REAL NOT NULL
) STRICT;
CREATE INDEX job_due ON job(state,available,updated);
CREATE TABLE history (
 seq INTEGER PRIMARY KEY, job TEXT NOT NULL REFERENCES job(id), at REAL NOT NULL,
 attempt INTEGER NOT NULL, status TEXT NOT NULL, detail TEXT NOT NULL
) STRICT;
CREATE INDEX history_job ON history(job,seq);
PRAGMA user_version=1;
"""
LEASE = 30
MAX_ACTIVE = 10000


def delay(attempt, retry_after=None):
    if retry_after is not None and retry_after > 86400:
        raise IntegrationError("retry-after-exceeds-operator-window")
    return max(min(300, 2 ** max(0, attempt - 1)), retry_after or 0)


class Runtime:
    def __init__(self, path, root):
        self.path = path.resolve()
        self.root = root.resolve()

    def initialize(self):
        if not self.root.is_dir():
            raise IntegrationError("connector-root-must-be-a-directory")
        with TemporaryDirectory(prefix=".spoolbraid-", dir=self.path.parent) as directory:
            staged = Path(directory) / "runtime.sqlite"
            descriptor = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(descriptor)
            with closing(sqlite3.connect(staged)) as cx:
                cx.execute("PRAGMA journal_mode=WAL")
                cx.executescript(DDL)
            # The last connection closes and checkpoints the WAL before publication.
            os.link(staged, self.path)

    @contextmanager
    def open(self, write=False):
        if not self.path.is_file() or self.path.stat().st_mode & 0o077:
            raise IntegrationError("initialize-private-runtime")
        with (
            closing(sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True, timeout=3)) as cx,
            cx,
        ):
            cx.row_factory = sqlite3.Row
            cx.execute("PRAGMA foreign_keys=ON")
            cx.execute("PRAGMA synchronous=FULL")
            if cx.execute("PRAGMA user_version").fetchone()[0] != 1:
                raise IntegrationError("unknown-runtime-version")
            cx.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield cx

    def register(self, contract: Workflow):
        if contract.source.kind != "webhook" and contract.source.kind not in CONNECTORS:
            raise IntegrationError("unsupported-source-kind")
        if any(route.sink.kind not in CONNECTORS for route in contract.routes):
            raise IntegrationError("unsupported-destination-kind")
        body = contract.model_dump(mode="json")
        ref = fingerprint(body)
        with self.open(write=True) as cx:
            row = cx.execute(
                "SELECT ref FROM workflow WHERE name=? AND version=?",
                (contract.name, contract.version),
            ).fetchone()
            if row and row["ref"] != ref:
                raise IntegrationError("revision-already-registered-with-different-content")
            if not row:
                cx.execute(
                    "INSERT INTO workflow VALUES (?,?,?,?)",
                    (ref, contract.name, contract.version, packed(body)),
                )
                cx.execute("INSERT INTO cursor(ref) VALUES (?)", (ref,))
        return ref

    def activate(self, ref):
        with self.open(write=True) as cx:
            doc = get_workflow(cx, ref)
            current = cx.execute("SELECT ref FROM active WHERE name=?", (doc.name,)).fetchone()
            if current and current["ref"] != ref:
                other = get_workflow(cx, current["ref"])
                if doc.source == other.source:
                    old = cx.execute(
                        "SELECT checkpoint FROM cursor WHERE ref=?", (current["ref"],)
                    ).fetchone()["checkpoint"]
                    cx.execute(
                        "UPDATE cursor SET checkpoint=max(checkpoint,?) WHERE ref=?", (old, ref)
                    )
            cx.execute(
                "INSERT INTO active VALUES (?,?) ON CONFLICT(name) DO UPDATE SET ref=excluded.ref",
                (doc.name, ref),
            )

    def active(self, name):
        with self.open() as cx:
            row = cx.execute("SELECT ref FROM active WHERE name=?", (name,)).fetchone()
            if not row:
                raise IntegrationError("integration-not-active")
            return row["ref"], get_workflow(cx, row["ref"])

    def webhook(self, name, ref, data, now=None):
        now = time.time() if now is None else now
        checked = event(data)
        with self.open(write=True) as cx:
            row = cx.execute("SELECT ref FROM active WHERE name=?", (name,)).fetchone()
            if not row or row["ref"] != ref:
                raise IntegrationError("integration-activation-changed", transient=True)
            workflow = get_workflow(cx, ref)
            if workflow.source.kind != "webhook":
                raise IntegrationError("integration-does-not-accept-webhooks")
            return enqueue(cx, ref, workflow, checked["id"], checked["payload"], now)

    def poll(self, name, now=None):
        now = time.time() if now is None else now
        ref, workflow = self.active(name)
        if workflow.source.kind == "webhook":
            raise IntegrationError("webhook-sources-are-not-polled")
        with self.open() as cx:
            row = cx.execute("SELECT * FROM cursor WHERE ref=?", (ref,)).fetchone()
            if row["available"] > now:
                return {"state": "backoff", "checkpoint": row["checkpoint"], "received": 0}
            before, failures = row["checkpoint"], row["failures"]
        try:
            page = open_connector(self.root, workflow.source).poll(before, 100)
            positions = [row.checkpoint for row in page]
            if (
                len(page) > 100
                or (positions and positions[0] <= before)
                or any(a >= b for a, b in zip(positions, positions[1:], strict=False))
            ):
                raise IntegrationError("source-checkpoints-must-strictly-increase")
        except IntegrationError as exc:
            stop = now + 300
            if exc.transient:
                try:
                    stop = now + delay(failures + 1, exc.after)
                except IntegrationError:
                    stop = now + float(exc.after)
            with self.open(write=True) as cx:
                cx.execute(
                    "UPDATE cursor SET health=?,available=?,failures=failures+1 "
                    "WHERE ref=? AND checkpoint=? AND failures=?",
                    (exc.code, stop, ref, before, failures),
                )
            raise
        with self.open(write=True) as cx:
            current = cx.execute("SELECT checkpoint FROM cursor WHERE ref=?", (ref,)).fetchone()[
                "checkpoint"
            ]
            active = cx.execute("SELECT ref FROM active WHERE name=?", (name,)).fetchone()["ref"]
            if current != before or active != ref:
                return {"state": "already-advanced", "checkpoint": current, "received": 0}
            for value in page:
                enqueue(cx, ref, workflow, value.id, value.payload, now)
            after = positions[-1] if positions else before
            cx.execute(
                "UPDATE cursor SET checkpoint=?,available=0,failures=0,health='ok' WHERE ref=?",
                (after, ref),
            )
        return {"state": "ok", "checkpoint": after, "received": len(page)}

    def claim(self, now):
        with self.open(write=True) as cx:
            row = cx.execute(
                "SELECT j.*,i.workflow,i.payload FROM job j JOIN input i ON j.input=i.id "
                "WHERE state IN ('READY','RETRY','RUNNING') AND available<=? "
                "ORDER BY available,id LIMIT 1",
                (now,),
            ).fetchone()
            if not row:
                return None
            workflow = get_workflow(cx, row["workflow"])
            if row["attempt"] >= workflow.max_attempts:
                cx.execute(
                    "UPDATE job SET state='DEAD',result='claim-budget-exhausted',claim=NULL,"
                    "updated=? WHERE id=?",
                    (now, row["id"]),
                )
                history(cx, row["id"], now, row["total"], "DEAD", "claim-budget-exhausted")
                return {"status": "DEAD", "id": row["id"]}
            ticket = secrets.token_hex(16)
            if row["state"] == "RUNNING":
                history(cx, row["id"], now, row["total"], "EXPIRED", "previous-lease-expired")
            cx.execute(
                "UPDATE job SET state='RUNNING',claim=?,available=?,attempt=attempt+1,total=total+1,"
                "updated=? WHERE id=?",
                (ticket, now + LEASE, now, row["id"]),
            )
            history(cx, row["id"], now, row["total"] + 1, "RUNNING", "delivery-claimed")
            return dict(row) | {
                "claim": ticket,
                "attempt": row["attempt"] + 1,
                "total": row["total"] + 1,
                "contract": workflow,
            }

    def step(self, now=None):
        clock = time.time() if now is None else now
        job = self.claim(clock)
        if not job or job.get("status") == "DEAD":
            return job
        contract = job["contract"]
        try:
            route = next((route for route in contract.routes if route.name == job["route"]), None)
            payload = json.loads(job["payload"])
            verify(contract.input_schema, payload, "input")
            if not route:
                raise IntegrationError("no-compatible-route-for-input")
            data = mapped(route, payload)
            detail = open_connector(self.root, route.sink).deliver(job["id"], data)
            status, wait = "DONE", 0
        except IntegrationError as exc:
            detail = exc.code
            status, wait = "DEAD", 0
            if exc.transient and job["attempt"] < contract.max_attempts:
                try:
                    wait = delay(job["attempt"], exc.after)
                    status = "RETRY"
                except IntegrationError as halted:
                    detail = halted.code
        clock = time.time() if now is None else now
        with self.open(write=True) as cx:
            update = cx.execute(
                "UPDATE job SET state=?,available=?,updated=?,result=?,claim=NULL "
                "WHERE id=? AND claim=? AND state='RUNNING'",
                (status, clock + wait, clock, detail, job["id"], job["claim"]),
            )
            if update.rowcount:
                history(cx, job["id"], clock, job["total"], status, detail)
                return {
                    "id": job["id"],
                    "status": status,
                    "detail": detail,
                    "available": clock + wait,
                }
        return {"id": job["id"], "status": "LEASE_LOST"}

    def replay(self, ref, now=None):
        clock = time.time() if now is None else now
        with self.open(write=True) as cx:
            row = cx.execute("SELECT total FROM job WHERE id=? AND state='DEAD'", (ref,)).fetchone()
            if not row:
                raise IntegrationError("only-dead-letters-can-be-replayed")
            active_count = cx.execute(
                "SELECT count(*) FROM job WHERE state IN ('READY','RETRY','RUNNING')"
            ).fetchone()[0]
            if active_count >= MAX_ACTIVE:
                raise IntegrationError("execution-queue-full", transient=True)
            cx.execute(
                "UPDATE job SET state='READY',attempt=0,updated=?,available=?,result=NULL "
                "WHERE id=?",
                (clock, clock, ref),
            )
            history(cx, ref, clock, row["total"], "READY", "operator-replay")

    def inspect(self, ref):
        with self.open() as cx:
            row = cx.execute(
                "SELECT j.*,i.upstream,i.payload,i.workflow FROM job j JOIN input i ON j.input=i.id "
                "WHERE j.id=?",
                (ref,),
            ).fetchone()
            if not row:
                raise IntegrationError("job-does-not-exist")
            trail = [
                dict(item)
                for item in cx.execute(
                    "SELECT * FROM history WHERE job=? ORDER BY seq DESC LIMIT 150", (ref,)
                )
            ]
        return dict(row) | {"payload": json.loads(row["payload"]), "history": trail}

    def overview(self, status=None):
        with self.open() as cx:
            states = {
                r["state"]: r["total"]
                for r in cx.execute("SELECT state,count(*) AS total FROM job GROUP BY state")
            }
            sources = [
                dict(row)
                for row in cx.execute(
                    "SELECT w.name,w.version,w.ref,c.checkpoint,c.available,c.health,c.failures "
                    "FROM active a JOIN workflow w ON a.ref=w.ref JOIN cursor c ON c.ref=w.ref ORDER BY w.name"
                )
            ]
            deliveries = [
                dict(row)
                for row in cx.execute(
                    "SELECT j.id,j.state,j.route,j.total,j.result,j.updated,i.upstream,w.name "
                    "FROM job j JOIN input i ON j.input=i.id JOIN workflow w ON i.workflow=w.ref "
                    "WHERE (? IS NULL OR j.state=?) ORDER BY j.updated DESC LIMIT 150",
                    (status, status),
                )
            ]
            sent = cx.execute(
                "SELECT count(*) FROM input WHERE route_status='UNROUTED'"
            ).fetchone()[0]
            revisions = [
                dict(row)
                for row in cx.execute(
                    "SELECT w.ref,w.name,w.version, a.ref IS NOT NULL AS is_active "
                    "FROM workflow w LEFT JOIN active a ON a.ref=w.ref ORDER BY w.name,w.rowid DESC LIMIT 150"
                )
            ]
            sink_health = [
                dict(row)
                for row in cx.execute(
                    "SELECT name,route,state,result,updated FROM "
                    "(SELECT w.name,j.route,j.state,j.result,j.updated,"
                    "row_number() OVER(PARTITION BY w.name,j.route ORDER BY j.updated DESC,j.id) AS rank "
                    "FROM job j JOIN input i ON j.input=i.id JOIN workflow w ON i.workflow=w.ref "
                    "WHERE j.result IS NOT NULL) WHERE rank=1 ORDER BY name,route LIMIT 100"
                )
            ]
        return {
            "counts": states,
            "sources": sources,
            "sink_health": sink_health,
            "revisions": revisions,
            "jobs": deliveries,
            "unrouted": sent,
        }


def get_workflow(cx, ref):
    row = cx.execute("SELECT document FROM workflow WHERE ref=?", (ref,)).fetchone()
    if not row:
        raise IntegrationError("unknown-integration-revision")
    return Workflow.model_validate_json(row["document"])


def history(cx, job, now, attempt, status, detail):
    cx.execute(
        "INSERT INTO history(job,at,attempt,status,detail) VALUES (?,?,?,?,?)",
        (job, now, attempt, status, detail),
    )


def enqueue(cx, ref, workflow, upstream, payload, now):
    event_key = fingerprint([workflow.name, workflow.source.model_dump(mode="json"), upstream])
    stored = cx.execute("SELECT payload FROM input WHERE id=?", (event_key,)).fetchone()
    body = packed(payload)
    if stored:
        if body != stored["payload"]:
            raise IntegrationError("duplicate-event-id-with-different-payload")
        return {"input": event_key, "status": "duplicate"}
    routes, invalid = [], None
    try:
        verify(workflow.input_schema, payload, "input")
        for route in workflow.routes:
            if route.when:
                try:
                    value = lookup(payload, route.when.field)
                except IntegrationError:
                    continue
                if type(value) is not type(route.when.equals) or value != route.when.equals:
                    continue
            routes.append((route.name, "READY"))
    except IntegrationError as exc:
        invalid = exc.code
        routes = [("intake-validation", "DEAD")]
    if routes and any(status == "READY" for _, status in routes):
        active_count = cx.execute(
            "SELECT count(*) FROM job WHERE state IN ('READY','RETRY','RUNNING')"
        ).fetchone()[0]
        if active_count + len(routes) > MAX_ACTIVE:
            raise IntegrationError("execution-queue-full", transient=True)
    cx.execute(
        "INSERT INTO input VALUES (?,?,?,?,?,?)",
        (event_key, upstream, ref, now, body, "ROUTED" if routes else "UNROUTED"),
    )
    for route, status in routes:
        job = fingerprint([event_key, route])
        cx.execute(
            "INSERT INTO job(id,input,route,state,available,result,updated) VALUES (?,?,?,?,?,?,?)",
            (job, event_key, route, status, now, invalid, now),
        )
        history(cx, job, now, 0, status, invalid or "accepted")
    return {"input": event_key, "status": "stored", "routes": len(routes)}
