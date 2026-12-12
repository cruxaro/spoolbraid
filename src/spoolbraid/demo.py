"""Create a small synthetic routing workspace without external services."""

import sqlite3
from contextlib import closing

from .contracts import Workflow, packed

INBOUND = {
    "type": "object",
    "properties": {
        "sku": {"type": "string"},
        "count": {"type": "integer", "minimum": 0},
        "department": {"enum": ["warehouse", "office"]},
    },
    "required": ["sku", "count", "department"],
    "additionalProperties": False,
}
OUTBOUND = {
    "type": "object",
    "properties": {"part": {"type": "string"}, "available": {"type": "integer", "minimum": 0}},
    "required": ["part", "available"],
    "additionalProperties": False,
}


def manifest(source=None, sink=None, name="stock-feed"):
    return Workflow.model_validate(
        {
            "name": name,
            "version": "v1",
            "max_attempts": 3,
            "source": source or {"kind": "sqlite", "file": "source.sqlite"},
            "input_schema": INBOUND,
            "routes": [
                {
                    "name": "inventory",
                    "sink": sink or {"kind": "sqlite", "file": "destination.sqlite"},
                    "mapping": {"part": "sku", "available": "count"},
                    "output_schema": OUTBOUND,
                },
                {
                    "name": "archive",
                    "sink": {"kind": "file", "file": "archive"},
                    "mapping": {"part": "sku", "available": "count"},
                    "output_schema": OUTBOUND,
                    "when": {"field": "department", "equals": "warehouse"},
                },
            ],
        }
    )


def create(runtime):
    runtime.root.mkdir(mode=0o700)
    (runtime.root / "archive").mkdir(mode=0o700)
    rows = [
        (1, "warehouse-032", {"sku": "GEAR-032", "count": 19, "department": "warehouse"}),
        (2, "office-075", {"sku": "PAPER-075", "count": 2, "department": "office"}),
        (
            3,
            "warehouse-unknown",
            {"sku": "BELT-040", "count": "unknown", "department": "warehouse"},
        ),
    ]
    with closing(sqlite3.connect(runtime.root / "source.sqlite")) as cx, cx:
        cx.execute("CREATE TABLE integration_feed(seq INTEGER PRIMARY KEY,id TEXT,payload TEXT)")
        cx.executemany(
            "INSERT INTO integration_feed VALUES(?,?,?)",
            [(seq, key, packed(data)) for seq, key, data in rows],
        )
    runtime.initialize()
    ref = runtime.register(manifest())
    runtime.activate(ref)
    cursor = runtime.poll("stock-feed")
    while runtime.step():
        pass
    return {
        "revision": ref,
        "checkpoint": cursor["checkpoint"],
        "counts": runtime.overview()["counts"],
    }
