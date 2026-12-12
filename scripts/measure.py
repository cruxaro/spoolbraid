"""Measure polling and durable delivery on a bounded synthetic batch."""

import json
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path

from spoolbraid.contracts import packed
from spoolbraid.demo import manifest
from spoolbraid.runtime import Runtime


def main():
    with tempfile.TemporaryDirectory(prefix="spoolbraid-measure-") as work:
        root = Path(work) / "connectors"
        root.mkdir()
        (root / "archive").mkdir()
        runtime = Runtime(Path(work) / "runtime.sqlite", root)
        runtime.initialize()
        total = 600
        with closing(sqlite3.connect(root / "source.sqlite")) as cx, cx:
            cx.execute(
                "CREATE TABLE integration_feed(seq INTEGER PRIMARY KEY, id TEXT, payload TEXT)"
            )
            cx.executemany(
                "INSERT INTO integration_feed VALUES (?,?,?)",
                (
                    (
                        n,
                        f"shipment-{n}",
                        packed(
                            {
                                "sku": f"part-{n}",
                                "count": n,
                                "department": "warehouse" if n % 10 == 0 else "office",
                            }
                        ),
                    )
                    for n in range(1, total + 1)
                ),
            )
        runtime.activate(runtime.register(manifest()))
        before = time.perf_counter()
        while runtime.poll("stock-feed")["received"]:
            pass
        polling = time.perf_counter() - before
        start = time.perf_counter()
        sent = 0
        while result := runtime.step():
            assert result["status"] == "DONE", result["detail"]
            sent += 1
        delivery = time.perf_counter() - start
        assert runtime.overview()["sources"][0]["checkpoint"] == total
        assert len(list((root / "archive").glob("*.json"))) == 60
        assert sent == 660
        print(
            json.dumps(
                {
                    "source_records": total,
                    "deliveries": sent,
                    "poll_seconds": polling,
                    "delivery_seconds": delivery,
                    "deliveries_per_second": sent / delivery,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
