import argparse
import os
import sqlite3
import sys
import time
from pathlib import Path

from pydantic import ValidationError
from waitress import serve

from .contracts import LIMIT, IntegrationError, Workflow, decode, packed
from .demo import create
from .runtime import Runtime
from .web import app_for


def main():
    parser = argparse.ArgumentParser(prog="spoolbraid")
    parser.add_argument("--db", type=Path, default=Path("spoolbraid.sqlite"))
    parser.add_argument("--root", type=Path, default=Path("connectors"))
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init")
    sub.add_parser("demo")
    sub.add_parser("register").add_argument("manifest", type=Path)
    sub.add_parser("activate").add_argument("revision")
    sub.add_parser("poll").add_argument("integration")
    sub.add_parser("resolve").add_argument("job")
    sub.add_parser("replay").add_argument("job")
    sub.add_parser("status")
    worker = sub.add_parser("worker")
    worker.add_argument("--limit", type=int, default=30)
    worker.add_argument("--watch", action="store_true")
    worker.add_argument("--interval", type=float, default=2)
    web = sub.add_parser("serve")
    web.add_argument("--port", type=int, default=8055)
    args = parser.parse_args()
    runtime = Runtime(args.db, args.root)
    try:
        match args.cmd:
            case "init":
                runtime.initialize()
            case "demo":
                print(packed(create(runtime)))
            case "register":
                with args.manifest.open("rb") as stream:
                    data = Workflow.model_validate(decode(stream.read(LIMIT + 1)))
                print(packed({"revision": runtime.register(data)}))
            case "activate":
                runtime.activate(args.revision)
            case "poll":
                print(packed(runtime.poll(args.integration)))
            case "resolve":
                report = runtime.inspect(args.job)
                report.pop("claim", None)
                print(packed(report))
            case "replay":
                runtime.replay(args.job)
            case "status":
                print(packed(runtime.overview()))
            case "worker":
                if not 1 <= args.limit <= 100 or not 0.2 <= args.interval <= 300:
                    raise IntegrationError("invalid-worker-limits")
                while True:
                    for row in runtime.overview()["sources"]:
                        if runtime.active(row["name"])[1].source.kind == "webhook":
                            continue
                        try:
                            result = runtime.poll(row["name"])
                            if result["received"]:
                                print(packed({"source": row["name"], **result}), flush=True)
                        except IntegrationError as exc:
                            print(packed({"source": row["name"], "status": exc.code}), flush=True)
                    for _ in range(args.limit):
                        result = runtime.step()
                        if not result:
                            break
                        print(packed(result), flush=True)
                    if not args.watch:
                        break
                    time.sleep(args.interval)
            case "serve":
                token = os.environ.get("SPOOLBRAID_OPERATOR_TOKEN", "")
                key = os.environ.get("SPOOLBRAID_SESSION_KEY", "")
                if not 1024 <= args.port <= 65535 or min(len(token), len(key)) < 32 or token == key:
                    raise IntegrationError("configure-distinct-operator-token-and-session-key")
                serve(
                    app_for(runtime, token, key),
                    host="127.0.0.1",
                    port=args.port,
                    threads=2,
                    connection_limit=20,
                    max_request_body_size=LIMIT,
                    channel_timeout=15,
                )
        return 0
    except (IntegrationError, OSError, sqlite3.Error, ValidationError) as exc:
        print(f"spoolbraid: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
