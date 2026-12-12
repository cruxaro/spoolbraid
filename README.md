# SpoolBraid

Synchronize local records through versioned integration contracts. SpoolBraid reads SQLite, newline-delimited JSON, and HTTP feeds. It receives signed webhooks, validates source records, routes and maps them, and delivers through local SQLite, file and HTTP destinations. A durable queue makes retries, checkpoints and dead letters inspectable.

## Try the installed workflow

Use Python 3.12 and uv. From source, run `uv sync --locked --no-dev --python 3.12` and prefix the following with `uv run --locked`. See the [operator guide](docs/operator.md) for wheel installation.

In a new private directory, run:

```sh
spoolbraid demo
export SPOOLBRAID_OPERATOR_TOKEN="$(openssl rand -hex 32)"
export SPOOLBRAID_SESSION_KEY="$(openssl rand -hex 32)"
spoolbraid serve
```

Sign in to [Deliveries](http://127.0.0.1:8055). The synthetic stock feed routes two valid records to SQLite and archives the warehouse record as a JSON file. A third record goes directly to dead letters because its inventory count is a string. Review the execution history and the recorded input.

For regular polling and delivery, run `spoolbraid worker --watch` in a separate local terminal. The [operator guide](docs/operator.md) covers manifest registration, authenticated webhooks and replay. The [connector SDK](docs/connectors.md) defines source and destination contracts.
