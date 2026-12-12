# Connector SDK

The code-owned connector registry in `spoolbraid.connectors` maps a manifest's kind to a factory accepting the connector root and validated specification. Place a new trusted implementation behind that registry. It exposes two methods.

- `poll(checkpoint, count)` returns a strictly increasing list of `Record(checkpoint, id, payload)` values, no more than the requested page size. Checkpoint and record ID must survive a runtime restart. The caller commits the page and new checkpoint together.
- `deliver(key, body)` accepts an immutable delivery key and validated object and returns a safe outcome code. Preserve the destination key and payload when the call is retried. If a key already exists with different content, report a permanent conflict. Raise `IntegrationError` with a safe code and an optional transient wait. Exception messages must exclude credentials, request content and arbitrary remote error text.

Never accept executable connector references or endpoint substitution from an event. Extend `ConnectorSpec` for any new typed options and add file-sandbox, permission, crash-after-effect and unknown-outcome tests to the connector. Internal test code can supply a trusted implementation through the registry. Installed integration manifests select only registered kinds.

## Protocols

| Connector | Source | Destination |
| --- | --- | --- |
| SQLite | Read-only `integration_feed(seq INTEGER PRIMARY KEY, id TEXT, payload TEXT)` with append-only sequence. | Transactionally inserts into `integration_delivery(key TEXT PRIMARY KEY, payload TEXT)` and checks duplicate payload identity. |
| File | A JSON object containing `id` and `payload` per newline in an append-only file. Cursor is a byte boundary. Truncation halts ingestion. | Publishes a complete JSON object with an atomic hard link in a provisioned directory on a local filesystem. |
| HTTP | Loopback GET of a fixed path with `after` and `limit` query parameters. Return a JSON array with increasing `seq`, `id` and `payload`. | Loopback POST of JSON with durable `Idempotency-Key` handling required for this protocol. A 2xx response confirms receipt. |
| Webhook | Signed push endpoint, durable canonical source key. | Incoming transport only. |

File names must be workspace-relative. HTTP ports and paths are fixed in the manifest. HTTP credentials are referenced by environment variable names. The HTTP adapter does not follow redirects or use proxies. Local HTTP and SQLite counterparts are verified. Connecting a new product requires protocol and permission verification with that product.
