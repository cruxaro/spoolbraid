# Architecture

SpoolBraid moves append-only records from identified sources into one or more local destinations. Every input pins an integration revision. Within a SQLite transaction the runtime records the event, creates a durable route job for each destination and advances a polling checkpoint. Expiring claims recover interrupted attempts. A late worker can finalize a result only while it holds the current claim token.

Destinations own deduplication across the external effect boundary. SQLite sinks use transaction-protected unique keys. File sinks publish complete objects with atomic hard links. HTTP sinks must implement a durable idempotency key contract. The worker obtains one stable delivery key before making a call and preserves it across retries, expired leases and replays. Network and database retry decisions use timestamped attempts and bounded backoff with explicit Retry-After handling.

The connector SDK exposes bounded source batches and destination delivery responses. The supported connector registry is code-owned. Workflows select named connectors and declaratively map fields. No integration definition loads arbitrary code or opens a URL from user data. JSON Schemas validate an event before mapping and a payload before delivery. An operator can inspect, repair a destination and replay a failed delivery under its original keys and pinned configuration.

- [HTTP retry and idempotency semantics](https://www.rfc-editor.org/rfc/rfc9110.html)
- [HTTP 429 response](https://www.rfc-editor.org/rfc/rfc6585.html#section-4)
- [Transactional outbox and duplicate delivery](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)
