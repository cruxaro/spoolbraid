# Security and limits

SpoolBraid uses a private local workspace and an OS-controlled connector root. The operator owns all workflow configuration. Its console uses a loopback Host, signed Strict SameSite session, CSRF and escaped content. Webhook requests have separate HMAC credentials. HTTP connectors use a literal loopback address, bounded response size and no redirects. Configured filenames stay inside the resolved connector root.

Use separate random credentials and secure the owner account. Never place tokens in integration payloads or input files. The workspace displays input evidence to the authenticated operator. Connector result codes and worker logs exclude payload values, arbitrary HTTP bodies and auth headers. Protect the private database, input files and receipts.

The runtime provides at-least-once attempts. Effect deduplication requires cooperative destination semantics. The file and SQLite sinks verify original contents on duplicate keys. The HTTP protocol requires a durable destination key. Out-of-order source checkpoints, rotated or mutated historical file content, uncooperative sinks and multi-tenant service exposure fall outside the contract. Verify real integrations before use. Report issues privately to the workspace owner.
