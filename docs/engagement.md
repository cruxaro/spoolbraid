# Synthetic stock feed implementation

A simulated warehouse needs to synchronize quantities while separating archive and inventory routes. Ask source owners whether sequence IDs are stable and append-only, what duplicate ID reuse means, and how concurrent edits are represented. Confirm destination idempotency, retention, data mappings, retry expectations and who can replay a dead letter.

Start with the sample SQLite source and file archive. Validate accepted, rejected and retried records with the destination owner. Roll out one route at a time and compare checkpoint position with receiving keys. Share the recovery drill, health views and credential configuration with the integration operator. Keep program receipts and the target receipt table for the approved replay window.

## Interview preparation

Explain the two atomic boundaries in 30 seconds. In a two-minute walkthrough, crash after the destination commit, resume the stale claim and show one persistent receiving record. Compare that outcome with a pre-validation rejection and a rate-limited polling source.

| Question | Design point |
| --- | --- |
| What commits with the cursor? | The page's input records and route jobs. |
| How are duplicates detected? | Source-scoped stable input keys and exact payload comparison. |
| What if a request commits before returning? | The restarted delivery uses a destination-owned idempotency key. |
| How are stale workers rejected? | Result compare-and-set checks the current random claim token. |
| What counts as a retryable HTTP response? | Transient statuses and transport failures under the target's idempotency contract. |
| Where do schema errors surface? | Input and mapped output validation before external delivery. |
| How does a version change affect queued work? | Jobs use the original pinned record. |
| Why sign webhooks? | Bind sender possession, body integrity and a limited timestamp window. |
| What can be replayed? | A dead delivery under its original key and immutable configuration. |
| How can you add a connector? | Implement the typed local poll and delivery contracts and run the crash/receipt tests. |

Study `runtime.py`, `connectors.py`, the two process-exit tests and the HTTP counterpart. Verify the result from scratch using the fixture.
