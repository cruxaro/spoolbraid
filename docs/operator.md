# Operate a workspace

Verify candidate assets before installing.

```sh
shasum -a 256 -c SHA256SUMS
uv venv --python 3.12
uv pip sync --require-hashes spoolbraid-runtime.txt
uv pip install --no-deps spoolbraid-0.1.0rc1-py3-none-any.whl
source .venv/bin/activate
```

Choose a private working directory. All commands accept `--root DIRECTORY` and `--db FILE` before the action. In an empty directory, `spoolbraid demo` creates both. For a new empty integration, create the connector directory and run `spoolbraid init`.

## Register and operate

Register a JSON manifest with `spoolbraid register manifest.json`. Use its full revision digest with `spoolbraid activate REVISION`. The console can register and activate revisions. A version's definition is immutable. A revision for the same source inherits its active predecessor's checkpoint. Changing the source contract changes the input identity namespace.

A manifest supplies `name`, `version`, `source`, `input_schema`, `routes` and an optional delivery attempt limit. Each route specifies a name, sink configuration, optional exact comparison of a dotted input path, mapping from output keys to dotted input paths, and an output JSON Schema. See `spoolbraid.demo.manifest()` for the stock manifest. Both schemas use Draft 2020-12. Incompatible source records go to dead letters before transformation. Output validation and missing mapping fields fail before the sink call.

For a poll source, run `spoolbraid poll INTEGRATION` to read one page. Run `spoolbraid worker` for one polling and delivery cycle or `spoolbraid worker --watch` for recurring cycles. An interrupted worker's job becomes eligible after its 30-second lease. A low worker count is appropriate for local deployments. Investigate accumulated jobs and backoff status via the interface. For 429 or 503 with Retry-After the worker honors the longer of that delay and exponential backoff. Excessive destination wait requests move to dead letters for operator review.

A webhook source uses `POST /hooks/INTEGRATION`. Send an object containing `id` and `payload`. Apply lowercase hex HMAC-SHA256 over the ASCII Unix timestamp, a literal period and the exact UTF-8 body. Place the timestamp and HMAC in `X-Event-Timestamp` and `X-Event-Signature`. The manifest's credential field holds the name of an environment variable containing the shared signing secret. Use a cryptographically random signing secret of at least 32 characters. Keep keys, auth headers and raw credentials out of logs. The timestamp allows up to five minutes of clock skew. Repeat the original stable input ID on re-delivery.

## Diagnose and recover

Inspect the first failing stage, attempts, payload and last result from Dead letters. After restoring destination availability, replay the pinned delivery. Replay retains the original mapping, event and delivery identity. To fix malformed source input, preserve the original evidence and publish a corrected event with a new source ID. Verify the effect in the receiving system before closing the case.

For a planned backup, stop the worker and console and preserve the runtime and connector data together. SQLite's native backup interface is appropriate for a live database. Protect saved outputs and backups like the inputs. The local runtime retains execution history. Rotate workspaces according to retention needs and keep destination receipts for the replay lifetime.
