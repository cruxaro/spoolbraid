# Verify SpoolBraid

```sh
uv sync --locked --python 3.12
uv run --locked ruff check src scripts tests
uv run --locked ruff format --check src scripts tests
uv run --locked pytest -q
uv run --locked python -m scripts.measure
npm ci --ignore-scripts
npx playwright install chromium
npm run browser
uv build --no-sources
```

The native harness uses real SQLite databases, a local file tree, signed requests and a separate localhost HTTP counterpart backed by its own receipt database. It kills the worker after creating an uncommitted polled page and after a destination has committed but before the worker acknowledges delivery. The HTTP fixture returns a 429 with Retry-After on polling and a transient 503 after committing one destination effect. An accounting check counts actual receiving rows and checks exact mapped values. Native deadline tests avoid sleeping by moving a supplied clock.

The benchmark uses 600 synthetic SQLite rows, including 60 routed to files, to measure polling and durable delivery. The browser test opens a dead letter, requeues it after inspection and confirms that the pinned invalid input cannot reach a destination. It inspects connector health on a compact viewport and saves rendered evidence. Hosted Linux and macOS wheel and browser checks remain pending.
