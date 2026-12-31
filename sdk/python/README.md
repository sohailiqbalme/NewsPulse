# newspulse (Python SDK)

Thin, typed, zero-dependency Python client for a running
[newspulsed](../../README.md) service — indirect macro/sector catalyst
signals affecting Pakistan Stock Exchange (PSX) equities. The scrapers and
classifier stay in the Go core; this package speaks the language-neutral
wire contract (`openapi.yaml`, `schemas/signal.json`, `asyncapi.yaml`).

## Install

```bash
pip install ./sdk/python        # from a checkout of the newspulse repo
```

Requires Python 3.10+. No third-party dependencies (standard library only).

## Quickstart

```python
from newspulse import NewsPulseClient

client = NewsPulseClient("http://localhost:8080")  # api_key="..." if set

page = client.list_signals(company="SYS")
for signal in page.items:
    print(signal.published_at, signal.headline, signal.tags)

# Live stream (SSE). Pass the last seen ID to replay what you missed.
for signal in client.stream_signals(last_event_id=page.items[0].id):
    print("new:", signal.headline)
```

Raw HTTP works too — the contract is plain JSON with snake_case fields:

```python
import json
import urllib.request

url = "http://localhost:8080/v1/signals?company=SYS"
with urllib.request.urlopen(url, timeout=10) as resp:
    payload = json.loads(resp.read().decode("utf-8"))

for item in payload["items"]:
    print(item["published_at"], item["headline"], item["tags"], item["url"])
```

## Async

```python
import asyncio
from newspulse import AsyncNewsPulseClient

async def main() -> None:
    client = AsyncNewsPulseClient("http://localhost:8080")
    page = await client.list_signals(tag="layoffs")
    print([s.headline for s in page.items])
    async for signal in client.stream_signals():
        print("new:", signal.headline)

asyncio.run(main())
```

## API

- `NewsPulseClient(base_url, api_key=None, timeout=10)`
  - `health() -> bool`
  - `list_signals(sector=, source_type=, company=, source=, tag=, since=, until=, limit=, cursor=) -> SignalPage`
  - `get_signal(signal_id) -> Signal` (raises `NotFoundError`)
  - `stream_signals(last_event_id=None) -> Iterator[Signal]`
- `AsyncNewsPulseClient` — same methods, awaitable; `stream_signals` is an
  async iterator.
- Types: `Signal`, `Impact`, `SignalPage`, `Direction`; errors:
  `NewsPulseError` (with `.status`), `NotFoundError`.

## Tests

```bash
cd sdk/python && PYTHONPATH=src python3 -m unittest discover -s tests -v
```

Tests run against a local fixture HTTP server — no live network, no
newspulsed instance required.
