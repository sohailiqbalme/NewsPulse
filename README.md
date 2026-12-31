# newspulse

**One generalized evidence source for every kind of stock-relevant news.**
newspulse collects fundamental, macro, sector, company, official, analyst,
rumour and trend news from official and non-official sources, normalizes
every item into one proper format with its evidence link, and serves it
as APIs (REST + SSE) plus an embeddable Go library and Python/TypeScript
SDKs.

**newspulse decides NOTHING.** There is no bullish/bearish, no confidence,
no score, no recommendation and no importance filter anywhere in the
system. Every item is stored with factual tags, the companies mentioned,
its provenance (source, source type, publisher homepage) and the article
URL as evidence. The project consuming the API builds its own analysis
layer on top and decides what any news means.

What it collects, for **any stock** (not a hardcoded list):

- **Fundamental**: quarterly/annual results, profit, EPS, dividends,
  bonus/rights issues, buybacks, board meetings
- **Company-specific**: layoffs, plant shutdowns/fires, contract wins and
  losses, export-order losses, expansion, CEO changes, distress,
  bankruptcy, delisting — tagged `company:<ticker>` when known, and
  still extracted by name when the company is not in the seed dictionary
- **Sector-operational**: textile export volume, cement dispatches, auto
  sales, fertilizer offtake, cotton arrivals, LSM, bank deposits
- **Macro/indirect**: SBP policy, IMF/ADB, FBR tax/tariffs, USD/PKR,
  Brent/fuel, circular debt/NEPRA, commodities, trade/sanctions, credit
  ratings, politics/security, weather shocks
- **Official**: statistics and regulator/government releases where a
  public feed exists (labelled `source_type: official`)
- **Non-official**: analyst/brokerage reports, rumours and speculation
  (tagged `rumour`/`unconfirmed` when the wording says so), search
  trends (`source_type: trend`), press-release wires (`company`)
- **27 configured feeds (23 enabled), live-verified on 2026-12-31** (Dawn, Tribune, Geo,
  PBS, ProPakistani, TechJuice, CNBC, Investing, BBC, Guardian,
  Crunchbase, Google Trends PK, …) — see [SOURCES.md](SOURCES.md) for
  the evidence registry, including sources that blocked us and were
  left out rather than circumvented

Company coverage is generalized: a seed dictionary of ~70 large PSX
names (known ticker/sector), generic extraction for any other
company-like name, and an optional `companies_file` JSON to load a full
listed universe with no code change.

One boundary stays: PSX's own market data / DPS announcements need a
PSX licence, so they are not scraped. Everything else above is public
news with its evidence link.

## How it fits together

```
 publisher RSS/Atom feeds (your config, your verified URLs)
        │
        ▼
 ┌─────────────┐   fetch → dedupe → tag → persist → publish
 │  newspulsed  │   Go core: pkg/newspulse (Engine, Source, Tagger, Store)
 │  (Go)       │   SQLite store, content_hash deduplication
 └──────┬──────┘
        │  HTTP/JSON + SSE — the language-neutral wire contract:
        │  openapi.yaml · schemas/signal.json · asyncapi.yaml
        ├──────────────┬───────────────┬──────────────────┐
        ▼              ▼               ▼                  ▼
   Go client      Python SDK      TypeScript SDK     Rust/Java/…
   pkg/newspulse   sdk/python      sdk/ts             make sdk (codegen)
```

One canonical signal shape everywhere (snake_case, ISO-8601 UTC):

```json
{
  "id": "sig_9f1a2b3c4d5e6f708192a3b4",
  "source": "dawn_business",
  "source_type": "news",
  "source_homepage": "https://www.dawn.com/business",
  "headline": "Systems Limited lays off employees amid restructuring",
  "summary": "Short normalized excerpt",
  "published_at": "2026-12-31T04:15:00Z",
  "fetched_at": "2026-12-31T04:16:00Z",
  "url": "https://example.com/article",
  "content_hash": "sha256:9f1a2b3c…",
  "tags": ["company:sys", "layoffs", "restructuring"],
  "entities": [
    { "kind": "company", "name": "Systems Limited", "ticker": "SYS", "sector": "IT" }
  ],
  "categories": ["Business"]
}
```

No direction, confidence or score field exists — by design. `source_type`
is one of `official`, `news`, `company`, `analyst`, `rumour`, `social`,
`trend`, `aggregator`; consumers weight provenance themselves. Sector
codes on entities include `BANKING`, `POWER_IPP`, `OIL_GAS`,
`FERTILIZER`, `CEMENT`, `TEXTILE`, `AUTO`, `STEEL`, `SUGAR`, `PHARMA`,
`IT` — treat unknown codes as opaque strings.



## Quickstart: service

```bash
cp config.example.yaml config.yaml   # 27 configured feeds (23 enabled), live-verified
go run ./cmd/newspulsed -config config.yaml
```

```bash
curl 'http://localhost:8080/v1/signals?company=SYS'          # any stock
curl 'http://localhost:8080/v1/signals?tag=fundamentals'      # results/dividends
curl 'http://localhost:8080/v1/signals?source_type=official'  # official only
curl 'http://localhost:8080/v1/signals?tag=rumour'            # unconfirmed talk
curl 'http://localhost:8080/v1/signals/sig_9f1a2b3c4d5e6f708192a3b4'
curl -N 'http://localhost:8080/v1/signals/stream' \
     -H 'Last-Event-ID: sig_9f1a2b3c4d5e6f708192a3b4'   # replay, then live
curl 'http://localhost:8080/healthz'
```

SSE events are framed `id: <signal_id>`, `event: signal.created`,
`data: <Signal JSON>`, with a `: heartbeat` comment every 15s. List/item
responses carry `ETag` + `Cache-Control`; send `If-None-Match` for `304`.
The service binds **127.0.0.1 by default**. Set `NEWSPULSE_API_KEY` to
require an `X-API-Key` header on `/v1/*` (`/healthz` stays open);
binding beyond loopback without a key is refused unless you explicitly
set `NEWSPULSE_ALLOW_INSECURE=1`. Authenticated responses are
`Cache-Control: private`; requests are rate-limited per IP and SSE
connections are capped. Full contract: [`openapi.yaml`](openapi.yaml)
and [`asyncapi.yaml`](asyncapi.yaml).

Docker:

```bash
docker build -t newspulse .
docker run -p 8080:8080 -v newspulse-data:/data \
  -e NEWSPULSE_API_KEY=<redacted> \
  -v "$PWD/config.yaml:/config.yaml:ro" newspulse -config /config.yaml
```

## Quickstart: Go library (embed it)

```go
import "github.com/sohailiqbalme/NewsPulse/pkg/newspulse"

source, _ := newspulse.NewRSSSource(
    newspulse.SourceConfig{Name: "dawn_business", URL: feedURL, Kind: "rss", Type: newspulse.SourceTypeNews},
    newspulse.WithRobotsChecker(newspulse.DefaultRobotsChecker(nil, "")),
)
store, _ := newspulse.OpenSQLite("newspulse.db") // or newspulse.NewMemoryStore()
engine := newspulse.NewEngine(
    newspulse.WithSources(source),
    newspulse.WithTagger(newspulse.RuleTagger{}),
    newspulse.WithStore(store),
)
inserted, _ := engine.RunOnce(ctx)              // or engine.Run(ctx) to poll
page, _, _ := store.List(ctx, newspulse.Filter{Company: "SYS"}) // same structs as the API
```

Runnable version: [`examples/embed_library`](examples/embed_library/main.go).
To consume a *remote* `newspulsed` from Go instead, use
`newspulse.NewClient(baseURL, newspulse.WithAPIKey(key))` — `ListSignals`,
`GetSignal`, `Stream` with the identical `Signal` structs.

Key library pieces: `Engine` (fetch → dedupe → tag → persist →
publish; parallel polling, per-source circuit-breaker backoff; only newly
inserted signals are published, so restarts never re-emit; **everything
is stored — no importance judgement**), `Source` (RSS/Atom via
`gofeed/v2`, ETag/If-Modified-Since, jittered retry on 429/5xx, robots
hook), `Tagger` (deterministic factual topic tags + company entities;
optional `HTTPTagger` for an LLM gateway layered via `FallbackTagger`),
`CompanyRegistry` (seed dictionary + generic extraction + loadable full
universe), `Store` (SQLite with `content_hash` uniqueness + indexed
queries, plus an in-memory store).

## Quickstart: Python

```bash
pip install ./sdk/python
```

```python
from newspulse import NewsPulseClient

client = NewsPulseClient("http://localhost:8080")
page = client.list_signals(company="SYS")  # any stock
for signal in page.items:
    print(signal.published_at, signal.headline, signal.tags, signal.url)

for signal in client.stream_signals(last_event_id=page.items[0].id):
    print("new:", signal.headline)
```

Zero dependencies, sync + async clients. See
[`sdk/python/README.md`](sdk/python/README.md).

## Quickstart: TypeScript / JavaScript

```bash
npm install ./sdk/ts
```

```ts
import { NewsPulseClient } from "@newspulse/client";

const client = new NewsPulseClient("http://localhost:8080");
const page = await client.listSignals({ company: "SYS" }); // any stock
for (const signal of page.items) {
  console.log(signal.published_at, signal.headline, signal.tags, signal.url);
}
for await (const signal of client.streamSignals({ lastEventId: page.items[0]?.id })) {
  console.log("new:", signal.headline);
}
```

Zero-dependency `fetch` client with exported `Signal`/`Entity` types.
See [`sdk/ts/README.md`](sdk/ts/README.md).

## Other languages (Rust, Java, C#, …)

`openapi.yaml` + `schemas/signal.json` are the single source of truth.
Generate a client with the pinned toolchain:

```bash
make sdk        # Rust client via openapi-generator + Go types check via oapi-codegen
```

Pinned versions live at the top of the [`Makefile`](Makefile)
(openapi-generator-cli 2.45.0, oapi-codegen v2.9.0). Swap `-g rust` for
your generator. `make contract` runs the contract test proving Go JSON
output validates against `schemas/signal.json`.

## Configuration

Flags > environment > config file > defaults. See
[`config.example.yaml`](config.example.yaml) and
[`.env.example`](.env.example).

| Setting | Flag | Env | Default |
| --- | --- | --- | --- |
| Listen address | `-addr` | `NEWSPULSE_ADDR` | `127.0.0.1:8080` |
| SQLite path | `-db` | `NEWSPULSE_DB` | `newspulse.db` |
| Config file | `-config` | `NEWSPULSE_CONFIG` | — |
| Poll interval | `-poll` | `NEWSPULSE_POLL_INTERVAL` | `5m` (min `10s`) |
| API key | — | `NEWSPULSE_API_KEY` | unset (loopback only; required beyond it) |
| Feed sources | — | `NEWSPULSE_FEEDS` (`name\|url,…`) or `NEWSPULSE_SOURCES_JSON` | from config file |
| Respect robots.txt | — | `NEWSPULSE_RESPECT_ROBOTS` | `true` |
| User-Agent | — | `NEWSPULSE_USER_AGENT` | `newspulse/0.2 (+…)` |
| LLM tagger | — | `NEWSPULSE_TAGGER_URL` (+ `_API_KEY`) | rule tagger only |
| Retention | — | `NEWSPULSE_RETENTION_DAYS` | `0` (keep all evidence) |
| Private feed URLs | — | `NEWSPULSE_ALLOW_PRIVATE_FEEDS` | `false` (SSRF guard) |
| Trusted reverse proxy | — | `NEWSPULSE_TRUST_PROXY` | `false` (X-Forwarded-For ignored) |
| Company universe file | — | `NEWSPULSE_COMPANIES_FILE` | seed dictionary + generic extraction |

Feed URLs live in config, never in code. The shipped example config
contains real feeds verified live on 2026-12-31 with evidence links in
[SOURCES.md](SOURCES.md) — including the honest list of sources that
blocked us (Business Recorder, SBP) and were left out rather than
circumvented. A feed that returns 403/429 is a backoff event, never a
crash. Every signal carries its article URL as evidence.

## Compliance — read this before pointing it at a publisher

- **Check each publisher's terms and `robots.txt` for your use.**
  newspulsed honors robots.txt by default (`NEWSPULSE_RESPECT_ROBOTS=true`)
  and sends an identifying `User-Agent`; keep both, ideally with a
  contact URL in the agent string so publishers can reach you.
- Poll politely: the default 5-minute interval with ETag conditional
  requests is plenty for macro catalysts. The poller backs off
  exponentially per source on errors.
- newspulse stores headlines, short excerpts and links — not full article
  text. Respect copyright and any redistribution limits in the terms you
  agreed to; this software gives you no rights to a publisher's content.
- newspulse makes no judgement about any item and is **not investment
  advice**. Rumour/trend items are labelled by provenance and wording;
  verifying them is the consuming project's job.

## Development

```bash
make test       # Go + Python + TS suites, all offline fixture servers
make vet        # go vet ./...
make contract   # Go JSON vs schemas/signal.json
make build      # bin/newspulsed
```

Go tests use `httptest` RSS/Atom fixtures — no live network required:
`go test ./...` passes offline once modules are downloaded.

## Repository layout

```
openapi.yaml                  REST contract (canonical)
asyncapi.yaml                 SSE event contract (signal.created)
schemas/signal.json           JSON Schema for Signal/Entity (canonical)
pkg/newspulse/                 Go library: types, hash, source, tagger, companies,
                              store, engine, HTTP/SSE client
cmd/newspulsed/                service: poller + SQLite + REST/SSE API
examples/embed_library/       embed the Go library without the service
sdk/python/                   typed Python SDK (sync + async, stdlib only)
sdk/ts/                       zero-dependency TypeScript/JS SDK
config.example.yaml           verified real feeds, ready to run
SOURCES.md                    source evidence registry (homepage + sample article per feed)
Dockerfile · Makefile · .env.example
```

## License

MIT — see [LICENSE](LICENSE).
