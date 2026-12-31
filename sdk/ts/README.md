# @newspulse/client (TypeScript/JavaScript SDK)

Zero-dependency `fetch` client for a running
[newspulsed](../../README.md) service — indirect macro/sector catalyst
signals affecting Pakistan Stock Exchange (PSX) equities. Works in
Node 18+, browsers, Deno and Bun. The scrapers and classifier stay in the
Go core; this package speaks the language-neutral wire contract
(`openapi.yaml`, `schemas/signal.json`, `asyncapi.yaml`).

## Install

```bash
npm install ./sdk/ts        # from a checkout of the newspulse repo
```

## Quickstart

```ts
import { NewsPulseClient, type Signal } from "@newspulse/client";

const client = new NewsPulseClient("http://localhost:8080", {
  apiKey: process.env.NEWSPULSE_API_KEY, // if the service requires one
});

const page = await client.listSignals({ company: "SYS" });
for (const signal of page.items) {
  console.log(signal.published_at, signal.headline, signal.tags);
}

// Live stream (SSE signal.created). lastEventId replays what you missed.
const abort = new AbortController();
for await (const signal of client.streamSignals({
  lastEventId: page.items[0]?.id,
  signal: abort.signal,
})) {
  console.log("new:", signal.headline);
}
```

Field names are snake_case exactly as on the wire (`published_at`,
`content_hash`, ...), so payloads validate directly against
`schemas/signal.json` in any language.

## API

- `new NewsPulseClient(baseUrl?, { apiKey?, fetch? })`
  - `health(signal?) -> Promise<boolean>`
  - `listSignals(filter?, signal?) -> Promise<SignalPage>`
    (`sector`, `sourceType`, `company`, `source`, `tag`, `since`, `until`,
    `limit`, `cursor`)
  - `getSignal(id, signal?) -> Promise<Signal>` (throws `NotFoundError`)
  - `streamSignals({ lastEventId?, signal? }) -> AsyncGenerator<Signal>`
- Types: `Signal`, `Impact`, `Direction`, `SignalPage`, `SignalFilter`;
  errors: `NewsPulseError` (with `.status`), `NotFoundError`.

The stream uses `fetch` + a small SSE reader instead of `EventSource` so
the `X-API-Key` header works everywhere.

## Develop

```bash
cd sdk/ts
npm test          # node --test against a fixture HTTP server, offline
npm run build     # tsc -> dist/ (typescript pinned in package.json)
```
