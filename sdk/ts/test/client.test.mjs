// Offline tests for the TS SDK against a fixture HTTP server.
// Run: npm test   (node --test; Node >= 22 strips types from src/index.ts)
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { after, before, test } from "node:test";

import { NotFoundError, NewsPulseClient, NewsPulseError } from "../src/index.ts";

const SIGNAL = {
  id: "sig_9f1a2b3c4d5e6f708192a3b4",
  source: "dawn_business",
  source_type: "news",
  source_homepage: "https://www.dawn.com/business",
  headline: "Systems Limited lays off employees amid restructuring",
  summary: "Short normalized excerpt",
  published_at: "2026-12-31T04:15:00Z",
  fetched_at: "2026-12-31T04:16:00Z",
  url: "https://example.com/article",
  content_hash: "sha256:" + "9f1a2b3c".repeat(8),
  tags: ["company:sys", "layoffs", "restructuring"],
  entities: [
    { kind: "company", name: "Systems Limited", ticker: "SYS", sector: "IT" },
  ],
  categories: ["Business"],
};
const SIGNAL2 = { ...SIGNAL, id: "sig_aaaaaaaaaaaaaaaaaaaaaaaa", headline: "Brent crude rises" };

let server;
let baseUrl;
let lastUrl;
let lastHeaders;

before(async () => {
  server = createServer((req, res) => {
    lastUrl = new URL(req.url, "http://fixture");
    lastHeaders = req.headers;
    const json = (status, payload) => {
      res.writeHead(status, { "Content-Type": "application/json" });
      res.end(JSON.stringify(payload));
    };
    if (lastUrl.pathname.startsWith("/v1/") && req.headers["x-api-key"] !== "test-key") {
      return json(401, { error: "missing or invalid X-API-Key" });
    }
    if (lastUrl.pathname === "/healthz") return json(200, { status: "ok" });
    if (lastUrl.pathname === "/v1/signals") return json(200, { items: [SIGNAL], next_cursor: "cursor-2" });
    if (lastUrl.pathname === "/v1/signals/stream") {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      return res.end(
        `: heartbeat\n\nid: ${SIGNAL2.id}\nevent: signal.created\ndata: ${JSON.stringify(SIGNAL2)}\n\n`,
      );
    }
    if (lastUrl.pathname === `/v1/signals/${SIGNAL.id}`) return json(200, SIGNAL);
    return json(404, { error: "signal not found" });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  baseUrl = `http://127.0.0.1:${server.address().port}`;
});

after(() => server.close());

test("health and listSignals with filters", async () => {
  const client = new NewsPulseClient(baseUrl, { apiKey: "test-key" });
  assert.equal(await client.health(), true);
  const page = await client.listSignals({ company: "SYS", limit: 5 });
  assert.equal(page.next_cursor, "cursor-2");
  assert.equal(page.items.length, 1);
  assert.equal(page.items[0].entities[0].ticker, "SYS");
  assert.ok(page.items[0].tags.includes("layoffs"));
  assert.equal(lastUrl.searchParams.get("company"), "SYS");
  assert.equal(lastHeaders["x-api-key"], "test-key");
});

test("getSignal and NotFoundError", async () => {
  const client = new NewsPulseClient(baseUrl, { apiKey: "test-key" });
  const signal = await client.getSignal(SIGNAL.id);
  assert.equal(signal.headline, SIGNAL.headline);
  await assert.rejects(() => client.getSignal("sig_missing"), NotFoundError);
});

test("auth error carries status", async () => {
  const client = new NewsPulseClient(baseUrl); // no key
  await assert.rejects(
    () => client.listSignals(),
    (err) => err instanceof NewsPulseError && err.status === 401,
  );
});

test("streamSignals replays with Last-Event-ID", async () => {
  const client = new NewsPulseClient(baseUrl, { apiKey: "test-key" });
  const events = [];
  for await (const signal of client.streamSignals({ lastEventId: SIGNAL.id, autoReconnect: false })) {
    events.push(signal);
  }
  assert.equal(events.length, 1);
  assert.equal(events[0].id, SIGNAL2.id);
  assert.equal(lastHeaders["last-event-id"], SIGNAL.id);
});
