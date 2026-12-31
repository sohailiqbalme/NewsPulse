/**
 * newspulse — TypeScript/JavaScript SDK for stock-news evidence records.
 * newspulse judges nothing: no direction/confidence/score exists in the
 * contract; your project decides what news means.
 *
 * Zero dependencies: uses the global `fetch` (Node 18+, browsers, Deno,
 * Bun). The scrapers and tagger live in the Go core (newspulsed); this
 * client speaks the language-neutral wire contract (`openapi.yaml`,
 * `schemas/signal.json`, `asyncapi.yaml`). Field names stay snake_case
 * exactly as on the wire.
 *
 * @example
 * ```ts
 * import { NewsPulseClient } from "@newspulse/client";
 *
 * const client = new NewsPulseClient("http://localhost:8080");
 * const page = await client.listSignals({ company: "SYS" }); // any stock
 * for (const signal of page.items) {
 *   console.log(signal.published_at, signal.headline, signal.tags, signal.url);
 * }
 * for await (const signal of client.streamSignals({ lastEventId: page.items[0]?.id })) {
 *   console.log("new:", signal.headline);
 * }
 * ```
 */

/** Provenance label: where the news came from. Weight it yourself. */
export type SourceType =
  | "official" | "news" | "company" | "analyst"
  | "rumour" | "social" | "trend" | "aggregator";

/** A company mentioned in a signal. Ticker/sector when known. */
export interface Entity {
  kind: string;
  name: string;
  ticker?: string;
  sector?: string;
}

/** One additional publisher sighting of a signal. */
export interface Provenance {
  source: string;
  source_type: SourceType;
  url: string;
  fetched_at: string;
}

/** Canonical newspulse evidence record (see schemas/signal.json). */
export interface Signal {
  id: string;
  source: string;
  source_type: SourceType;
  source_homepage: string;
  headline: string;
  summary: string;
  /** ISO-8601 UTC, e.g. "2026-12-31T04:15:00Z". */
  published_at: string;
  /** ISO-8601 UTC. */
  fetched_at: string;
  /** Article link — the evidence. */
  url: string;
  content_hash: string;
  tags: string[];
  entities: Entity[];
  categories: string[];
  /** True when published_at is fetch time, not the publisher's. */
  published_at_estimated: boolean;
  /** Other publishers that carried the same article. */
  also_seen_in: Provenance[];
}

/** One page of GET /v1/signals. */
export interface SignalPage {
  items: Signal[];
  next_cursor?: string;
}

/** Filters for listSignals. All factual selectors; no judgement filters
 * exist because newspulse makes no judgement. */
export interface SignalFilter {
  sector?: string;
  sourceType?: SourceType;
  /** Ticker (SYS) or company-name substring. Any stock. */
  company?: string;
  source?: string;
  /** Exact tag, e.g. "layoffs" or "company:SYS". */
  tag?: string;
  /** ISO-8601 UTC or Date. */
  since?: string | Date;
  /** ISO-8601 UTC or Date. */
  until?: string | Date;
  limit?: number;
  cursor?: string;
}

/** Options for NewsPulseClient. */
export interface NewsPulseClientOptions {
  /** Sent as X-API-Key when the service requires one. */
  apiKey?: string;
  /** Custom fetch implementation (tests, proxies, older runtimes). */
  fetch?: typeof fetch;
}

/** A non-200 response from newspulsed. */
export class NewsPulseError extends Error {
  readonly status: number;
  constructor(message: string, status: number) {
    super(message);
    this.name = "NewsPulseError";
    this.status = status;
  }
}

/** The requested signal ID does not exist. */
export class NotFoundError extends NewsPulseError {
  constructor(message = "signal not found") {
    super(message, 404);
    this.name = "NotFoundError";
  }
}

function formatTime(value: string | Date): string {
  return value instanceof Date ? value.toISOString() : value;
}

/** Thin client for a running newspulsed service. */
export class NewsPulseClient {
  readonly baseUrl: string;
  private readonly apiKey?: string;
  private readonly fetchImpl: typeof fetch;

  constructor(baseUrl = "http://localhost:8080", options: NewsPulseClientOptions = {}) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.apiKey = options.apiKey;
    const impl = options.fetch ?? globalThis.fetch;
    if (!impl) {
      throw new Error("newspulse: global fetch unavailable; pass options.fetch");
    }
    this.fetchImpl = impl;
  }

  private headers(accept: string, extra: Record<string, string> = {}): Headers {
    const headers = new Headers({ Accept: accept, ...extra });
    if (this.apiKey) headers.set("X-API-Key", this.apiKey);
    return headers;
  }

  private async request(path: string, accept: string, extra?: Record<string, string>, signal?: AbortSignal): Promise<Response> {
    const resp = await this.fetchImpl(this.baseUrl + path, {
      headers: this.headers(accept, extra),
      signal,
    });
    if (!resp.ok) {
      let message = `HTTP ${resp.status}`;
      try {
        const payload = (await resp.clone().json()) as { error?: string };
        if (payload.error) message = payload.error;
      } catch {
        /* non-JSON error body: keep the status message */
      }
      if (resp.status === 404) throw new NotFoundError(message);
      throw new NewsPulseError(message, resp.status);
    }
    return resp;
  }

  /** True when GET /healthz answers ok. */
  async health(signal?: AbortSignal): Promise<boolean> {
    const resp = await this.request("/healthz", "application/json", undefined, signal);
    const payload = (await resp.json()) as { status?: string };
    return payload.status === "ok";
  }

  /** List signals newest-first; follow next_cursor to paginate. */
  async listSignals(filter: SignalFilter = {}, signal?: AbortSignal): Promise<SignalPage> {
    const params = new URLSearchParams();
    if (filter.sector) params.set("sector", filter.sector);
    if (filter.sourceType) params.set("source_type", filter.sourceType);
    if (filter.company) params.set("company", filter.company);
    if (filter.source) params.set("source", filter.source);
    if (filter.tag) params.set("tag", filter.tag);
    if (filter.since !== undefined) params.set("since", formatTime(filter.since));
    if (filter.until !== undefined) params.set("until", formatTime(filter.until));
    if (filter.limit !== undefined) params.set("limit", String(filter.limit));
    if (filter.cursor) params.set("cursor", filter.cursor);
    const query = params.toString();
    const resp = await this.request(`/v1/signals${query ? `?${query}` : ""}`, "application/json", undefined, signal);
    const page = (await resp.json()) as SignalPage;
    return { items: page.items ?? [], next_cursor: page.next_cursor ?? "" };
  }

  /** Fetch one signal by ID; throws NotFoundError when absent. */
  async getSignal(id: string, signal?: AbortSignal): Promise<Signal> {
    const resp = await this.request(`/v1/signals/${encodeURIComponent(id)}`, "application/json", undefined, signal);
    return (await resp.json()) as Signal;
  }

  /**
   * Stream live signals (SSE `signal.created` events) as an async
   * iterable. Pass `lastEventId` to replay signals stored while
   * disconnected, then continue live. Abort via `signal` or by breaking
   * out of the loop.
   *
   * Uses fetch rather than EventSource so the X-API-Key header works in
   * browsers and Node alike.
   */
  async *streamSignals(
    options: {
      lastEventId?: string;
      signal?: AbortSignal;
      /** Automatic recovery with Last-Event-ID replay (default true). */
      autoReconnect?: boolean;
      maxRetries?: number;
    } = {},
  ): AsyncGenerator<Signal, void, unknown> {
    const autoReconnect = options.autoReconnect ?? true;
    let lastId = options.lastEventId;
    let failures = 0;
    for (;;) {
      try {
        for await (const signal of this.streamOnce(lastId, options.signal)) {
          failures = 0;
          lastId = signal.id;
          yield signal;
        }
      } catch (err) {
        if (options.signal?.aborted) throw err;
        if (err instanceof NewsPulseError && (err.status === 401 || err.status === 403)) throw err;
        if (!autoReconnect) throw err;
        failures += 1;
        if (options.maxRetries !== undefined && failures > options.maxRetries) throw err;
        await sleep(Math.min(30_000, 1000 * 2 ** Math.min(failures - 1, 5)), options.signal);
        continue;
      }
      // Clean EOF: server closed (shutdown / slow-subscriber resync).
      if (!autoReconnect) return;
      failures += 1;
      if (options.maxRetries !== undefined && failures > options.maxRetries) return;
      await sleep(Math.min(30_000, 1000 * 2 ** Math.min(failures - 1, 5)), options.signal);
    }
  }

  private async *streamOnce(
    lastEventId: string | undefined,
    signal?: AbortSignal,
  ): AsyncGenerator<Signal, void, unknown> {
    const extra: Record<string, string> = {};
    if (lastEventId) extra["Last-Event-ID"] = lastEventId;
    const resp = await this.request("/v1/signals/stream", "text/event-stream", extra, signal);
    if (!resp.body) throw new NewsPulseError("stream response has no body", resp.status);

    const reader = resp.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let dataLines: string[] = [];
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let newline: number;
        while ((newline = buffer.indexOf("\n")) >= 0) {
          const line = buffer.slice(0, newline).replace(/\r$/, "");
          buffer = buffer.slice(newline + 1);
          if (line === "") {
            if (dataLines.length > 0) {
              const payload = dataLines.join("\n");
              dataLines = [];
              yield JSON.parse(payload) as Signal;
            }
          } else if (line.startsWith(":")) {
            /* heartbeat comment */
          } else if (line.startsWith("data:")) {
            dataLines.push(line.slice("data:".length).replace(/^ /, ""));
          }
          /* id: / event: lines need no action; the ID is in the JSON. */
        }
      }
      if (dataLines.length > 0) {
        yield JSON.parse(dataLines.join("\n")) as Signal;
      }
    } finally {
      try {
        await reader.cancel();
      } catch {
        /* already closed */
      }
      reader.releaseLock();
    }
  }
}

export default NewsPulseClient;

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener("abort", () => {
      clearTimeout(timer);
      reject(signal.reason ?? new Error("aborted"));
    }, { once: true });
  });
}
