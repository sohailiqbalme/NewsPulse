"""Typed Python client for a newspulsed service.

Zero required dependencies: the sync client uses only the standard library
(``urllib``). The async client bridges the same code through threads, so it
also needs nothing beyond the standard library. The wire contract is
``openapi.yaml`` + ``schemas/signal.json`` in the newspulse repository;
field names stay snake_case exactly as on the wire.

Example::

    from newspulse import NewsPulseClient

    client = NewsPulseClient("http://localhost:8080")
    page = client.list_signals(company="SYS")  # any stock; newspulse judges nothing
    for signal in page.items:
        print(signal.published_at, signal.headline, signal.tags, signal.url)

    for signal in client.stream_signals(last_event_id=page.items[0].id):
        print("new:", signal.headline)
"""

from __future__ import annotations

import asyncio
import http.client
import json
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Iterator, Literal, Mapping, Optional, Sequence

SourceType = Literal["official", "news", "company", "analyst", "rumour", "social", "trend", "aggregator"]

__all__ = [
    "AsyncNewsPulseClient",
    "Entity",
    "SourceType",
    "NotFoundError",
    "NewsPulseClient",
    "NewsPulseError",
    "Signal",
    "SignalPage",
]


class NewsPulseError(Exception):
    """A non-200 response (or transport failure) from newspulsed."""

    def __init__(self, message: str, status: Optional[int] = None) -> None:
        super().__init__(message)
        self.status = status


class NotFoundError(NewsPulseError):
    """The requested signal ID does not exist."""


@dataclass(frozen=True)
class Entity:
    """A company mentioned in a signal. Ticker/sector when known."""

    kind: str
    name: str
    ticker: str = ""
    sector: str = ""

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "Entity":
        return cls(
            kind=str(data.get("kind", "company")),
            name=str(data["name"]),
            ticker=str(data.get("ticker", "")),
            sector=str(data.get("sector", "")),
        )

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"kind": self.kind, "name": self.name}
        if self.ticker:
            out["ticker"] = self.ticker
        if self.sector:
            out["sector"] = self.sector
        return out


def _parse_datetime(value: str) -> datetime:
    # Wire format is ISO-8601 UTC ("2026-12-31T04:15:00Z"); fromisoformat in
    # 3.11+ accepts "Z", older versions need the offset spelled out.
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))


@dataclass(frozen=True)
class Provenance:
    """One additional publisher sighting of a signal."""

    source: str
    source_type: str
    url: str
    fetched_at: datetime

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "Provenance":
        return cls(
            source=str(data.get("source", "")),
            source_type=str(data.get("source_type", "news")),
            url=str(data.get("url", "")),
            fetched_at=_parse_datetime(str(data["fetched_at"])),
        )


@dataclass(frozen=True)
class Signal:
    """Canonical newspulse evidence record (see schemas/signal.json).

    No direction/confidence/score exists by design: your project decides
    what the news means. ``url`` is the evidence link.
    """

    id: str
    source: str
    source_type: str
    source_homepage: str
    headline: str
    summary: str
    published_at: datetime
    fetched_at: datetime
    url: str
    content_hash: str
    tags: Sequence[str] = field(default_factory=tuple)
    entities: Sequence[Entity] = field(default_factory=tuple)
    categories: Sequence[str] = field(default_factory=tuple)
    #: True when published_at is the fetch time, not the publisher's (R13).
    published_at_estimated: bool = False
    #: Other publishers that carried the same article (R14).
    also_seen_in: Sequence["Provenance"] = field(default_factory=tuple)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "Signal":
        return cls(
            id=str(data["id"]),
            source=str(data["source"]),
            source_type=str(data.get("source_type", "news")),
            source_homepage=str(data.get("source_homepage", "")),
            headline=str(data["headline"]),
            summary=str(data.get("summary", "")),
            published_at=_parse_datetime(str(data["published_at"])),
            fetched_at=_parse_datetime(str(data["fetched_at"])),
            url=str(data["url"]),
            content_hash=str(data["content_hash"]),
            tags=tuple(data.get("tags") or ()),
            entities=tuple(Entity.from_dict(e) for e in (data.get("entities") or ())),
            categories=tuple(data.get("categories") or ()),
            published_at_estimated=bool(data.get("published_at_estimated")),
            also_seen_in=tuple(
                Provenance.from_dict(item) for item in (data.get("also_seen_in") or ())
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        def fmt(dt: datetime) -> str:
            return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        return {
            "id": self.id,
            "source": self.source,
            "source_type": self.source_type,
            "source_homepage": self.source_homepage,
            "headline": self.headline,
            "summary": self.summary,
            "published_at": fmt(self.published_at),
            "fetched_at": fmt(self.fetched_at),
            "url": self.url,
            "content_hash": self.content_hash,
            "tags": list(self.tags),
            "entities": [entity.to_dict() for entity in self.entities],
            "categories": list(self.categories),
        }


@dataclass(frozen=True)
class SignalPage:
    """One page of ``GET /v1/signals``."""

    items: Sequence[Signal]
    next_cursor: str = ""


def _format_since(value: "datetime | str") -> str:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return value


class NewsPulseClient:
    """Sync client for newspulsed, standard library only.

    Args:
        base_url: e.g. ``"http://localhost:8080"``.
        api_key: sent as ``X-API-Key`` when the service requires one.
        timeout: per-request timeout in seconds (stream reads use no
            total timeout; heartbeats keep the connection observable).
    """

    def __init__(
        self,
        base_url: str = "http://localhost:8080",
        *,
        api_key: Optional[str] = None,
        timeout: float = 10.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout

    # -- internals -----------------------------------------------------
    _DEFAULT_TIMEOUT = object()  # sentinel: None must mean "no timeout" (F02)

    def _request(self, path: str, *, accept: str = "application/json",
                 extra_headers: Optional[Mapping[str, str]] = None,
                 timeout: Any = _DEFAULT_TIMEOUT):
        headers = {"Accept": accept, "User-Agent": "newspulse-python/0.2.0"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        if extra_headers:
            headers.update(extra_headers)
        request = urllib.request.Request(self.base_url + path, headers=headers)
        try:
            effective = self.timeout if timeout is self._DEFAULT_TIMEOUT else timeout
            return urllib.request.urlopen(request, timeout=effective)
        except urllib.error.HTTPError as exc:
            message = exc.reason or f"HTTP {exc.code}"
            try:
                payload = json.loads(exc.read().decode("utf-8"))
                if isinstance(payload, dict) and payload.get("error"):
                    message = str(payload["error"])
            except Exception:
                pass
            if exc.code == 404:
                raise NotFoundError(message, status=404) from exc
            raise NewsPulseError(message, status=exc.code) from exc
        except urllib.error.URLError as exc:
            raise NewsPulseError(f"cannot reach newspulsed at {self.base_url}: {exc.reason}") from exc

    def _get_json(self, path: str) -> Any:
        with self._request(path) as resp:
            return json.loads(resp.read().decode("utf-8"))

    # -- API -----------------------------------------------------------
    def health(self) -> bool:
        """Return True when ``GET /healthz`` answers ok."""
        payload = self._get_json("/healthz")
        return isinstance(payload, dict) and payload.get("status") == "ok"

    def list_signals(
        self,
        *,
        sector: Optional[str] = None,
        source_type: Optional[str] = None,
        company: Optional[str] = None,
        source: Optional[str] = None,
        tag: Optional[str] = None,
        since: "Optional[datetime | str]" = None,
        until: "Optional[datetime | str]" = None,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
    ) -> SignalPage:
        """List signals newest-first. All filters are factual selectors.
        Follow ``next_cursor`` to paginate."""
        params: dict[str, str] = {}
        if sector:
            params["sector"] = sector
        if source_type:
            params["source_type"] = source_type
        if company:
            params["company"] = company
        if source:
            params["source"] = source
        if tag:
            params["tag"] = tag
        if since is not None:
            params["since"] = _format_since(since)
        if until is not None:
            params["until"] = _format_since(until)
        if limit is not None:
            params["limit"] = str(limit)
        if cursor:
            params["cursor"] = cursor
        path = "/v1/signals"
        if params:
            path += "?" + urllib.parse.urlencode(params)
        payload = self._get_json(path)
        return SignalPage(
            items=tuple(Signal.from_dict(item) for item in payload.get("items", [])),
            next_cursor=str(payload.get("next_cursor") or ""),
        )

    def get_signal(self, signal_id: str) -> Signal:
        """Fetch one signal by ID; raises NotFoundError when absent."""
        payload = self._get_json("/v1/signals/" + urllib.parse.quote(signal_id, safe=""))
        return Signal.from_dict(payload)

    def stream_signals(
        self,
        *,
        last_event_id: Optional[str] = None,
        auto_reconnect: bool = True,
        max_retries: Optional[int] = None,
    ) -> Iterator[Signal]:
        """Yield signals from the SSE stream as they are created.

        Automatic recovery (default): if the connection drops — server
        restart, slow-subscriber disconnect, network error — the client
        reconnects with exponential backoff (1s doubling to 30s) and
        resumes from the last received signal ID, so missed signals are
        replayed and none are duplicated or silently lost. Auth errors
        (401/403) are not retried. Set ``auto_reconnect=False`` for a
        single connection, or ``max_retries`` to bound recovery.
        """
        last_id = last_event_id
        failures = 0
        while True:
            try:
                for signal in self._stream_once(last_id):
                    failures = 0
                    last_id = signal.id
                    yield signal
            except NewsPulseError as exc:
                if exc.status in (401, 403) or not auto_reconnect:
                    raise
                failures += 1
                if max_retries is not None and failures > max_retries:
                    raise
                time.sleep(min(30.0, 2.0 ** min(failures - 1, 5)))
                continue
            except (OSError, http.client.HTTPException):
                if not auto_reconnect:
                    raise
                failures += 1
                if max_retries is not None and failures > max_retries:
                    raise
                time.sleep(min(30.0, 2.0 ** min(failures - 1, 5)))
                continue
            # Clean EOF: server closed the stream (shutdown or
            # slow-subscriber resync). Reconnect and replay.
            if not auto_reconnect:
                return
            failures += 1
            if max_retries is not None and failures > max_retries:
                return
            time.sleep(min(30.0, 2.0 ** min(failures - 1, 5)))

    def _stream_once(self, last_event_id: Optional[str]) -> Iterator[Signal]:
        headers = {}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        resp = self._request(
            "/v1/signals/stream",
            accept="text/event-stream",
            extra_headers=headers,
            timeout=None,  # long-lived; server heartbeats every 15s
        )
        data_lines: list[str] = []
        try:
            for raw_line in resp:
                line = raw_line.decode("utf-8").rstrip("\r\n")
                if line == "":
                    if data_lines:
                        payload = json.loads("\n".join(data_lines))
                        data_lines = []
                        yield Signal.from_dict(payload)
                elif line.startswith(":"):
                    continue  # heartbeat comment
                elif line.startswith("data:"):
                    data_lines.append(line[len("data:"):].lstrip(" "))
                # id: / event: lines need no action; the ID is in the JSON.
        finally:
            resp.close()


class AsyncNewsPulseClient:
    """Async wrapper around :class:`NewsPulseClient` (stdlib only).

    REST calls run in a worker thread; the stream bridges a blocking
    iterator into an async generator through a queue.
    """

    def __init__(
        self,
        base_url: str = "http://localhost:8080",
        *,
        api_key: Optional[str] = None,
        timeout: float = 10.0,
    ) -> None:
        self._sync = NewsPulseClient(base_url, api_key=api_key, timeout=timeout)

    async def health(self) -> bool:
        return await asyncio.to_thread(self._sync.health)

    async def list_signals(self, **kwargs: Any) -> SignalPage:
        return await asyncio.to_thread(lambda: self._sync.list_signals(**kwargs))

    async def get_signal(self, signal_id: str) -> Signal:
        return await asyncio.to_thread(self._sync.get_signal, signal_id)

    async def stream_signals(
        self, *, last_event_id: Optional[str] = None, auto_reconnect: bool = True
    ) -> AsyncIterator[Signal]:
        """Async-iterate live signals; see NewsPulseClient.stream_signals."""
        events: "queue.Queue[object]" = queue.Queue(maxsize=64)
        stop = threading.Event()
        sentinel = object()

        def produce() -> None:
            try:
                for signal in self._sync.stream_signals(last_event_id=last_event_id, auto_reconnect=auto_reconnect):
                    if stop.is_set():
                        break
                    events.put(signal)
            except BaseException as exc:  # surfaced to the consumer below
                events.put(exc)
            finally:
                events.put(sentinel)

        thread = threading.Thread(target=produce, daemon=True, name="newspulse-stream")
        thread.start()
        try:
            while True:
                item = await asyncio.to_thread(events.get)
                if item is sentinel:
                    return
                if isinstance(item, BaseException):
                    raise item
                yield item  # type: ignore[misc]
        finally:
            stop.set()
