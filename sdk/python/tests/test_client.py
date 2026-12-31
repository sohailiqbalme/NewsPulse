"""Offline tests for the Python SDK against a fixture HTTP server.

Run: PYTHONPATH=src python3 -m unittest discover -s tests -v
"""

import asyncio
import json
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from newspulse import (
    AsyncNewsPulseClient,
    NotFoundError,
    NewsPulseClient,
    NewsPulseError,
)

SIGNAL = {
    "id": "sig_9f1a2b3c4d5e6f708192a3b4",
    "source": "dawn_business",
    "source_type": "news",
    "source_homepage": "https://www.dawn.com/business",
    "headline": "Systems Limited lays off employees amid restructuring",
    "summary": "Short normalized excerpt",
    "published_at": "2026-12-31T04:15:00Z",
    "fetched_at": "2026-12-31T04:16:00Z",
    "url": "https://example.com/article",
    "content_hash": "sha256:" + "9f1a2b3c" * 8,
    "tags": ["company:sys", "layoffs", "restructuring"],
    "entities": [
        {"kind": "company", "name": "Systems Limited", "ticker": "SYS", "sector": "IT"}
    ],
    "categories": ["Business"],
}
SIGNAL2 = dict(SIGNAL, id="sig_aaaaaaaaaaaaaaaaaaaaaaaa", headline="Brent crude rises")


class FixtureHandler(BaseHTTPRequestHandler):
    last_query = ""
    last_headers = {}

    def log_message(self, *args):  # keep test output clean
        pass

    def _json(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        FixtureHandler.last_query = parsed.query
        FixtureHandler.last_headers = dict(self.headers)
        if self.headers.get("X-API-Key") != "test-key" and parsed.path.startswith("/v1/"):
            self._json(401, {"error": "missing or invalid X-API-Key"})
            return
        if parsed.path == "/healthz":
            self._json(200, {"status": "ok"})
        elif parsed.path == "/v1/signals":
            self._json(200, {"items": [SIGNAL], "next_cursor": "cursor-2"})
        elif parsed.path == "/v1/signals/stream":
            body = (
                ": heartbeat\n\n"
                f"id: {SIGNAL2['id']}\n"
                "event: signal.created\n"
                f"data: {json.dumps(SIGNAL2)}\n\n"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif parsed.path == f"/v1/signals/{SIGNAL['id']}":
            self._json(200, SIGNAL)
        else:
            self._json(404, {"error": "signal not found"})


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), FixtureHandler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base_url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        self.client = NewsPulseClient(self.base_url, api_key="test-key")

    def test_health_and_list(self):
        self.assertTrue(self.client.health())
        page = self.client.list_signals(company="SYS", limit=5)
        self.assertEqual(page.next_cursor, "cursor-2")
        self.assertEqual(len(page.items), 1)
        signal = page.items[0]
        self.assertEqual(signal.headline, SIGNAL["headline"])
        self.assertEqual(signal.entities[0].ticker, "SYS")
        self.assertIn("layoffs", signal.tags)
        self.assertEqual(signal.published_at.year, 2026)
        query = urllib.parse.parse_qs(FixtureHandler.last_query)
        self.assertEqual(query["company"], ["SYS"])
        self.assertEqual(FixtureHandler.last_headers.get("X-Api-Key"), "test-key")

    def test_get_and_not_found(self):
        signal = self.client.get_signal(SIGNAL["id"])
        self.assertEqual(signal.id, SIGNAL["id"])
        self.assertEqual(signal.to_dict()["published_at"], "2026-12-31T04:15:00Z")
        with self.assertRaises(NotFoundError):
            self.client.get_signal("sig_missing")

    def test_auth_error(self):
        client = NewsPulseClient(self.base_url)  # no key
        with self.assertRaises(NewsPulseError) as ctx:
            client.list_signals()
        self.assertEqual(ctx.exception.status, 401)

    def test_stream_replay(self):
        events = list(self.client.stream_signals(last_event_id=SIGNAL["id"], auto_reconnect=False))
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].id, SIGNAL2["id"])
        self.assertEqual(FixtureHandler.last_headers.get("Last-Event-Id"), SIGNAL["id"])

    def test_stream_has_no_socket_timeout(self):
        # F02 regression: stream must not inherit the 10s request timeout;
        # heartbeats arrive every 15s, so a socket timeout kills idle
        # streams. timeout=None must reach urlopen as None.
        import io
        from unittest.mock import patch

        captured = {}

        def fake_urlopen(request, timeout=None):
            captured["timeout"] = timeout
            return io.BytesIO(b"")

        client = NewsPulseClient(self.base_url, api_key="<redacted>", timeout=10.0)
        with patch("urllib.request.urlopen", fake_urlopen):
            list(client.stream_signals(auto_reconnect=False))
        self.assertIsNone(captured["timeout"])

    def test_stream_auto_reconnect_recovers(self):
        # First connection drops immediately; client must reconnect with
        # Last-Event-ID and deliver the replayed signal.
        import io
        from unittest.mock import patch

        body = (
            f"id: {SIGNAL2['id']}\n"
            "event: signal.created\n"
            f"data: {json.dumps(SIGNAL2)}\n\n"
        ).encode()
        calls = []

        def flaky_urlopen(request, timeout=None):
            calls.append(dict(request.headers))
            if len(calls) == 1:
                raise ConnectionResetError("dropped")
            return io.BytesIO(body)

        client = NewsPulseClient(self.base_url, api_key="<redacted>")
        with patch("urllib.request.urlopen", flaky_urlopen), patch(
            "newspulse.client.time.sleep", lambda *_: None
        ):
            events = []
            for signal in client.stream_signals(last_event_id=SIGNAL["id"], max_retries=2):
                events.append(signal)
                break
        self.assertEqual([e.id for e in events], [SIGNAL2["id"]])
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1].get("Last-event-id"), SIGNAL["id"])

    def test_backoff_never_overflows(self):
        # F23: 2.0 ** (failures - 1) overflowed at failure 1025.
        delays = []
        client = NewsPulseClient(self.base_url, api_key="<redacted>")

        def always_fail(request, timeout=None):
            raise ConnectionResetError("dropped")

        from unittest.mock import patch

        with patch("urllib.request.urlopen", always_fail), patch(
            "newspulse.client.time.sleep", delays.append
        ):
            with self.assertRaises(ConnectionResetError):
                list(client.stream_signals(max_retries=2000))
        self.assertTrue(delays)
        self.assertLessEqual(max(delays), 30.0)

    def test_async_client(self):
        async def run():
            client = AsyncNewsPulseClient(self.base_url, api_key="test-key")
            page = await client.list_signals(sector="POWER_IPP")
            self.assertEqual(page.items[0].id, SIGNAL["id"])
            streamed = [s async for s in client.stream_signals(last_event_id=SIGNAL["id"], auto_reconnect=False)]
            self.assertEqual(streamed[0].id, SIGNAL2["id"])

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
