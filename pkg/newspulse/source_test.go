package newspulse

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const rssFixture = `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
<title>Business Wire</title><link>https://example.com</link>
<item>
  <title>SBP cuts policy rate by 100 basis points</title>
  <link>https://example.com/sbp-rate-cut</link>
  <description>&lt;p&gt;The central bank &lt;b&gt;eased&lt;/b&gt; policy.&lt;/p&gt;</description>
  <pubDate>Thu, 31 Dec 2026 04:15:00 GMT</pubDate>
  <guid>item-1</guid>
</item>
<item>
  <title>Brent crude rises above $85</title>
  <link>https://example.com/brent</link>
  <description>Oil prices climb.</description>
  <pubDate>Thu, 31 Dec 2026 05:15:00 GMT</pubDate>
  <guid>item-2</guid>
</item>
</channel></rss>`

func TestRSSSourceFetchAndConditionalRequest(t *testing.T) {
	var calls atomic.Int32
	var sawUserAgent atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		sawUserAgent.Store(r.Header.Get("User-Agent"))
		if r.Header.Get("If-None-Match") == `"feed-v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"feed-v1"`)
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(rssFixture))
	}))
	defer server.Close()

	src, err := NewRSSSource(SourceConfig{Name: "wire_rss", URL: server.URL + "/feed", Kind: "rss", AllowPrivate: true})
	if err != nil {
		t.Fatal(err)
	}
	items, err := src.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 {
		t.Fatalf("got %d items, want 2", len(items))
	}
	if items[0].Headline != "SBP cuts policy rate by 100 basis points" {
		t.Errorf("headline = %q", items[0].Headline)
	}
	if strings.Contains(items[0].Summary, "<") || !strings.Contains(items[0].Summary, "eased") {
		t.Errorf("summary not stripped: %q", items[0].Summary)
	}
	wantPublished := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	if !items[0].PublishedAt.Equal(wantPublished) {
		t.Errorf("published = %v, want %v", items[0].PublishedAt, wantPublished)
	}
	if ua, _ := sawUserAgent.Load().(string); !strings.Contains(ua, "newspulse") {
		t.Errorf("User-Agent = %q, want identifying newspulse agent", ua)
	}

	// Second fetch sends If-None-Match; 304 means no items, no error.
	items, err = src.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 0 {
		t.Fatalf("304 fetch returned %d items", len(items))
	}
	if calls.Load() != 2 {
		t.Fatalf("server calls = %d, want 2", calls.Load())
	}
}

func TestRSSSourceAtomFeed(t *testing.T) {
	atom := `<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
<title>Macro</title>
<entry><title>IMF approves tranche release</title>
<link href="https://example.com/imf"/><id>urn:1</id>
<updated>2026-12-31T06:00:00Z</updated><summary>Program on track.</summary></entry>
</feed>`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/atom+xml")
		_, _ = w.Write([]byte(atom))
	}))
	defer server.Close()

	src, err := NewRSSSource(SourceConfig{Name: "atom", URL: server.URL, Kind: "rss", AllowPrivate: true})
	if err != nil {
		t.Fatal(err)
	}
	items, err := src.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].URL != "https://example.com/imf" {
		t.Fatalf("atom items = %+v", items)
	}
}

func TestRSSSourceRetries429ThenSucceeds(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte(rssFixture))
	}))
	defer server.Close()

	src, err := NewRSSSource(SourceConfig{Name: "wire", URL: server.URL, Kind: "rss", AllowPrivate: true},
		WithBackoff(time.Millisecond, 5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	items, err := src.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || calls.Load() != 2 {
		t.Fatalf("items=%d calls=%d, want 2/2", len(items), calls.Load())
	}
}

func TestRSSSource403IsBackoffEventNotRetriedInline(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()

	src, err := NewRSSSource(SourceConfig{Name: "blocked", URL: server.URL, Kind: "rss", AllowPrivate: true},
		WithBackoff(time.Millisecond, 5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	_, err = src.Fetch(context.Background())
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusForbidden {
		t.Fatalf("err = %v, want HTTPStatusError 403", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("403 retried inline: calls=%d", calls.Load())
	}
}

func TestRobotsChecker(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/robots.txt", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "User-agent: *\nDisallow: /private/\nAllow: /private/feed\n")
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	checker := DefaultRobotsCheckerFor(true, "") // httptest is loopback
	if err := checker(context.Background(), server.URL+"/feed"); err != nil {
		t.Errorf("public feed blocked: %v", err)
	}
	if err := checker(context.Background(), server.URL+"/private/feed"); err != nil {
		t.Errorf("explicit Allow should win: %v", err)
	}
	err := checker(context.Background(), server.URL+"/private/other")
	if !errors.Is(err, ErrRobotsDisallowed) {
		t.Errorf("err = %v, want ErrRobotsDisallowed", err)
	}
	// Missing robots.txt allows the fetch.
	missing := httptest.NewServer(http.NotFoundHandler())
	defer missing.Close()
	if err := checker(context.Background(), missing.URL+"/feed"); err != nil {
		t.Errorf("missing robots.txt should allow: %v", err)
	}
}

func TestNewRSSSourceValidation(t *testing.T) {
	if _, err := NewRSSSource(SourceConfig{URL: "https://example.com/feed"}); err == nil {
		t.Error("missing name accepted")
	}
	if _, err := NewRSSSource(SourceConfig{Name: "x", URL: "not-a-url", Kind: "rss", AllowPrivate: true}); err == nil {
		t.Error("invalid URL accepted")
	}
}
