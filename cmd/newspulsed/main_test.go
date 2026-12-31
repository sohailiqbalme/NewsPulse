package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sohailiqbalme/NewsPulse/pkg/newspulse"
)

type fakeSource struct {
	items []newspulse.RawItem
}

func (f *fakeSource) Name() string { return "wire_rss" }
func (f *fakeSource) Fetch(context.Context) ([]newspulse.RawItem, error) {
	return f.items, nil
}

func testServer(t *testing.T, apiKey string, sources ...newspulse.Source) (*httptest.Server, newspulse.Store, *newspulse.Engine) {
	t.Helper()
	store := newspulse.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := newspulse.NewEngine(
		newspulse.WithSources(sources...),
		newspulse.WithStore(store),
		newspulse.WithLogger(logger),
	)
	srv := httptest.NewServer(newHandler(&server{
		store: store, engine: engine, apiKey: apiKey, logger: logger,
	}))
	t.Cleanup(srv.Close)
	return srv, store, engine
}

func seedSignal(t *testing.T, store newspulse.Store, headline string, published time.Time, entities ...newspulse.Entity) newspulse.Signal {
	t.Helper()
	sig := newspulse.Signal{
		Source: "dawn_business", SourceType: newspulse.SourceTypeNews,
		SourceHomepage: "https://www.dawn.com/business",
		Headline:       headline, Summary: "summary",
		PublishedAt: published, FetchedAt: published.Add(time.Minute),
		URL:  "https://example.com/" + headline[:4] + published.Format("1504"),
		Tags: []string{"layoffs"}, Entities: entities,
	}
	newspulse.EnsureIdentity(&sig)
	if _, err := store.Upsert(context.Background(), sig); err != nil {
		t.Fatal(err)
	}
	return sig
}

func TestAPIListGetAuthAndETag(t *testing.T) {
	srv, store, _ := testServer(t, "test-key")
	base := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	power := seedSignal(t, store, "Systems Limited lays off employees", base,
		newspulse.Entity{Kind: "company", Name: "Systems Limited", Ticker: "SYS", Sector: newspulse.SectorIT})
	seedSignal(t, store, "OGDC announces gas discovery", base.Add(time.Hour),
		newspulse.Entity{Kind: "company", Name: "Oil and Gas Development Company", Ticker: "OGDC", Sector: newspulse.SectorOilGas})

	// Health is open; /v1/* requires the key.
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz = %v, %v", resp, err)
	}
	resp.Body.Close()
	resp, err = http.Get(srv.URL + "/v1/signals")
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthorized list = %v, %v", resp.StatusCode, err)
	}
	resp.Body.Close()

	client := newspulse.NewClient(srv.URL, newspulse.WithAPIKey("test-key"))
	ctx := context.Background()
	if err := client.Health(ctx); err != nil {
		t.Fatal(err)
	}
	page, err := client.ListSignals(ctx, newspulse.Filter{Company: "SYS"})
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != power.ID {
		t.Fatalf("filtered list = %+v, %v", page, err)
	}

	got, err := client.GetSignal(ctx, power.ID)
	if err != nil || got.Headline != power.Headline {
		t.Fatalf("get = %+v, %v", got, err)
	}
	if _, err := client.GetSignal(ctx, "sig_missing"); err == nil {
		t.Fatal("missing signal did not error")
	}

	// ETag round-trip: second request with If-None-Match is a 304.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/signals", nil)
	req.Header.Set("X-API-Key", "test-key")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	etag := resp.Header.Get("ETag")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if etag == "" || resp.Header.Get("Cache-Control") == "" {
		t.Fatalf("missing ETag/Cache-Control: %v", resp.Header)
	}
	var envelope struct {
		Items []newspulse.Signal `json:"items"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil || len(envelope.Items) != 2 {
		t.Fatalf("envelope items = %d, err=%v body=%s", len(envelope.Items), err, body)
	}
	req.Header.Set("If-None-Match", etag)
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusNotModified {
		t.Fatalf("conditional GET = %v, %v", resp.StatusCode, err)
	}
	resp.Body.Close()

	// Bad query values are 400s, not 500s.
	for _, path := range []string{
		"/v1/signals?since=yesterday",
		"/v1/signals?limit=-1",
	} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		req.Header.Set("X-API-Key", "test-key")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s = %v, %v; want 400", path, resp.StatusCode, err)
		}
		resp.Body.Close()
	}
}

func TestSSEStreamReplayThenLive(t *testing.T) {
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	liveSource := &fakeSource{items: []newspulse.RawItem{{
		Source: "wire_rss", Headline: "IMF approves tranche release",
		Summary: "Program on track", URL: "https://example.com/imf",
		PublishedAt: published.Add(2 * time.Hour), FetchedAt: published.Add(2 * time.Hour),
	}}}
	srv, store, engine := testServer(t, "", liveSource)
	first := seedSignal(t, store, "SBP cuts policy rate", published)
	second := seedSignal(t, store, "Brent crude rises", published.Add(time.Hour),
		newspulse.Entity{Kind: "company", Name: "Oil and Gas Development Company", Ticker: "OGDC", Sector: newspulse.SectorOilGas})

	client := newspulse.NewClient(srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	received := make(chan newspulse.Signal, 4)
	streamErr := make(chan error, 1)
	go func() {
		streamErr <- client.Stream(ctx, first.ID, func(sig newspulse.Signal) error {
			received <- sig
			return nil
		})
	}()

	// Replay: only the signal after Last-Event-ID.
	select {
	case sig := <-received:
		if sig.ID != second.ID {
			t.Fatalf("replay got %s, want %s", sig.ID, second.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SSE replay")
	}

	// Live: a fresh poll publishes signal.created to the open stream.
	if _, err := engine.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case sig := <-received:
		if sig.Headline != "IMF approves tranche release" {
			t.Fatalf("live event = %+v", sig)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for live SSE event")
	}
	cancel()
	select {
	case <-streamErr:
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not stop after cancel")
	}
}

func TestLoadConfigFromEnvFeeds(t *testing.T) {
	t.Setenv("NEWSPULSE_CONFIG", "")
	t.Setenv("NEWSPULSE_FEEDS", "brecorder_rss|https://example.com/feed, dawn_rss|https://example.com/dawn")
	t.Setenv("NEWSPULSE_API_KEY", "k")
	t.Setenv("NEWSPULSE_RESPECT_ROBOTS", "false")
	cfg, err := loadConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Sources) != 2 || cfg.Sources[0].Name != "brecorder_rss" || !cfg.Sources[0].Enabled {
		t.Fatalf("sources = %+v", cfg.Sources)
	}
	if cfg.APIKey != "k" || cfg.RespectRobots {
		t.Fatalf("cfg = %+v", cfg)
	}
}

func TestLoadConfigFromYAMLFileAndBuildSources(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := `
addr: ":9090"
db_path: "data.db"
poll_interval_seconds: 120
respect_robots: false
sources:
  - name: brecorder_rss
    url: https://example.com/feed
  - name: psx_dps
    url: https://example.com/dps
    kind: psx_dps
    enabled: false
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEWSPULSE_FEEDS", "")
	t.Setenv("NEWSPULSE_SOURCES_JSON", "")
	cfg, err := loadConfig([]string{"-config", path})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":9090" || cfg.PollInterval != 2*time.Minute || cfg.RespectRobots {
		t.Fatalf("cfg = %+v", cfg)
	}
	if len(cfg.Sources) != 2 || !cfg.Sources[0].Enabled || cfg.Sources[1].Enabled {
		t.Fatalf("enabled defaults wrong: %+v", cfg.Sources)
	}
	// The PSX DPS adapter kind is opt-in and not built in: skipped, while
	// the RSS source is built.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sources := buildSources(cfg, logger)
	if len(sources) != 1 || sources[0].Name() != "brecorder_rss" {
		t.Fatalf("built sources = %v", sources)
	}
}

// Audit regression tests (2026-12-31, commit 20e3bea).

// S01: authenticated responses are private-cache only; unauthenticated
// local responses may be public.
func TestAuthenticatedCacheIsPrivate(t *testing.T) {
	srv, store, _ := testServer(t, "test-key")
	seedSignal(t, store, "Systems Limited lays off employees",
		time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC))
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/signals", nil)
	req.Header.Set("X-API-Key", "test-key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if cc := resp.Header.Get("Cache-Control"); cc != "private, max-age=30" {
		t.Fatalf("Cache-Control = %q, want private", cc)
	}
}

// F03: invalid cursor is a 400, never a 500.
func TestInvalidCursorIs400(t *testing.T) {
	srv, _, _ := testServer(t, "")
	resp, err := http.Get(srv.URL + "/v1/signals?cursor=!!bad!!")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

// S02: non-loopback bind without an API key is refused.
func TestBindSecurity(t *testing.T) {
	if err := checkBindSecurity(config{Addr: "127.0.0.1:8080"}); err != nil {
		t.Fatalf("loopback refused: %v", err)
	}
	if err := checkBindSecurity(config{Addr: ":8080"}); err == nil {
		t.Fatal("all-interfaces unauthenticated bind accepted")
	}
	if err := checkBindSecurity(config{Addr: "0.0.0.0:8080", APIKey: "k"}); err != nil {
		t.Fatalf("authenticated bind refused: %v", err)
	}
	if err := checkBindSecurity(config{Addr: "0.0.0.0:8080", AllowInsecure: true}); err != nil {
		t.Fatalf("explicit insecure opt-in refused: %v", err)
	}
}

// S03: per-IP rate limiting kicks in.
func TestRateLimiter(t *testing.T) {
	limiter := newRateLimiter()
	allowed := 0
	for i := 0; i < 200; i++ {
		if limiter.allow("203.0.113.7") {
			allowed++
		}
	}
	if allowed > 61 {
		t.Fatalf("allowed %d burst requests, want <= 61", allowed)
	}
	if !limiter.allow("198.51.100.9") {
		t.Fatal("different IP incorrectly limited")
	}
}

// F08: per-source User-Agent wins over the global one.
func TestPerSourceUserAgentWins(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config{
		UserAgent: "global-agent",
		Sources: []newspulse.SourceConfig{{
			Name: "x", URL: "https://example.com/feed", Kind: "rss",
			Enabled: true, UserAgent: "per-source-agent",
		}},
	}
	sources := buildSources(cfg, logger)
	if len(sources) != 1 {
		t.Fatalf("sources = %d", len(sources))
	}
	rss, ok := sources[0].(*newspulse.RSSSource)
	if !ok {
		t.Fatalf("source type %T", sources[0])
	}
	if rss.Config().UserAgent != "per-source-agent" {
		t.Fatalf("config UA = %q", rss.Config().UserAgent)
	}
}

// Re-audit regression tests (R03/R11).

// R11: /readyz reports store + per-source health.
func TestReadyEndpoint(t *testing.T) {
	srv, _, engine := testServer(t, "", &fakeSource{})
	if _, err := engine.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readyz status = %d", resp.StatusCode)
	}
	var body struct {
		Status  string `json:"status"`
		Sources []struct {
			Name          string `json:"name"`
			LastSuccessAt string `json:"last_success_at"`
		} `json:"sources"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Status != "ready" || len(body.Sources) != 1 || body.Sources[0].LastSuccessAt == "" {
		t.Fatalf("readyz body = %+v", body)
	}
}

// R03: X-Forwarded-For is ignored unless trustProxy is set.
func TestClientIPTrustProxy(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/signals", nil)
	req.RemoteAddr = "203.0.113.7:1234"
	req.Header.Set("X-Forwarded-For", "198.51.100.9, 10.0.0.1")
	untrusted := &server{}
	if got := untrusted.clientIP(req); got != "203.0.113.7" {
		t.Fatalf("untrusted clientIP = %s, want peer address", got)
	}
	trusted := &server{trustProxy: true}
	if got := trusted.clientIP(req); got != "198.51.100.9" {
		t.Fatalf("trusted clientIP = %s, want XFF first hop", got)
	}
}

// Pre-release: readiness freshness + protected diagnostics.

func TestReadyDiagnosticsProtected(t *testing.T) {
	// With an API key configured, unauthenticated /readyz gets status
	// only — no per-source diagnostics or error detail.
	srv, _, _ := testServer(t, "test-key", &fakeSource{})
	resp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if _, leaked := body["sources"]; leaked {
		t.Fatalf("diagnostics leaked without auth: %v", body)
	}
	if _, leaked := body["freshness"]; leaked {
		t.Fatalf("freshness leaked without auth: %v", body)
	}
	// With the key, detail is available.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/readyz", nil)
	req.Header.Set("X-API-Key", "test-key")
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var body2 map[string]any
	if err := json.NewDecoder(resp2.Body).Decode(&body2); err != nil {
		t.Fatal(err)
	}
	if _, ok := body2["sources"]; !ok {
		t.Fatalf("authenticated readyz missing sources: %v", body2)
	}
}
