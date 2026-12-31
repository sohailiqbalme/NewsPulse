package newspulse

// Regression tests for the 2026-12-31 audit of commit 20e3bea.
// Each test names the finding it pins.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// S04: concurrent publish + unsubscribe must never panic (send on closed
// channel) and must be race-clean.
func TestSubscriberConcurrentDisconnectNoCrash(t *testing.T) {
	engine := NewEngine(WithStore(NewMemoryStore()))
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		_, unsubscribe := engine.Subscribe(1)
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				engine.publish(Signal{ID: "sig_x", Headline: "h"})
			}
		}()
		go func() {
			defer wg.Done()
			unsubscribe()
		}()
	}
	wg.Wait()
}

// F01: the same undated article fetched twice is one record.
func TestUndatedArticleDedupesAcrossPolls(t *testing.T) {
	ctx := context.Background()
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	src := &fakeSource{name: "wire", enabled: true, items: []RawItem{
		rawItem("Undated story", "https://example.com/undated", time.Time{}),
	}}
	_ = published
	store := NewMemoryStore()
	engine := NewEngine(WithSources(src), WithStore(store))
	// Simulate two polls at different fetch times.
	src.items[0].FetchedAt = published
	if n, err := engine.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("first poll n=%d err=%v", n, err)
	}
	src.items[0].FetchedAt = published.Add(2 * time.Hour)
	if n, err := engine.RunOnce(ctx); err != nil || n != 0 {
		t.Fatalf("second poll n=%d err=%v, want deduped", n, err)
	}
	page, _, _ := store.List(ctx, Filter{})
	if len(page) != 1 {
		t.Fatalf("stored %d records for one undated article", len(page))
	}
}

// S06: private/loopback/metadata feed destinations are refused by
// default; explicit opt-in allows local dev feeds.
func TestFeedDestinationGuard(t *testing.T) {
	for _, raw := range []string{
		"http://127.0.0.1:8080/feed",
		"http://10.0.0.5/feed",
		"http://192.168.1.1/feed",
		"http://169.254.169.254/latest/meta-data/",
		"file:///etc/passwd",
		"gopher://example.com/feed",
	} {
		if _, err := NewRSSSource(SourceConfig{Name: "x", URL: raw}); err == nil {
			t.Errorf("feed %s accepted, want SSRF guard refusal", raw)
		}
	}
	if _, err := NewRSSSource(SourceConfig{
		Name: "local", URL: "http://127.0.0.1:8080/feed", AllowPrivate: true,
	}); err != nil {
		t.Errorf("allow_private local feed refused: %v", err)
	}
}

// S06: redirects are capped and re-validated.
func TestFeedRedirectToPrivateBlocked(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer server.Close()
	src, err := NewRSSSource(SourceConfig{
		Name: "redir", URL: server.URL, AllowPrivate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Even with private allowed for the origin, the guarded client used
	// in production (allowPrivate=false) must refuse the redirect target.
	src.client = guardedClient(false, 5*time.Second)
	src.allowPrivate = false
	if _, err := src.Fetch(context.Background()); err == nil {
		t.Fatal("redirect to metadata address was followed")
	}
}

// S07: credentials never appear in redacted URLs or errors.
func TestRedactURLStripsCredentials(t *testing.T) {
	got := RedactURL("https://user:secretpass@example.com/feed?x=1")
	if strings.Contains(got, "secretpass") || strings.Contains(got, "user:") {
		t.Fatalf("credentials leaked: %s", got)
	}
	err := (&HTTPStatusError{StatusCode: 403, URL: RedactURL("https://u:p@example.com/f")}).Error()
	if strings.Contains(err, ":p@") {
		t.Fatalf("credentials in error: %s", err)
	}
}

// S09: dangerous article URL schemes are never stored.
func TestArticleURLSchemeValidation(t *testing.T) {
	feed := `<?xml version="1.0"?><rss version="2.0"><channel><title>t</title>` +
		`<item><title>Bad link story</title><link>javascript:alert(1)</link></item>` +
		`<item><title>Good story</title><link>https://example.com/good</link></item>` +
		`</channel></rss>`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(feed))
	}))
	defer server.Close()
	src, err := NewRSSSource(SourceConfig{Name: "x", URL: server.URL, AllowPrivate: true})
	if err != nil {
		t.Fatal(err)
	}
	items, err := src.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Headline != "Good story" {
		t.Fatalf("items = %+v, want only the https article", items)
	}
}

// F03: cursor validation is exported and strict.
func TestValidateCursor(t *testing.T) {
	if err := ValidateCursor(""); err != nil {
		t.Fatal(err)
	}
	if err := ValidateCursor("!!bad!!"); err == nil {
		t.Fatal("invalid cursor accepted")
	}
	sig := makeSignal("x", time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC))
	if err := ValidateCursor(encodeCursor(sig)); err != nil {
		t.Fatal(err)
	}
}

// Retention prune works on both stores.
func TestStorePrune(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		ctx := context.Background()
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		old := makeSignal("old", base)
		fresh := makeSignal("fresh", base.Add(48*time.Hour))
		for _, sig := range []Signal{old, fresh} {
			if _, err := store.Upsert(ctx, sig); err != nil {
				t.Fatal(err)
			}
		}
		n, err := store.Prune(ctx, base.Add(24*time.Hour))
		if err != nil || n != 1 {
			t.Fatalf("prune n=%d err=%v", n, err)
		}
		page, _, _ := store.List(ctx, Filter{})
		if len(page) != 1 || page[0].ID != fresh.ID {
			t.Fatalf("after prune: %+v", page)
		}
	})
}
