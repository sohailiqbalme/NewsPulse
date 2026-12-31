package newspulse

// Regression tests for the 2026-12-31 re-audit of commit b4ecb9d (R01-R15).

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// R01: sensitive query values never survive redaction, in URLs or in
// wrapped transport errors; robots rejection is redacted too.
func TestRedactionCoversQuerySecrets(t *testing.T) {
	raw := "https://user:pw123@example.com/feed?token=synthetic-secret&api_key=abc123&topic=business"
	redacted := RedactURL(raw)
	for _, secret := range []string{"synthetic-secret", "abc123", "pw123"} {
		if strings.Contains(redacted, secret) {
			t.Fatalf("secret %q leaked in %s", secret, redacted)
		}
	}
	if !strings.Contains(redacted, "topic=business") {
		t.Fatalf("non-sensitive param lost: %s", redacted)
	}
	wrapped := sanitizeErr(errors.New("Get \""+raw+"\": dial tcp: i/o timeout"), raw)
	if strings.Contains(wrapped.Error(), "synthetic-secret") {
		t.Fatalf("secret leaked in wrapped error: %v", wrapped)
	}
}

// R01/R02: robots checker refuses private hosts by default and redacts.
func TestRobotsCheckerGuardAndRedaction(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("User-agent: *\nDisallow: /\n"))
	}))
	defer server.Close()
	// Default policy: loopback robots host is unreachable -> allowed per
	// convention, but crucially the guarded client never connects.
	guarded := DefaultRobotsChecker(nil, "")
	if err := guarded(context.Background(), server.URL+"/feed?token=synthetic-secret"); err != nil {
		t.Fatalf("guarded robots check should fail open, got %v", err)
	}
	// Local-dev policy: disallow enforced, token redacted from the error.
	local := DefaultRobotsCheckerFor(true, "")
	err := local(context.Background(), server.URL+"/feed?token=synthetic-secret")
	if !errors.Is(err, ErrRobotsDisallowed) {
		t.Fatalf("err = %v, want ErrRobotsDisallowed", err)
	}
	if strings.Contains(err.Error(), "synthetic-secret") {
		t.Fatalf("token leaked in robots error: %v", err)
	}
}

// R06: deadline scheduler polls at the configured interval without
// skipping a cycle (10s interval -> polls at 0,10,20 not 0,10,30).
func TestSchedulerNoSkippedCycle(t *testing.T) {
	src := &fakeSource{name: "wire", enabled: true}
	engine := NewEngine(
		WithSources(src),
		WithStore(NewMemoryStore()),
		WithPollInterval(50*time.Millisecond),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 330*time.Millisecond)
	defer cancel()
	_ = engine.Run(ctx)
	// Polls at ~0,50,100,150,200,250,300ms => at least 6.
	if got := src.calls.Load(); got < 6 {
		t.Fatalf("polls = %d in 330ms at 50ms interval, want >= 6 (skipped cycle)", got)
	}
}

// R07: a slow subscriber is disconnected (channel closed) so it can
// resync via replay, instead of silently losing events.
func TestSlowSubscriberDisconnected(t *testing.T) {
	engine := NewEngine(WithStore(NewMemoryStore()))
	ch, unsubscribe := engine.Subscribe(1)
	defer unsubscribe()
	engine.publish(Signal{ID: "sig_1"}) // fills buffer
	engine.publish(Signal{ID: "sig_2"}) // lagged -> disconnect
	// Drain: first the buffered signal, then closure.
	first, open := <-ch
	if !open || first.ID != "sig_1" {
		t.Fatalf("first = %v open=%v", first.ID, open)
	}
	if _, open := <-ch; open {
		t.Fatal("slow subscriber channel not closed for resync")
	}
}

// R13/R14/R15: estimated flag, multi-publisher provenance, tombstones.
func TestEstimatedProvenanceAndTombstone(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		ctx := context.Background()
		base := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
		undated := RawItem{
			Source: "dawn_business", SourceType: "news",
			Headline: "Same story", URL: "https://example.com/story",
			FetchedAt: base,
		}.Signal()
		if !undated.PublishedAtEstimated {
			t.Fatal("undated signal missing published_at_estimated")
		}
		if inserted, err := store.Upsert(ctx, undated); err != nil || !inserted {
			t.Fatalf("insert = %v err=%v", inserted, err)
		}
		// Same article via another publisher: provenance preserved.
		other := undated
		other.Source = "tribune_business"
		other.URL = "https://example.com/story?utm_source=x"
		other.FetchedAt = base.Add(time.Hour)
		if inserted, _ := store.Upsert(ctx, other); inserted {
			t.Fatal("cross-feed duplicate inserted as new")
		}
		got, err := store.Get(ctx, undated.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.AlsoSeenIn) != 1 || got.AlsoSeenIn[0].Source != "tribune_business" {
			t.Fatalf("also_seen_in = %+v", got.AlsoSeenIn)
		}
		if !got.PublishedAtEstimated {
			t.Fatal("estimated flag lost in store round-trip")
		}
		// Retention prune, then the same article must not reprocess.
		if n, err := store.Prune(ctx, base.Add(24*time.Hour)); err != nil || n != 1 {
			t.Fatalf("prune n=%d err=%v", n, err)
		}
		if inserted, _ := store.Upsert(ctx, undated); inserted {
			t.Fatal("pruned article reprocessed as new (no tombstone)")
		}
		if has, _ := store.Has(ctx, undated.ContentHash); !has {
			t.Fatal("tombstone not visible to Has")
		}
	})
}

// Freshness: a source with no success past grace is stale and the
// engine reports not-ready; a fresh success flips it back.
func TestFreshnessStaleAndReady(t *testing.T) {
	src := &fakeSource{name: "wire", enabled: true, err: errors.New("boom")}
	engine := NewEngine(
		WithSources(src), WithStore(NewMemoryStore()),
		WithPollInterval(10*time.Millisecond),
	)
	engine.startedAt = time.Now().Add(-time.Hour)
	engine.trackHealth("wire", errors.New("boom"))
	f := engine.Freshness()
	if f.Ready || f.StaleSources != 1 {
		t.Fatalf("freshness = %+v, want not ready + 1 stale", f)
	}
	engine.trackHealth("wire", nil)
	f = engine.Freshness()
	if !f.Ready || f.FreshSources != 1 {
		t.Fatalf("freshness = %+v, want ready + 1 fresh", f)
	}
}

// Historical uncertainty: pre-flag rows with published_at = fetched_at
// are backfilled as estimated on open.
func TestHistoricalEstimatedBackfill(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/legacy.db"
	store, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 30, 4, 15, 0, 0, time.UTC)
	legacy := makeSignal("legacy undated", base)
	legacy.FetchedAt = base // undated fallback shape
	if _, err := store.Upsert(context.Background(), legacy); err != nil {
		t.Fatal(err)
	}
	// Simulate a pre-flag row.
	if _, err := store.db.Exec(
		`UPDATE signals SET published_at_estimated = 0 WHERE id = ?`, legacy.ID); err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
	reopened, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Get(context.Background(), legacy.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.PublishedAtEstimated {
		t.Fatal("historical undated row not backfilled as estimated")
	}
}

// F22: sources that never succeeded are initializing, never fresh, and
// the engine is not ready during startup.
func TestInitializingSourcesAreNotFresh(t *testing.T) {
	src := &fakeSource{name: "wire", enabled: true, err: errors.New("proxy blocked")}
	engine := NewEngine(
		WithSources(src), WithStore(NewMemoryStore()),
		WithPollInterval(30*time.Minute),
	)
	engine.trackHealth("wire", errors.New("proxy blocked"))
	f := engine.Freshness()
	if f.Ready || f.FreshSources != 0 || f.Initializing != 1 || f.StaleSources != 0 {
		t.Fatalf("freshness = %+v, want initializing=1 fresh=0 ready=false", f)
	}
	health := engine.Health()
	if !health[0].Initializing || health[0].Stale {
		t.Fatalf("health = %+v, want initializing", health[0])
	}
}
