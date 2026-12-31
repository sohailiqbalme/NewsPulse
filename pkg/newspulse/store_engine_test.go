package newspulse

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func makeSignal(headline string, published time.Time, entities ...Entity) Signal {
	sig := Signal{
		Source:         "wire_rss",
		SourceType:     SourceTypeNews,
		SourceHomepage: "https://example.com",
		Headline:       headline,
		Summary:        "summary",
		PublishedAt:    published,
		FetchedAt:      published.Add(time.Minute),
		URL:            "https://example.com/" + fmt.Sprintf("%d", published.Unix()),
		Tags:           []string{"monetary_policy"},
		Entities:       entities,
	}
	EnsureIdentity(&sig)
	return sig
}

func eachStore(t *testing.T, fn func(t *testing.T, store Store)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { fn(t, NewMemoryStore()) })
	t.Run("sqlite", func(t *testing.T) {
		store, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		fn(t, store)
	})
}

func TestStoreDedupeFilterPaginateReplay(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		ctx := context.Background()
		base := time.Date(2026, 12, 31, 4, 0, 0, 0, time.UTC)
		sig1 := makeSignal("Systems Limited lays off employees", base,
			Entity{Kind: "company", Name: "Systems Limited", Ticker: "SYS", Sector: SectorIT})
		sig2 := makeSignal("OGDC announces gas discovery", base.Add(time.Hour),
			Entity{Kind: "company", Name: "Oil and Gas Development Company", Ticker: "OGDC", Sector: SectorOilGas})
		sig3 := makeSignal("Cotton prices fall", base.Add(2*time.Hour),
			Entity{Kind: "company", Name: "Interloop", Ticker: "ILP", Sector: SectorTextile})

		for _, sig := range []Signal{sig1, sig2, sig3} {
			inserted, err := store.Upsert(ctx, sig)
			if err != nil || !inserted {
				t.Fatalf("upsert %s: inserted=%v err=%v", sig.ID, inserted, err)
			}
		}
		// Duplicate content_hash is ignored, never re-inserted.
		inserted, err := store.Upsert(ctx, sig1)
		if err != nil || inserted {
			t.Fatalf("duplicate upsert: inserted=%v err=%v", inserted, err)
		}
		if has, _ := store.Has(ctx, sig1.ContentHash); !has {
			t.Fatal("Has returned false for stored signal")
		}

		got, err := store.Get(ctx, sig2.ID)
		if err != nil || got.Headline != sig2.Headline || len(got.Entities) != 1 {
			t.Fatalf("Get = %+v, %v", got, err)
		}
		if _, err := store.Get(ctx, "sig_missing"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get missing err = %v", err)
		}

		page, _, err := store.List(ctx, Filter{Company: "SYS"})
		if err != nil || len(page) != 1 || page[0].ID != sig1.ID {
			t.Fatalf("company filter = %+v, %v", page, err)
		}
		page, _, err = store.List(ctx, Filter{Sector: SectorOilGas})
		if err != nil || len(page) != 1 || page[0].ID != sig2.ID {
			t.Fatalf("sector filter = %+v, %v", page, err)
		}
		page, _, err = store.List(ctx, Filter{Tag: "monetary_policy", SourceType: "news"})
		if err != nil || len(page) != 3 {
			t.Fatalf("tag/source_type filter = %+v, %v", page, err)
		}
		page, _, err = store.List(ctx, Filter{Since: base.Add(90 * time.Minute)})
		if err != nil || len(page) != 1 || page[0].ID != sig3.ID {
			t.Fatalf("since filter = %+v, %v", page, err)
		}

		// Pagination: newest first, cursor walks the rest.
		page, cursor, err := store.List(ctx, Filter{Limit: 2})
		if err != nil || len(page) != 2 || page[0].ID != sig3.ID || cursor == "" {
			t.Fatalf("page1 = %+v cursor=%q err=%v", page, cursor, err)
		}
		page, cursor, err = store.List(ctx, Filter{Limit: 2, Cursor: cursor})
		if err != nil || len(page) != 1 || page[0].ID != sig1.ID || cursor != "" {
			t.Fatalf("page2 = %+v cursor=%q err=%v", page, cursor, err)
		}
		if _, _, err := store.List(ctx, Filter{Cursor: "!!bad!!"}); err == nil {
			t.Fatal("invalid cursor accepted")
		}

		// SSE replay: insertion order after a known ID.
		after, err := store.ListAfter(ctx, sig1.ID, 10)
		if err != nil || len(after) != 2 || after[0].ID != sig2.ID || after[1].ID != sig3.ID {
			t.Fatalf("ListAfter = %+v, %v", after, err)
		}
		if _, err := store.ListAfter(ctx, "sig_unknown", 10); !errors.Is(err, ErrNotFound) {
			t.Fatalf("ListAfter unknown err = %v", err)
		}
	})
}

// fakeSource is a controllable Source for engine tests.
type fakeSource struct {
	name    string
	items   []RawItem
	err     error
	enabled bool
	calls   atomic.Int32
}

func (f *fakeSource) Name() string  { return f.name }
func (f *fakeSource) Enabled() bool { return f.enabled }
func (f *fakeSource) Fetch(context.Context) ([]RawItem, error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return f.items, nil
}

func rawItem(headline, url string, published time.Time) RawItem {
	return RawItem{
		Headline: headline, Summary: "summary", URL: url,
		PublishedAt: published, FetchedAt: published.Add(time.Minute),
	}
}

func TestEngineIngestDedupePublish(t *testing.T) {
	ctx := context.Background()
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	src := &fakeSource{name: "wire_rss", enabled: true, items: []RawItem{
		rawItem("SBP cuts policy rate by 100 basis points", "https://example.com/1", published),
		rawItem("Brent crude oil prices rise", "https://example.com/2", published.Add(time.Hour)),
	}}
	store := NewMemoryStore()
	engine := NewEngine(WithSources(src), WithStore(store))
	events, unsubscribe := engine.Subscribe(8)
	defer unsubscribe()

	inserted, err := engine.RunOnce(ctx)
	if err != nil || inserted != 2 {
		t.Fatalf("RunOnce inserted=%d err=%v", inserted, err)
	}
	if len(events) != 2 {
		t.Fatalf("published %d events, want 2", len(events))
	}
	first := <-events
	if len(first.Tags) == 0 || first.ID == "" || first.ContentHash == "" {
		t.Fatalf("published signal incomplete: %+v", first)
	}
	<-events

	// Re-poll (e.g. after restart with same store): nothing new, no
	// duplicate events.
	inserted, err = engine.RunOnce(ctx)
	if err != nil || inserted != 0 {
		t.Fatalf("second RunOnce inserted=%d err=%v", inserted, err)
	}
	if len(events) != 0 {
		t.Fatalf("duplicate events published: %d", len(events))
	}
}

func TestEngineBackoffAndDisabledSource(t *testing.T) {
	ctx := context.Background()
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	broken := &fakeSource{name: "broken", enabled: true, err: errors.New("HTTP 403")}
	good := &fakeSource{name: "good", enabled: true, items: []RawItem{
		rawItem("IMF approves tranche release", "https://example.com/imf", published),
	}}
	disabled := &fakeSource{name: "psx_dps", enabled: false, items: []RawItem{
		rawItem("Company announcement", "https://example.com/dps", published),
	}}
	engine := NewEngine(
		WithSources(broken, good, disabled),
		WithStore(NewMemoryStore()),
		WithSourceBackoff(time.Minute, time.Hour),
	)

	inserted, err := engine.RunOnce(ctx)
	if err != nil {
		t.Fatalf("one broken source must not fail the poll: %v", err)
	}
	if inserted != 1 {
		t.Fatalf("inserted=%d, want 1", inserted)
	}
	if disabled.calls.Load() != 0 {
		t.Fatal("disabled source was polled")
	}

	// Broken source is in circuit-breaker backoff: not retried next poll.
	if _, err := engine.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if broken.calls.Load() != 1 {
		t.Fatalf("broken source calls=%d, want 1 (backoff)", broken.calls.Load())
	}
}

func TestEngineTaggerFailureStillStoresEvidence(t *testing.T) {
	ctx := context.Background()
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	src := &fakeSource{name: "wire", enabled: true, items: []RawItem{
		rawItem("SBP cuts policy rate", "https://example.com/1", published),
	}}
	store := NewMemoryStore()
	engine := NewEngine(
		WithSources(src),
		WithStore(store),
		WithTagger(TaggerFunc(func(context.Context, Signal) (Tagging, error) {
			return Tagging{}, errors.New("model down")
		})),
	)
	inserted, err := engine.RunOnce(ctx)
	if err != nil || inserted != 1 {
		t.Fatalf("inserted=%d err=%v", inserted, err)
	}
	page, _, err := store.List(ctx, Filter{})
	if err != nil || len(page) != 1 {
		t.Fatalf("stored = %+v, %v", page, err)
	}
	if page[0].Headline == "" || page[0].URL == "" {
		t.Fatalf("evidence lost on tagger failure: %+v", page[0])
	}
}

func TestEngineStoresEverythingWithoutJudgement(t *testing.T) {
	ctx := context.Background()
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	src := &fakeSource{name: "dawn_home", enabled: true, items: []RawItem{
		rawItem("SBP cuts policy rate by 100 basis points", "https://example.com/1", published),
		rawItem("Cricket team wins series against visitors", "https://example.com/2", published),
		rawItem("Reportedly a merger is rumoured, sources say", "https://example.com/3", published),
	}}
	store := NewMemoryStore()
	engine := NewEngine(WithSources(src), WithStore(store))
	inserted, err := engine.RunOnce(ctx)
	if err != nil || inserted != 3 {
		t.Fatalf("inserted=%d err=%v, want every item stored", inserted, err)
	}
	page, _, err := store.List(ctx, Filter{Tag: "rumour"})
	if err != nil || len(page) != 1 {
		t.Fatalf("rumour-tagged page = %+v, %v", page, err)
	}
}
