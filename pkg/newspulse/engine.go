package newspulse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

// Engine orchestrates the pipeline: fetch -> dedupe -> tag -> persist
// -> publish to subscribers. Only newly inserted signals are published, so
// re-fetches and restarts never emit duplicate events.
type Engine struct {
	sources  []Source
	tagger   Tagger
	store    Store
	logger   *slog.Logger
	interval time.Duration

	// Per-source circuit breaker: consecutive failures push the next
	// allowed poll out with jittered exponential backoff.
	backoffBase time.Duration
	backoffMax  time.Duration
	now         func() time.Time
	jitter      func() float64

	mu          sync.Mutex
	failures    map[string]int
	nextAllowed map[string]time.Time
	health      map[string]*SourceHealth
	// subsMu guards subscribers. publish holds the read lock while
	// sending (non-blocking), unsubscribe holds the write lock while
	// closing, so a send can never race a close (S04).
	subsMu      sync.RWMutex
	subscribers map[chan Signal]*sync.Once
	retention   time.Duration
	startedAt   time.Time
}

// SourceHealth is one source's ingestion state for readiness (R11).
type SourceHealth struct {
	Name                string    `json:"name"`
	Enabled             bool      `json:"enabled"`
	IntervalSeconds     int       `json:"interval_seconds"`
	LastPollAt          time.Time `json:"last_poll_at,omitempty"`
	LastSuccessAt       time.Time `json:"last_success_at,omitempty"`
	LastError           string    `json:"last_error,omitempty"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	// Stale: no success within 2x the poll interval (or never, after
	// the startup grace). Freshness, not just liveness.
	Stale bool `json:"stale"`
	// Initializing: never succeeded yet, still inside startup grace.
	// Initializing is NOT fresh (F22).
	Initializing bool `json:"initializing"`
}

// Freshness summarizes ingestion health for readiness decisions.
type Freshness struct {
	StartedAt      time.Time `json:"started_at"`
	EnabledSources int       `json:"enabled_sources"`
	FreshSources   int       `json:"fresh_sources"`
	StaleSources   int       `json:"stale_sources"`
	Initializing   int       `json:"initializing_sources"`
	LastSuccessAt  time.Time `json:"last_success_at,omitempty"`
	// Ready is false when the store-facing ingestion has produced no
	// fresh source after the startup grace period.
	Ready bool `json:"ready"`
}

// Health returns a snapshot of per-source ingestion health.
func (e *Engine) Health() []SourceHealth {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	out := make([]SourceHealth, 0, len(e.sources))
	for _, src := range e.sources {
		interval := sourceInterval(src, e.interval)
		h := SourceHealth{
			Name: src.Name(), Enabled: sourceEnabled(src),
			IntervalSeconds: int(interval.Seconds()),
		}
		if tracked, ok := e.health[src.Name()]; ok {
			h.LastPollAt = tracked.LastPollAt
			h.LastSuccessAt = tracked.LastSuccessAt
			h.LastError = tracked.LastError
			h.ConsecutiveFailures = tracked.ConsecutiveFailures
		}
		if h.Enabled {
			grace := 2 * interval
			switch {
			case h.LastSuccessAt.IsZero():
				// Never succeeded: initializing inside grace, stale
				// after it. Never counted fresh (F22).
				if now.Sub(e.startedAt) > grace {
					h.Stale = true
				} else {
					h.Initializing = true
				}
			default:
				h.Stale = now.Sub(h.LastSuccessAt) > grace
			}
		}
		out = append(out, h)
	}
	return out
}

// Freshness computes the readiness summary from per-source health.
func (e *Engine) Freshness() Freshness {
	f := Freshness{StartedAt: e.startedAt}
	for _, h := range e.Health() {
		if !h.Enabled {
			continue
		}
		f.EnabledSources++
		switch {
		case h.Stale:
			f.StaleSources++
		case h.Initializing:
			f.Initializing++
		default:
			f.FreshSources++
		}
		if h.LastSuccessAt.After(f.LastSuccessAt) {
			f.LastSuccessAt = h.LastSuccessAt
		}
	}
	// Ready only when at least one enabled source has actually
	// succeeded recently. Initializing sources do not make the
	// service ready (F22). With no enabled sources the API serves
	// stored evidence: ready.
	f.Ready = f.EnabledSources == 0 || f.FreshSources > 0
	return f
}

func (e *Engine) trackHealth(name string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.health == nil {
		e.health = map[string]*SourceHealth{}
	}
	h, ok := e.health[name]
	if !ok {
		h = &SourceHealth{Name: name}
		e.health[name] = h
	}
	h.LastPollAt = e.now()
	if err != nil {
		h.LastError = err.Error()
		h.ConsecutiveFailures++
	} else {
		h.LastSuccessAt = e.now()
		h.LastError = ""
		h.ConsecutiveFailures = 0
	}
}

// EngineOption customizes an Engine (functional options).
type EngineOption func(*Engine)

// WithSources adds feed sources to poll.
func WithSources(sources ...Source) EngineOption {
	return func(e *Engine) { e.sources = append(e.sources, sources...) }
}

// WithTagger sets the factual tagger (default RuleTagger).
func WithTagger(t Tagger) EngineOption {
	return func(e *Engine) {
		if t != nil {
			e.tagger = t
		}
	}
}

// WithStore sets the store (default a new MemoryStore).
func WithStore(s Store) EngineOption {
	return func(e *Engine) {
		if s != nil {
			e.store = s
		}
	}
}

// WithLogger sets the structured logger (default slog.Default()).
func WithLogger(l *slog.Logger) EngineOption {
	return func(e *Engine) {
		if l != nil {
			e.logger = l
		}
	}
}

// WithPollInterval sets the default interval used by Run (default 5m).
func WithPollInterval(d time.Duration) EngineOption {
	return func(e *Engine) {
		if d > 0 {
			e.interval = d
		}
	}
}

// WithSourceBackoff sets the per-source circuit-breaker backoff bounds.
// After n consecutive failures a source is skipped until
// base*2^(n-1) (jittered, capped at max) has elapsed.
func WithSourceBackoff(base, max time.Duration) EngineOption {
	return func(e *Engine) {
		if base > 0 {
			e.backoffBase = base
		}
		if max >= base && max > 0 {
			e.backoffMax = max
		}
	}
}

// WithRetention prunes signals published before now-d on each Run cycle.
// Zero (default) keeps everything: evidence is not deleted unless the
// operator explicitly sets a retention window.
func WithRetention(d time.Duration) EngineOption {
	return func(e *Engine) {
		if d > 0 {
			e.retention = d
		}
	}
}

// NewEngine builds an Engine from functional options.
func NewEngine(opts ...EngineOption) *Engine {
	e := &Engine{
		tagger:      RuleTagger{},
		store:       NewMemoryStore(),
		logger:      slog.Default(),
		interval:    5 * time.Minute,
		backoffBase: 30 * time.Second,
		backoffMax:  30 * time.Minute,
		now:         time.Now,
		startedAt:   time.Now(),
		jitter:      rand.Float64,
		failures:    map[string]int{},
		nextAllowed: map[string]time.Time{},
		subscribers: map[chan Signal]*sync.Once{},
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// Store returns the engine's store, for querying alongside polling.
func (e *Engine) Store() Store { return e.store }

// Subscribe registers a live-signal subscriber. The returned function
// unsubscribes and closes the channel. Slow subscribers drop events rather
// than blocking the pipeline; they can recover missed signals through
// Store.ListAfter (the SSE Last-Event-ID mechanism).
func (e *Engine) Subscribe(buffer int) (<-chan Signal, func()) {
	if buffer <= 0 {
		buffer = 64
	}
	ch := make(chan Signal, buffer)
	closeOnce := &sync.Once{}
	e.subsMu.Lock()
	e.subscribers[ch] = closeOnce
	e.subsMu.Unlock()
	unsubscribe := func() {
		e.subsMu.Lock()
		delete(e.subscribers, ch)
		e.subsMu.Unlock()
		// Shared Once with publish's lagged-disconnect: the channel is
		// closed exactly once whichever path fires first.
		closeOnce.Do(func() { close(ch) })
	}
	return ch, unsubscribe
}

func (e *Engine) publish(sig Signal) {
	var lagged []chan Signal
	e.subsMu.RLock()
	for ch := range e.subscribers {
		select {
		case ch <- sig:
		default:
			lagged = append(lagged, ch)
		}
	}
	e.subsMu.RUnlock()
	// A subscriber that cannot keep up is disconnected, never silently
	// dropped (R07): its channel closes, the SSE handler ends, and the
	// client reconnects with Last-Event-ID to replay what it missed.
	for _, ch := range lagged {
		e.subsMu.Lock()
		closeOnce, ok := e.subscribers[ch]
		if ok {
			delete(e.subscribers, ch)
		}
		e.subsMu.Unlock()
		if ok {
			closeOnce.Do(func() { close(ch) })
			e.logger.Warn("newspulse: slow subscriber disconnected for replay resync",
				"signal_id", sig.ID)
		}
	}
}

// sourceEnabled honors an optional Enabled() bool method on the source
// (RSSSource provides one). Sources without it are always polled.
func sourceEnabled(src Source) bool {
	if s, ok := src.(interface{ Enabled() bool }); ok {
		return s.Enabled()
	}
	return true
}

// RunOnce polls every enabled source once, concurrently (bounded), and
// returns how many new signals were inserted. Fast updates need parallel
// fetching: 18 sequential feeds with robots checks would take minutes.
// A failing source is logged and backed off; it does not stop others.
// The returned error is non-nil only when ctx is cancelled or every
// polled source failed.
func (e *Engine) RunOnce(ctx context.Context) (inserted int, err error) {
	return e.pollSources(ctx, e.sources)
}

// sourceInterval honors an optional PollInterval() time.Duration method
// (RSSSource provides one from per-source config, F04).
func sourceInterval(src Source, fallback time.Duration) time.Duration {
	if s, ok := src.(interface{ PollInterval() time.Duration }); ok {
		if d := s.PollInterval(); d > 0 {
			return d
		}
	}
	return fallback
}

func (e *Engine) pollSources(ctx context.Context, sources []Source) (inserted int, err error) {
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		polled   int
		failed   int
		firstErr error
	)
	sem := make(chan struct{}, 8)
	for _, src := range sources {
		if !sourceEnabled(src) {
			continue
		}
		if wait := e.backoffRemaining(src.Name()); wait > 0 {
			e.logger.Debug("newspulse: source in backoff, skipping",
				"source", src.Name(), "retry_in", wait.String())
			continue
		}
		mu.Lock()
		polled++
		mu.Unlock()
		wg.Add(1)
		go func(src Source) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			n, fetchErr := e.pollSource(ctx, src)
			mu.Lock()
			inserted += n
			if fetchErr != nil {
				failed++
				if firstErr == nil {
					firstErr = fetchErr
				}
			}
			mu.Unlock()
			e.trackHealth(src.Name(), fetchErr)
			if fetchErr != nil {
				e.recordFailure(src.Name(), fetchErr)
			} else {
				e.recordSuccess(src.Name())
			}
		}(src)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return inserted, ctx.Err()
	}
	if polled > 0 && failed == polled {
		return inserted, fmt.Errorf("newspulse: all %d sources failed: %w", polled, firstErr)
	}
	return inserted, nil
}

// pollSource runs one source through fetch -> dedupe -> classify -> persist
// -> publish.
func (e *Engine) pollSource(ctx context.Context, src Source) (int, error) {
	items, err := src.Fetch(ctx)
	if err != nil {
		return 0, err
	}
	inserted := 0
	for _, item := range items {
		if ctx.Err() != nil {
			return inserted, ctx.Err()
		}
		if item.Source == "" {
			item.Source = src.Name()
		}
		if item.FetchedAt.IsZero() {
			item.FetchedAt = e.now().UTC()
		}
		// Undated items keep a zero PublishedAt into Signal() so their
		// identity is stable across polls (F01).
		sig := item.Signal()

		// Dedupe before tagging: re-fetched items cost one lookup.
		exists, err := e.store.Has(ctx, sig.ContentHash)
		if err != nil {
			return inserted, fmt.Errorf("newspulse: dedupe check: %w", err)
		}
		if exists {
			// Preserve this publisher's provenance (R14) without
			// paying tagging cost for a known article.
			_ = e.store.RecordSighting(ctx, sig.ContentHash, Provenance{
				Source: sig.Source, SourceType: sig.SourceType,
				URL: sig.URL, FetchedAt: sig.FetchedAt,
			})
			continue
		}

		// Every item is stored: newspulse does not filter by judgement.
		// A tagger failure must not lose the evidence either.
		tagging, err := e.tagger.Tag(ctx, sig)
		if err != nil {
			e.logger.Warn("newspulse: tagging failed, storing untagged",
				"source", src.Name(), "headline", sig.Headline, "error", err)
			tagging = Tagging{Tags: []string{}, Entities: []Entity{}}
		}
		tagging = normalizeTagging(tagging)
		sig.Tags = tagging.Tags
		sig.Entities = tagging.Entities

		isNew, err := e.store.Upsert(ctx, sig)
		if err != nil {
			return inserted, fmt.Errorf("newspulse: store signal: %w", err)
		}
		if !isNew {
			continue // lost a race with another poller; do not re-publish
		}
		inserted++
		e.publish(sig)
	}
	if inserted > 0 {
		e.logger.Info("newspulse: ingested new signals",
			"source", src.Name(), "new", inserted, "fetched", len(items))
	}
	return inserted, nil
}

// Run polls immediately, then on the engine interval, until ctx is
// cancelled. It returns ctx.Err() on shutdown.
func (e *Engine) Run(ctx context.Context) error {
	// Deadline scheduler (F04/R06): every source has an explicit next
	// due time; the loop sleeps until the earliest deadline, so a wake
	// can never precede a due time and skip a whole cycle.
	nextDue := map[string]time.Time{}
	for _, src := range e.sources {
		nextDue[src.Name()] = e.now()
	}
	for {
		now := e.now()
		var due []Source
		var earliest time.Time
		for _, src := range e.sources {
			if !sourceEnabled(src) {
				continue
			}
			dueAt := nextDue[src.Name()]
			if !now.Before(dueAt) {
				due = append(due, src)
				// Advance from the deadline, not from now, so slow
				// polls do not accumulate drift; if badly behind,
				// resync to now+interval instead of bursting.
				next := dueAt.Add(sourceInterval(src, e.interval))
				if next.Before(now) {
					next = now.Add(sourceInterval(src, e.interval))
				}
				nextDue[src.Name()] = next
				dueAt = next
			}
			if earliest.IsZero() || dueAt.Before(earliest) {
				earliest = dueAt
			}
		}
		if len(due) > 0 {
			if _, err := e.pollSources(ctx, due); err != nil && !errors.Is(err, context.Canceled) {
				e.logger.Warn("newspulse: poll failed", "error", err)
			}
		}
		if e.retention > 0 {
			if n, err := e.store.Prune(ctx, e.now().Add(-e.retention)); err != nil {
				e.logger.Warn("newspulse: retention prune failed", "error", err)
			} else if n > 0 {
				e.logger.Info("newspulse: retention pruned signals", "count", n)
			}
		}
		wait := time.Minute
		if !earliest.IsZero() {
			wait = time.Until(earliest)
			if wait < 0 {
				wait = 0
			}
			if wait > time.Minute {
				wait = time.Minute
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (e *Engine) backoffRemaining(name string) time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	if until, ok := e.nextAllowed[name]; ok {
		if wait := until.Sub(e.now()); wait > 0 {
			return wait
		}
	}
	return 0
}

func (e *Engine) recordFailure(name string, err error) {
	e.mu.Lock()
	e.failures[name]++
	n := e.failures[name]
	delay := e.backoffBase << (n - 1)
	if delay > e.backoffMax || delay <= 0 {
		delay = e.backoffMax
	}
	delay = delay/2 + time.Duration(e.jitter()*float64(delay/2))
	e.nextAllowed[name] = e.now().Add(delay)
	e.mu.Unlock()
	e.logger.Warn("newspulse: source fetch failed, backing off",
		"source", name, "consecutive_failures", n,
		"retry_in", delay.String(), "error", err)
}

func (e *Engine) recordSuccess(name string) {
	e.mu.Lock()
	delete(e.failures, name)
	delete(e.nextAllowed, name)
	e.mu.Unlock()
}
