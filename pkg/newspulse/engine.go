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
	// subsMu guards subscribers. publish holds the read lock while
	// sending (non-blocking), unsubscribe holds the write lock while
	// closing, so a send can never race a close (S04).
	subsMu      sync.RWMutex
	subscribers map[chan Signal]struct{}
	retention   time.Duration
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
		jitter:      rand.Float64,
		failures:    map[string]int{},
		nextAllowed: map[string]time.Time{},
		subscribers: map[chan Signal]struct{}{},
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
	e.subsMu.Lock()
	e.subscribers[ch] = struct{}{}
	e.subsMu.Unlock()
	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			e.subsMu.Lock()
			delete(e.subscribers, ch)
			close(ch)
			e.subsMu.Unlock()
		})
	}
	return ch, unsubscribe
}

func (e *Engine) publish(sig Signal) {
	e.subsMu.RLock()
	defer e.subsMu.RUnlock()
	for ch := range e.subscribers {
		select {
		case ch <- sig:
		default:
			e.logger.Warn("newspulse: subscriber too slow, dropping live event",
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
	// Per-source schedule (F04): each source polls at its own configured
	// interval, falling back to the engine interval. The loop wakes at
	// the smallest interval (capped) and polls only due sources.
	nextDue := map[string]time.Time{}
	pollDue := func() {
		now := e.now()
		var due []Source
		for _, src := range e.sources {
			if !sourceEnabled(src) {
				continue
			}
			if dueAt, ok := nextDue[src.Name()]; !ok || !now.Before(dueAt) {
				due = append(due, src)
				nextDue[src.Name()] = now.Add(sourceInterval(src, e.interval))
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
	}
	pollDue()
	wake := e.interval
	for _, src := range e.sources {
		if d := sourceInterval(src, e.interval); d < wake {
			wake = d
		}
	}
	if wake > time.Minute {
		wake = time.Minute
	}
	if wake <= 0 {
		wake = time.Minute
	}
	ticker := time.NewTicker(wake)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			pollDue()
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
