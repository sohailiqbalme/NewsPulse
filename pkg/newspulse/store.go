package newspulse

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3" // SQLite driver, registered as "sqlite3"
)

// Store persists Signals idempotently. Implementations must be safe for
// concurrent use.
type Store interface {
	// Upsert inserts sig unless its ContentHash already exists. It
	// reports whether the signal was newly inserted; duplicates are
	// ignored (never updated, never re-published), which is what makes
	// restarts and re-fetches emit no duplicate SSE events.
	Upsert(ctx context.Context, sig Signal) (inserted bool, err error)
	// Has reports whether a signal with this content hash is stored.
	Has(ctx context.Context, contentHash string) (bool, error)
	// Get returns one signal by ID, or ErrNotFound.
	Get(ctx context.Context, id string) (Signal, error)
	// List returns one page ordered by published_at DESC, id DESC, plus
	// the cursor for the next page (empty when exhausted).
	List(ctx context.Context, filter Filter) (signals []Signal, nextCursor string, err error)
	// ListAfter returns up to limit signals inserted after the signal
	// with ID afterID, in insertion order. It backs SSE Last-Event-ID
	// replay. An unknown afterID returns ErrNotFound.
	ListAfter(ctx context.Context, afterID string, limit int) ([]Signal, error)
	// RecordSighting preserves an additional publisher provenance for an
	// already-stored signal (cross-feed duplicate, R14). Unknown hashes
	// (including retention tombstones) are ignored.
	RecordSighting(ctx context.Context, contentHash string, sighting Provenance) error
	// Ping reports store health for readiness checks (R11).
	Ping(ctx context.Context) error
	// Prune deletes signals published before the cutoff and returns how
	// many were removed. Retention is operator opt-in only.
	Prune(ctx context.Context, before time.Time) (int64, error)
	// Close releases store resources.
	Close() error
}

// encodeCursor builds the opaque pagination cursor for a page boundary.
func encodeCursor(sig Signal) string {
	raw := strconv.FormatInt(sig.PublishedAt.UTC().UnixNano(), 10) + "|" + sig.ID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// ErrInvalidCursor is returned for malformed pagination cursors. The API
// layer maps it to HTTP 400, never 500 (F03).
var ErrInvalidCursor = errors.New("newspulse: invalid cursor")

// ValidateCursor reports whether cursor is well-formed (empty is valid).
func ValidateCursor(cursor string) error {
	if cursor == "" {
		return nil
	}
	_, _, err := decodeCursor(cursor)
	return err
}

// decodeCursor parses a cursor produced by encodeCursor.
func decodeCursor(cursor string) (publishedAt time.Time, id string, err error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, "", ErrInvalidCursor
	}
	nanosStr, id, ok := strings.Cut(string(raw), "|")
	if !ok || id == "" {
		return time.Time{}, "", ErrInvalidCursor
	}
	nanos, err := strconv.ParseInt(nanosStr, 10, 64)
	if err != nil {
		return time.Time{}, "", ErrInvalidCursor
	}
	return time.Unix(0, nanos).UTC(), id, nil
}

// sortSignals orders by published_at DESC, id DESC (the List order).
func sortSignals(signals []Signal) {
	sort.Slice(signals, func(i, j int) bool {
		if !signals[i].PublishedAt.Equal(signals[j].PublishedAt) {
			return signals[i].PublishedAt.After(signals[j].PublishedAt)
		}
		return signals[i].ID > signals[j].ID
	})
}

// pageSignals applies cursor + limit to an already filtered, sorted slice.
func pageSignals(signals []Signal, filter Filter) ([]Signal, string, error) {
	if filter.Cursor != "" {
		cursorTime, cursorID, err := decodeCursor(filter.Cursor)
		if err != nil {
			return nil, "", err
		}
		kept := signals[:0]
		for _, sig := range signals {
			if sig.PublishedAt.Before(cursorTime) ||
				(sig.PublishedAt.Equal(cursorTime) && sig.ID < cursorID) {
				kept = append(kept, sig)
			}
		}
		signals = kept
	}
	limit := filter.EffectiveLimit()
	next := ""
	if len(signals) > limit {
		next = encodeCursor(signals[limit-1])
		signals = signals[:limit]
	}
	if signals == nil {
		signals = []Signal{}
	}
	return signals, next, nil
}

// --- In-memory store ---

// MemoryStore is a Store kept entirely in RAM. It suits embedding, tests
// and short-lived tools; newspulsed uses SQLiteStore for durability.
type MemoryStore struct {
	mu         sync.RWMutex
	byHash     map[string]Signal
	byID       map[string]string // id -> content hash
	sequence   []string          // content hashes in insertion order
	tombstones map[string]bool   // pruned hashes: never reprocess (R15)
}

// NewMemoryStore returns an empty in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		byHash:     map[string]Signal{},
		byID:       map[string]string{},
		tombstones: map[string]bool{},
	}
}

// Upsert implements Store.
func (m *MemoryStore) Upsert(_ context.Context, sig Signal) (bool, error) {
	EnsureIdentity(&sig)
	sig = sig.Normalize()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tombstones[sig.ContentHash] {
		return false, nil
	}
	if existing, exists := m.byHash[sig.ContentHash]; exists {
		existing.AlsoSeenIn = appendSighting(existing, Provenance{
			Source: sig.Source, SourceType: sig.SourceType,
			URL: sig.URL, FetchedAt: sig.FetchedAt,
		})
		m.byHash[sig.ContentHash] = existing
		return false, nil
	}
	m.byHash[sig.ContentHash] = sig
	m.byID[sig.ID] = sig.ContentHash
	m.sequence = append(m.sequence, sig.ContentHash)
	return true, nil
}

// Has implements Store.
func (m *MemoryStore) Has(_ context.Context, contentHash string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.byHash[contentHash]
	return ok || m.tombstones[contentHash], nil
}

// RecordSighting implements Store.
func (m *MemoryStore) RecordSighting(_ context.Context, contentHash string, sighting Provenance) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sig, ok := m.byHash[contentHash]; ok {
		sig.AlsoSeenIn = appendSighting(sig, sighting)
		m.byHash[contentHash] = sig
	}
	return nil
}

// Ping implements Store.
func (m *MemoryStore) Ping(context.Context) error { return nil }

// appendSighting adds a provenance unless it duplicates the primary
// publisher or an existing sighting.
func appendSighting(sig Signal, sighting Provenance) []Provenance {
	if sighting.Source == sig.Source && sighting.URL == sig.URL {
		return sig.AlsoSeenIn
	}
	for _, existing := range sig.AlsoSeenIn {
		if existing.Source == sighting.Source && existing.URL == sighting.URL {
			return sig.AlsoSeenIn
		}
	}
	return append(sig.AlsoSeenIn, sighting)
}

// Get implements Store.
func (m *MemoryStore) Get(_ context.Context, id string) (Signal, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	hash, ok := m.byID[id]
	if !ok {
		return Signal{}, ErrNotFound
	}
	return m.byHash[hash], nil
}

// List implements Store.
func (m *MemoryStore) List(_ context.Context, filter Filter) ([]Signal, string, error) {
	if err := filter.Validate(); err != nil {
		return nil, "", err
	}
	m.mu.RLock()
	all := make([]Signal, 0, len(m.byHash))
	for _, sig := range m.byHash {
		if filter.Matches(sig) {
			all = append(all, sig)
		}
	}
	m.mu.RUnlock()
	sortSignals(all)
	return pageSignals(all, filter)
}

// ListAfter implements Store.
func (m *MemoryStore) ListAfter(_ context.Context, afterID string, limit int) ([]Signal, error) {
	if limit <= 0 {
		limit = 100
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	hash, ok := m.byID[afterID]
	if !ok {
		return nil, ErrNotFound
	}
	start := -1
	for i, h := range m.sequence {
		if h == hash {
			start = i
			break
		}
	}
	out := []Signal{}
	for _, h := range m.sequence[start+1:] {
		out = append(out, m.byHash[h])
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// Close implements Store. It is a no-op for the memory store.
// Prune implements Store.
func (m *MemoryStore) Prune(_ context.Context, before time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var removed int64
	kept := m.sequence[:0]
	for _, hash := range m.sequence {
		sig := m.byHash[hash]
		if sig.PublishedAt.Before(before) {
			delete(m.byHash, hash)
			delete(m.byID, sig.ID)
			m.tombstones[hash] = true
			removed++
			continue
		}
		kept = append(kept, hash)
	}
	m.sequence = kept
	return removed, nil
}

func (m *MemoryStore) Close() error { return nil }

// --- SQLite store ---

const sqliteSchema = `
CREATE TABLE IF NOT EXISTS signals (
	seq          INTEGER PRIMARY KEY AUTOINCREMENT,
	id           TEXT NOT NULL UNIQUE,
	content_hash TEXT NOT NULL UNIQUE,
	source       TEXT NOT NULL,
	source_type  TEXT NOT NULL DEFAULT 'news',
	source_homepage TEXT NOT NULL DEFAULT '',
	headline     TEXT NOT NULL,
	summary      TEXT NOT NULL DEFAULT '',
	published_at TEXT NOT NULL,
	fetched_at   TEXT NOT NULL,
	url          TEXT NOT NULL,
	tags         TEXT NOT NULL DEFAULT '[]',
	entities     TEXT NOT NULL DEFAULT '[]',
	categories   TEXT NOT NULL DEFAULT '[]'
);
CREATE INDEX IF NOT EXISTS idx_signals_published ON signals (published_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_signals_source ON signals (source);
CREATE INDEX IF NOT EXISTS idx_signals_hash ON signals (content_hash);
CREATE TABLE IF NOT EXISTS signal_provenance (
	signal_id   TEXT NOT NULL,
	source      TEXT NOT NULL,
	source_type TEXT NOT NULL DEFAULT 'news',
	url         TEXT NOT NULL,
	fetched_at  TEXT NOT NULL,
	UNIQUE(signal_id, source, url)
);
CREATE TABLE IF NOT EXISTS pruned_hashes (
	content_hash TEXT PRIMARY KEY,
	pruned_at    TEXT NOT NULL
);
`

// SQLiteStore is the durable Store used by newspulsed. Deduplication is
// enforced by the UNIQUE constraint on content_hash, so concurrent pollers
// and restarts cannot insert (or re-emit) a duplicate. The same schema
// shape ports directly to Postgres (seq -> BIGSERIAL) behind this interface.
type SQLiteStore struct {
	db *sql.DB
}

// OpenSQLite opens (creating if needed) a SQLite database file and applies
// the schema. Use ":memory:" for an ephemeral database.
func OpenSQLite(path string) (*SQLiteStore, error) {
	dsn := path
	if path != ":memory:" {
		dsn = "file:" + path + "?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL"
	}
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("newspulse: open sqlite: %w", err)
	}
	// A single connection serializes writers and avoids "database is
	// locked" under the poller + API server sharing one store.
	db.SetMaxOpenConns(1)
	store, err := NewSQLiteStore(db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

// NewSQLiteStore wraps an existing *sql.DB (driver "sqlite3") and applies
// the schema.
func NewSQLiteStore(db *sql.DB) (*SQLiteStore, error) {
	if _, err := db.Exec(sqliteSchema); err != nil {
		return nil, fmt.Errorf("newspulse: apply sqlite schema: %w", err)
	}
	// Additive migration for databases created before R13.
	if _, err := db.Exec(`ALTER TABLE signals ADD COLUMN published_at_estimated INTEGER NOT NULL DEFAULT 0`); err != nil &&
		!strings.Contains(err.Error(), "duplicate column") {
		return nil, fmt.Errorf("newspulse: migrate sqlite schema: %w", err)
	}
	// Historical uncertainty backfill: rows stored before the estimated
	// flag existed used fetch time as published_at for undated items,
	// which is exactly published_at = fetched_at. Mark those rows
	// estimated instead of presenting fetch time as publisher time.
	// (A genuine same-second publication is indistinguishable; flagging
	// it estimated is the honest direction.)
	if _, err := db.Exec(`UPDATE signals SET published_at_estimated = 1
		WHERE published_at_estimated = 0 AND published_at = fetched_at`); err != nil {
		return nil, fmt.Errorf("newspulse: backfill estimated timestamps: %w", err)
	}
	return &SQLiteStore{db: db}, nil
}

// Upsert implements Store.
func (s *SQLiteStore) Upsert(ctx context.Context, sig Signal) (bool, error) {
	EnsureIdentity(&sig)
	sig = sig.Normalize()
	tags, err := json.Marshal(sig.Tags)
	if err != nil {
		return false, err
	}
	entities, err := json.Marshal(sig.Entities)
	if err != nil {
		return false, err
	}
	categories, err := json.Marshal(sig.Categories)
	if err != nil {
		return false, err
	}
	if tombstoned, err := s.isTombstoned(ctx, sig.ContentHash); err != nil {
		return false, err
	} else if tombstoned {
		return false, nil
	}
	estimated := 0
	if sig.PublishedAtEstimated {
		estimated = 1
	}
	res, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO signals
			(id, content_hash, source, source_type, source_homepage, headline, summary,
			 published_at, published_at_estimated, fetched_at, url, tags, entities, categories)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		sig.ID, sig.ContentHash, sig.Source, sig.SourceType, sig.SourceHomepage,
		sig.Headline, sig.Summary,
		formatTime(sig.PublishedAt), estimated, formatTime(sig.FetchedAt), sig.URL,
		string(tags), string(entities), string(categories))
	if err != nil {
		return false, fmt.Errorf("newspulse: upsert signal: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if affected == 0 {
		// Cross-feed duplicate: preserve this publisher (R14).
		_ = s.RecordSighting(ctx, sig.ContentHash, Provenance{
			Source: sig.Source, SourceType: sig.SourceType,
			URL: sig.URL, FetchedAt: sig.FetchedAt,
		})
	}
	return affected > 0, nil
}

func (s *SQLiteStore) isTombstoned(ctx context.Context, contentHash string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx,
		`SELECT 1 FROM pruned_hashes WHERE content_hash = ? LIMIT 1`, contentHash).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// RecordSighting implements Store.
func (s *SQLiteStore) RecordSighting(ctx context.Context, contentHash string, sighting Provenance) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO signal_provenance (signal_id, source, source_type, url, fetched_at)
		SELECT id, ?, ?, ?, ? FROM signals
		WHERE content_hash = ? AND NOT (source = ? AND url = ?)`,
		sighting.Source, sighting.SourceType, sighting.URL, formatTime(sighting.FetchedAt),
		contentHash, sighting.Source, sighting.URL)
	if err != nil {
		return fmt.Errorf("newspulse: record sighting: %w", err)
	}
	return nil
}

// Ping implements Store.
func (s *SQLiteStore) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// attachProvenance fills AlsoSeenIn for a page of signals in one query.
func (s *SQLiteStore) attachProvenance(ctx context.Context, signals []Signal) error {
	if len(signals) == 0 {
		return nil
	}
	ids := make([]any, len(signals))
	placeholders := make([]string, len(signals))
	for i, sig := range signals {
		ids[i] = sig.ID
		placeholders[i] = "?"
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT signal_id, source, source_type, url, fetched_at FROM signal_provenance
		 WHERE signal_id IN (`+strings.Join(placeholders, ",")+`) ORDER BY fetched_at`,
		ids...)
	if err != nil {
		return err
	}
	defer rows.Close()
	byID := map[string]int{}
	for i, sig := range signals {
		byID[sig.ID] = i
	}
	for rows.Next() {
		var signalID, fetched string
		var prov Provenance
		if err := rows.Scan(&signalID, &prov.Source, &prov.SourceType, &prov.URL, &fetched); err != nil {
			return err
		}
		prov.FetchedAt, _ = time.Parse(time.RFC3339Nano, fetched)
		if i, ok := byID[signalID]; ok {
			signals[i].AlsoSeenIn = append(signals[i].AlsoSeenIn, prov)
		}
	}
	return rows.Err()
}

// Has implements Store.
func (s *SQLiteStore) Has(ctx context.Context, contentHash string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx,
		`SELECT 1 FROM signals WHERE content_hash = ? LIMIT 1`, contentHash).Scan(&one)
	if err == nil {
		return true, nil
	}
	if err != sql.ErrNoRows {
		return false, err
	}
	return s.isTombstoned(ctx, contentHash)
}

const signalColumns = `id, source, source_type, source_homepage, headline, summary, published_at, published_at_estimated, fetched_at, url, content_hash, tags, entities, categories`

func scanSignal(scanner interface{ Scan(dest ...any) error }) (Signal, error) {
	var sig Signal
	var published, fetched, tags, entities, categories string
	var estimated int
	err := scanner.Scan(&sig.ID, &sig.Source, &sig.SourceType, &sig.SourceHomepage,
		&sig.Headline, &sig.Summary,
		&published, &estimated, &fetched, &sig.URL, &sig.ContentHash, &tags, &entities, &categories)
	sig.PublishedAtEstimated = estimated != 0
	if err != nil {
		return Signal{}, err
	}
	sig.PublishedAt, _ = time.Parse(time.RFC3339Nano, published)
	sig.FetchedAt, _ = time.Parse(time.RFC3339Nano, fetched)
	if err := json.Unmarshal([]byte(tags), &sig.Tags); err != nil {
		return Signal{}, fmt.Errorf("newspulse: decode tags: %w", err)
	}
	if err := json.Unmarshal([]byte(entities), &sig.Entities); err != nil {
		return Signal{}, fmt.Errorf("newspulse: decode entities: %w", err)
	}
	if err := json.Unmarshal([]byte(categories), &sig.Categories); err != nil {
		return Signal{}, fmt.Errorf("newspulse: decode categories: %w", err)
	}
	return sig.Normalize(), nil
}

// Get implements Store.
func (s *SQLiteStore) Get(ctx context.Context, id string) (Signal, error) {
	sig, err := scanSignal(s.db.QueryRowContext(ctx,
		`SELECT `+signalColumns+` FROM signals WHERE id = ?`, id))
	if err == sql.ErrNoRows {
		return Signal{}, ErrNotFound
	}
	if err != nil {
		return Signal{}, err
	}
	signals := []Signal{sig}
	if err := s.attachProvenance(ctx, signals); err != nil {
		return Signal{}, err
	}
	return signals[0], nil
}

// List implements Store. Tag/company/sector criteria are pushed into
// SQL with json_each over the tags/entities JSON columns.
func (s *SQLiteStore) List(ctx context.Context, filter Filter) ([]Signal, string, error) {
	if err := filter.Validate(); err != nil {
		return nil, "", err
	}
	var where []string
	var args []any
	if filter.Source != "" {
		where = append(where, "source = ?")
		args = append(args, filter.Source)
	}
	if !filter.Since.IsZero() {
		where = append(where, "published_at >= ?")
		args = append(args, formatTime(filter.Since))
	}
	if !filter.Until.IsZero() {
		where = append(where, "published_at < ?")
		args = append(args, formatTime(filter.Until))
	}
	if filter.Tag != "" {
		where = append(where,
			"EXISTS (SELECT 1 FROM json_each(signals.tags) AS jt WHERE lower(jt.value) = lower(?))")
		args = append(args, filter.Tag)
	}
	if filter.Cursor != "" {
		cursorTime, cursorID, err := decodeCursor(filter.Cursor)
		if err != nil {
			return nil, "", err
		}
		where = append(where, "(published_at < ? OR (published_at = ? AND id < ?))")
		args = append(args, formatTime(cursorTime), formatTime(cursorTime), cursorID)
	}
	if filter.SourceType != "" {
		where = append(where, "lower(source_type) = lower(?)")
		args = append(args, filter.SourceType)
	}
	if filter.Company != "" {
		where = append(where,
			"EXISTS (SELECT 1 FROM json_each(signals.entities) AS je WHERE "+
				"upper(json_extract(je.value, '$.ticker')) = upper(?) "+
				"OR lower(json_extract(je.value, '$.name')) LIKE '%' || lower(?) || '%')")
		args = append(args, filter.Company, filter.Company)
	}
	if filter.Sector != "" {
		where = append(where,
			"EXISTS (SELECT 1 FROM json_each(signals.entities) AS je WHERE "+
				"upper(json_extract(je.value, '$.sector')) = upper(?))")
		args = append(args, filter.Sector)
	}

	query := `SELECT ` + signalColumns + ` FROM signals`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	limit := filter.EffectiveLimit()
	query += " ORDER BY published_at DESC, id DESC LIMIT ?"
	args = append(args, limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("newspulse: list signals: %w", err)
	}
	defer rows.Close()
	signals := []Signal{}
	for rows.Next() {
		sig, err := scanSignal(rows)
		if err != nil {
			return nil, "", err
		}
		signals = append(signals, sig)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(signals) > limit {
		next = encodeCursor(signals[limit-1])
		signals = signals[:limit]
	}
	if err := s.attachProvenance(ctx, signals); err != nil {
		return nil, "", err
	}
	return signals, next, nil
}

// ListAfter implements Store.
func (s *SQLiteStore) ListAfter(ctx context.Context, afterID string, limit int) ([]Signal, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	var seq int64
	err := s.db.QueryRowContext(ctx,
		`SELECT seq FROM signals WHERE id = ?`, afterID).Scan(&seq)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+signalColumns+` FROM signals WHERE seq > ? ORDER BY seq ASC LIMIT ?`,
		seq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Signal{}
	for rows.Next() {
		sig, err := scanSignal(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sig)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := s.attachProvenance(ctx, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Close implements Store.
// Prune implements Store.
func (s *SQLiteStore) Prune(ctx context.Context, before time.Time) (int64, error) {
	// Tombstone pruned hashes first (R15): evidence still sitting in a
	// feed must not be reprocessed as new after retention deletes it.
	if _, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO pruned_hashes (content_hash, pruned_at)
		SELECT content_hash, ? FROM signals WHERE published_at < ?`,
		formatTime(time.Now()), formatTime(before)); err != nil {
		return 0, fmt.Errorf("newspulse: tombstone pruned signals: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `
		DELETE FROM signal_provenance WHERE signal_id IN
		(SELECT id FROM signals WHERE published_at < ?)`, formatTime(before)); err != nil {
		return 0, fmt.Errorf("newspulse: prune provenance: %w", err)
	}
	res, err := s.db.ExecContext(ctx,
		`DELETE FROM signals WHERE published_at < ?`, formatTime(before))
	if err != nil {
		return 0, fmt.Errorf("newspulse: prune signals: %w", err)
	}
	return res.RowsAffected()
}

func (s *SQLiteStore) Close() error { return s.db.Close() }

// formatTime renders a fixed-width UTC timestamp so lexicographic ordering
// in SQLite matches chronological ordering (RFC3339Nano trims trailing
// zeros, which would break string comparison).
func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000000Z")
}
