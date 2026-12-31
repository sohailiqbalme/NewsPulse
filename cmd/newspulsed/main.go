// Command newspulsed runs the newspulse service: a background poller that
// collects every kind of stock-relevant news (fundamental, macro, sector,
// company, official, analyst, rumour, trend) with evidence links, a
// SQLite store, and a REST + SSE HTTP API. It makes no judgement about
// any item; consuming projects decide.
//
// Configuration comes from flags, environment variables, and an optional
// YAML/JSON config file listing feed sources. No live feed endpoint is
// hardcoded: operators supply URLs they have verified against each
// publisher's terms and robots.txt.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/sohailiqbalme/NewsPulse/pkg/newspulse"
	"gopkg.in/yaml.v3"
)

// fileConfig is the YAML/JSON config file shape.
type fileConfig struct {
	Addr                string                  `json:"addr" yaml:"addr"`
	DBPath              string                  `json:"db_path" yaml:"db_path"`
	PollIntervalSeconds int                     `json:"poll_interval_seconds" yaml:"poll_interval_seconds"`
	CompaniesFile       string                  `json:"companies_file" yaml:"companies_file"`
	RespectRobots       *bool                   `json:"respect_robots" yaml:"respect_robots"`
	Sources             []sourceConfigFileEntry `json:"sources" yaml:"sources"`
}

// sourceConfigFileEntry distinguishes "enabled omitted" (default true) from
// an explicit enabled: false.
type sourceConfigFileEntry struct {
	Name                string `json:"name" yaml:"name"`
	URL                 string `json:"url" yaml:"url"`
	Kind                string `json:"kind" yaml:"kind"`
	Type                string `json:"type" yaml:"type"`
	Enabled             *bool  `json:"enabled" yaml:"enabled"`
	PollIntervalSeconds int    `json:"poll_interval_seconds" yaml:"poll_interval_seconds"`
	Homepage            string `json:"homepage" yaml:"homepage"`
	UserAgent           string `json:"user_agent" yaml:"user_agent"`
}

func (e sourceConfigFileEntry) toSourceConfig() newspulse.SourceConfig {
	enabled := true
	if e.Enabled != nil {
		enabled = *e.Enabled
	}
	return newspulse.SourceConfig{
		Name:                e.Name,
		URL:                 e.URL,
		Kind:                e.Kind,
		Type:                e.Type,
		Enabled:             enabled,
		PollIntervalSeconds: e.PollIntervalSeconds,
		Homepage:            e.Homepage,
		UserAgent:           e.UserAgent,
	}
}

// config is the resolved service configuration.
type config struct {
	Addr          string
	DBPath        string
	APIKey        string
	PollInterval  time.Duration
	RespectRobots bool
	UserAgent     string
	Sources       []newspulse.SourceConfig
	TaggerURL     string
	TaggerKey     string
	CompaniesFile string
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// loadConfig resolves flags > env > config file > defaults.
func loadConfig(args []string) (config, error) {
	fs := flag.NewFlagSet("newspulsed", flag.ContinueOnError)
	configPath := fs.String("config", envOr("NEWSPULSE_CONFIG", ""), "path to YAML/JSON config file")
	addr := fs.String("addr", "", "listen address (env NEWSPULSE_ADDR, default :8080)")
	dbPath := fs.String("db", "", "SQLite database path (env NEWSPULSE_DB, default newspulse.db)")
	poll := fs.Duration("poll", 0, "poll interval (env NEWSPULSE_POLL_INTERVAL, default 5m)")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}

	cfg := config{
		Addr:          ":8080",
		DBPath:        "newspulse.db",
		PollInterval:  5 * time.Minute,
		RespectRobots: true,
		UserAgent:     newspulse.DefaultUserAgent,
	}

	if *configPath != "" {
		fc, err := readFileConfig(*configPath)
		if err != nil {
			return config{}, err
		}
		if fc.Addr != "" {
			cfg.Addr = fc.Addr
		}
		if fc.DBPath != "" {
			cfg.DBPath = fc.DBPath
		}
		if fc.PollIntervalSeconds > 0 {
			cfg.PollInterval = time.Duration(fc.PollIntervalSeconds) * time.Second
		}
		if fc.RespectRobots != nil {
			cfg.RespectRobots = *fc.RespectRobots
		}
		if fc.CompaniesFile != "" {
			cfg.CompaniesFile = fc.CompaniesFile
		}
		for _, entry := range fc.Sources {
			cfg.Sources = append(cfg.Sources, entry.toSourceConfig())
		}
	}

	// Environment overrides.
	cfg.Addr = envOr("NEWSPULSE_ADDR", cfg.Addr)
	cfg.DBPath = envOr("NEWSPULSE_DB", cfg.DBPath)
	cfg.APIKey = os.Getenv("NEWSPULSE_API_KEY")
	cfg.UserAgent = envOr("NEWSPULSE_USER_AGENT", cfg.UserAgent)
	cfg.TaggerURL = os.Getenv("NEWSPULSE_TAGGER_URL")
	cfg.TaggerKey = os.Getenv("NEWSPULSE_TAGGER_API_KEY")
	cfg.CompaniesFile = envOr("NEWSPULSE_COMPANIES_FILE", cfg.CompaniesFile)
	if v := os.Getenv("NEWSPULSE_POLL_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return config{}, fmt.Errorf("NEWSPULSE_POLL_INTERVAL: %w", err)
		}
		cfg.PollInterval = d
	}
	if v := os.Getenv("NEWSPULSE_RESPECT_ROBOTS"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return config{}, fmt.Errorf("NEWSPULSE_RESPECT_ROBOTS: %w", err)
		}
		cfg.RespectRobots = b
	}
	if v := os.Getenv("NEWSPULSE_SOURCES_JSON"); v != "" {
		var entries []sourceConfigFileEntry
		if err := json.Unmarshal([]byte(v), &entries); err != nil {
			return config{}, fmt.Errorf("NEWSPULSE_SOURCES_JSON: %w", err)
		}
		cfg.Sources = nil
		for _, entry := range entries {
			cfg.Sources = append(cfg.Sources, entry.toSourceConfig())
		}
	} else if v := os.Getenv("NEWSPULSE_FEEDS"); v != "" {
		// name|url,name|url — handy for containers and quick trials.
		cfg.Sources = nil
		for _, pair := range strings.Split(v, ",") {
			name, feedURL, ok := strings.Cut(strings.TrimSpace(pair), "|")
			if !ok || name == "" || feedURL == "" {
				return config{}, fmt.Errorf("NEWSPULSE_FEEDS: expected name|url pairs, got %q", pair)
			}
			cfg.Sources = append(cfg.Sources, newspulse.SourceConfig{
				Name: strings.TrimSpace(name), URL: strings.TrimSpace(feedURL),
				Kind: "rss", Enabled: true,
			})
		}
	}

	// Flags win over everything.
	if *addr != "" {
		cfg.Addr = *addr
	}
	if *dbPath != "" {
		cfg.DBPath = *dbPath
	}
	if *poll > 0 {
		cfg.PollInterval = *poll
	}
	if cfg.PollInterval < 10*time.Second {
		return config{}, fmt.Errorf("poll interval %s is too aggressive; minimum is 10s", cfg.PollInterval)
	}
	return cfg, nil
}

func readFileConfig(path string) (fileConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return fileConfig{}, fmt.Errorf("read config: %w", err)
	}
	var fc fileConfig
	trimmed := strings.TrimSpace(string(data))
	if strings.HasSuffix(path, ".json") || strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal(data, &fc); err != nil {
			return fileConfig{}, fmt.Errorf("parse config %s: %w", path, err)
		}
		return fc, nil
	}
	if err := yaml.Unmarshal(data, &fc); err != nil {
		return fileConfig{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	return fc, nil
}

// buildSources turns configured entries into Sources. Unknown kinds (for
// example a PSX DPS adapter) are skipped with a warning: they are opt-in
// extensions an embedding application must provide, never defaults.
func buildSources(cfg config, logger *slog.Logger) []newspulse.Source {
	var sources []newspulse.Source
	for _, sc := range cfg.Sources {
		kind := strings.ToLower(strings.TrimSpace(sc.Kind))
		if kind == "" {
			kind = "rss"
		}
		if kind != "rss" {
			logger.Warn("skipping source with unsupported kind (opt-in adapter not built in)",
				"source", sc.Name, "kind", kind)
			continue
		}
		opts := []newspulse.RSSOption{newspulse.WithUserAgent(cfg.UserAgent)}
		if cfg.RespectRobots {
			opts = append(opts, newspulse.WithRobotsChecker(
				newspulse.DefaultRobotsChecker(nil, cfg.UserAgent)))
		}
		src, err := newspulse.NewRSSSource(sc, opts...)
		if err != nil {
			logger.Warn("skipping invalid source", "source", sc.Name, "error", err)
			continue
		}
		src.SetEnabled(sc.Enabled)
		sources = append(sources, src)
	}
	return sources
}

func buildTagger(cfg config, logger *slog.Logger) newspulse.Tagger {
	rules := newspulse.RuleTagger{}
	if cfg.CompaniesFile != "" {
		f, err := os.Open(cfg.CompaniesFile)
		if err != nil {
			logger.Warn("companies file unreadable, using seed registry", "error", err)
		} else {
			companies, err := newspulse.LoadCompaniesJSON(f)
			_ = f.Close()
			if err != nil {
				logger.Warn("companies file invalid, using seed registry", "error", err)
			} else {
				// Operator universe + seed: any stock can be covered.
				rules.Registry = newspulse.NewCompanyRegistry(
					append(companies, newspulse.SeedCompanies...)...)
				logger.Info("loaded company registry", "companies", len(companies))
			}
		}
	}
	if cfg.TaggerURL == "" {
		return rules
	}
	return newspulse.FallbackTagger{
		Primary:  newspulse.HTTPTagger{URL: cfg.TaggerURL, APIKey: cfg.TaggerKey},
		Fallback: rules,
	}
}

// server holds the HTTP API dependencies.
type server struct {
	store  newspulse.Store
	engine *newspulse.Engine
	apiKey string
	logger *slog.Logger
}

// newHandler builds the API mux: health, list, item and SSE stream, with
// optional X-API-Key auth on /v1/*.
func newHandler(srv *server) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealth)
	mux.HandleFunc("GET /v1/signals", srv.handleList)
	mux.HandleFunc("GET /v1/signals/stream", srv.handleStream)
	mux.HandleFunc("GET /v1/signals/{id}", srv.handleGet)
	return srv.authMiddleware(mux)
}

func (s *server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.apiKey != "" && strings.HasPrefix(r.URL.Path, "/v1/") {
			provided := r.Header.Get("X-API-Key")
			if subtle.ConstantTimeCompare([]byte(provided), []byte(s.apiKey)) != 1 {
				writeError(w, http.StatusUnauthorized, "missing or invalid X-API-Key")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func parseFilter(r *http.Request) (newspulse.Filter, error) {
	q := r.URL.Query()
	filter := newspulse.Filter{
		Sector:     strings.TrimSpace(q.Get("sector")),
		Source:     strings.TrimSpace(q.Get("source")),
		SourceType: strings.TrimSpace(q.Get("source_type")),
		Tag:        strings.TrimSpace(q.Get("tag")),
		Company:    strings.TrimSpace(q.Get("company")),
		Cursor:     q.Get("cursor"),
	}
	if v := q.Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return newspulse.Filter{}, fmt.Errorf("since must be RFC3339, e.g. 2026-12-31T00:00:00Z")
		}
		filter.Since = t
	}
	if v := q.Get("until"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return newspulse.Filter{}, fmt.Errorf("until must be RFC3339, e.g. 2026-12-31T00:00:00Z")
		}
		filter.Until = t
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return newspulse.Filter{}, fmt.Errorf("limit must be a non-negative integer")
		}
		filter.Limit = n
	}
	if err := filter.Validate(); err != nil {
		return newspulse.Filter{}, err
	}
	return filter, nil
}

func (s *server) handleList(w http.ResponseWriter, r *http.Request) {
	filter, err := parseFilter(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	signals, nextCursor, err := s.store.List(r.Context(), filter)
	if err != nil {
		s.logger.Error("list signals failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list signals")
		return
	}
	writeCachedJSON(w, r, newspulse.ListResponse{Items: signals, NextCursor: nextCursor})
}

func (s *server) handleGet(w http.ResponseWriter, r *http.Request) {
	sig, err := s.store.Get(r.Context(), r.PathValue("id"))
	if errors.Is(err, newspulse.ErrNotFound) {
		writeError(w, http.StatusNotFound, "signal not found")
		return
	}
	if err != nil {
		s.logger.Error("get signal failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get signal")
		return
	}
	writeCachedJSON(w, r, sig)
}

// handleStream serves Server-Sent Events. With Last-Event-ID (header or
// ?last_event_id=) it first replays stored signals after that ID, then
// streams live inserts. Subscribing before replay closes the gap between
// replay and live; already-sent IDs are de-duplicated.
func (s *server) handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	lastEventID := r.Header.Get("Last-Event-ID")
	if lastEventID == "" {
		lastEventID = r.URL.Query().Get("last_event_id")
	}

	live, unsubscribe := s.engine.Subscribe(64)
	defer unsubscribe()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	sent := map[string]bool{}
	send := func(sig newspulse.Signal) bool {
		if sent[sig.ID] {
			return true
		}
		data, err := json.Marshal(sig)
		if err != nil {
			return true
		}
		if _, err := fmt.Fprintf(w, "id: %s\nevent: signal.created\ndata: %s\n\n", sig.ID, data); err != nil {
			return false
		}
		sent[sig.ID] = true
		flusher.Flush()
		return true
	}

	if lastEventID != "" {
		replay, err := s.store.ListAfter(r.Context(), lastEventID, 500)
		if err != nil && !errors.Is(err, newspulse.ErrNotFound) {
			s.logger.Warn("SSE replay failed", "last_event_id", lastEventID, "error", err)
		}
		// Unknown ID: replay nothing and go live; the client can resync
		// with GET /v1/signals.
		for _, sig := range replay {
			if !send(sig) {
				return
			}
		}
	}

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case sig, open := <-live:
			if !open {
				return
			}
			if !send(sig) {
				return
			}
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, `{"error":"encode response"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

// writeCachedJSON writes payload with a strong ETag and short Cache-Control,
// answering 304 when If-None-Match matches.
func writeCachedJSON(w http.ResponseWriter, r *http.Request, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encode response")
		return
	}
	sum := sha256.Sum256(data)
	etag := `"` + hex.EncodeToString(sum[:16]) + `"`
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "public, max-age=30")
	if match := r.Header.Get("If-None-Match"); match == etag || match == "*" {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func run(args []string) error {
	cfg, err := loadConfig(args)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	store, err := newspulse.OpenSQLite(cfg.DBPath)
	if err != nil {
		return err
	}
	defer store.Close()

	sources := buildSources(cfg, logger)
	if len(sources) == 0 {
		logger.Warn("no feed sources configured; API will serve stored signals only. " +
			"Set NEWSPULSE_FEEDS, NEWSPULSE_SOURCES_JSON or -config (see config.example.yaml)")
	}
	engine := newspulse.NewEngine(
		newspulse.WithSources(sources...),
		newspulse.WithTagger(buildTagger(cfg, logger)),
		newspulse.WithStore(store),
		newspulse.WithLogger(logger),
		newspulse.WithPollInterval(cfg.PollInterval),
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := engine.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("poller stopped", "error", err)
		}
	}()

	httpServer := &http.Server{
		Addr:              cfg.Addr,
		Handler:           newHandler(&server{store: store, engine: engine, apiKey: cfg.APIKey, logger: logger}),
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		logger.Info("newspulsed listening",
			"addr", cfg.Addr, "db", cfg.DBPath, "sources", len(sources),
			"poll_interval", cfg.PollInterval.String(), "auth", cfg.APIKey != "",
			"respect_robots", cfg.RespectRobots)
		errCh <- httpServer.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "newspulsed:", err)
		os.Exit(1)
	}
}
