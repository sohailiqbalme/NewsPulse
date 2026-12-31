// Package newspulse collects every kind of news that can matter for
// analysing a stock — fundamental results, macro/sector drivers, company
// operations, official releases, analyst reports, rumours and trends —
// from official and non-official sources, normalizes each item into a
// Signal with its evidence link, and serves it over REST/SSE.
//
// newspulse decides NOTHING. There is no bullish/bearish, no confidence,
// no score and no recommendation anywhere in the contract. It is a
// single, generalized evidence source: factual tags, the companies
// mentioned (any stock, not a hardcoded list), the source and its type,
// and the article URL as evidence. The project consuming the API builds
// its own analysis layer on top and decides what anything means.
//
// newspulse can be embedded as a library (Engine, Source, Tagger, Store)
// or consumed remotely through Client against a running newspulsed service.
package newspulse

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Source types: where a piece of news comes from. Downstream projects
// weight official vs rumour themselves; newspulse only labels provenance.
const (
	SourceTypeOfficial  = "official" // government / regulator / statistics
	SourceTypeNews      = "news"     // news publisher
	SourceTypeCompany   = "company"  // company / press-release wire
	SourceTypeAnalyst   = "analyst"  // brokerage / research
	SourceTypeRumour    = "rumour"   // unconfirmed / market talk
	SourceTypeSocial    = "social"   // social platforms / forums
	SourceTypeTrend     = "trend"    // search/social trend feeds
	SourceTypeAggregate = "aggregator"
)

// Well-known sector codes used for entity categorisation. They are
// factual labels (which sector a company belongs to), never a judgement.
// Custom registries may use additional codes.
const (
	SectorBroadMarket = "BROAD_MARKET"
	SectorBanking     = "BANKING"
	SectorPowerIPP    = "POWER_IPP"
	SectorOilGas      = "OIL_GAS"
	SectorFertilizer  = "FERTILIZER"
	SectorCement      = "CEMENT"
	SectorTextile     = "TEXTILE"
	SectorAuto        = "AUTO"
	SectorSteel       = "STEEL"
	SectorSugar       = "SUGAR"
	SectorPharma      = "PHARMA"
	SectorIT          = "IT"
)

// Entity is something mentioned in a Signal, e.g. a company. Ticker and
// Sector are filled when known (registry match or name suffix); an
// unknown company still appears with just its name, so ANY stock can be
// tracked, not only dictionary entries.
type Entity struct {
	Kind   string `json:"kind"`             // "company" (extensible)
	Name   string `json:"name"`             // as mentioned / registry name
	Ticker string `json:"ticker,omitempty"` // PSX symbol when known
	Sector string `json:"sector,omitempty"` // sector code when known
}

// Signal is the canonical evidence record used by the library, the store,
// the HTTP API and the SSE stream. URL is the evidence link; Source,
// SourceType and SourceHomepage are the provenance.
type Signal struct {
	ID             string    `json:"id"`
	Source         string    `json:"source"`          // configured source name
	SourceType     string    `json:"source_type"`     // official|news|company|analyst|rumour|social|trend|aggregator
	SourceHomepage string    `json:"source_homepage"` // publisher main site (provenance)
	Headline       string    `json:"headline"`
	Summary        string    `json:"summary"`
	PublishedAt    time.Time `json:"published_at"`
	// PublishedAtEstimated is true when the feed gave no publication
	// date and PublishedAt is the fetch time (R13) — consumers must not
	// treat it as the publisher's timestamp.
	PublishedAtEstimated bool      `json:"published_at_estimated"`
	FetchedAt            time.Time `json:"fetched_at"`
	URL                  string    `json:"url"` // article link = evidence
	ContentHash          string    `json:"content_hash"`
	Tags                 []string  `json:"tags"`     // factual topic tags, incl. company:<ticker>
	Entities             []Entity  `json:"entities"` // companies mentioned
	Categories           []string  `json:"categories"`
	// AlsoSeenIn lists other publishers that carried the same article
	// (cross-feed duplicates keep every provenance, R14).
	AlsoSeenIn []Provenance `json:"also_seen_in"`
}

// Provenance is one additional publisher sighting of a signal.
type Provenance struct {
	Source     string    `json:"source"`
	SourceType string    `json:"source_type"`
	URL        string    `json:"url"`
	FetchedAt  time.Time `json:"fetched_at"`
}

// MarshalJSON ensures slices render as [] rather than null.
func (s Signal) MarshalJSON() ([]byte, error) {
	type signalAlias Signal
	aux := signalAlias(s)
	if aux.Tags == nil {
		aux.Tags = []string{}
	}
	if aux.Entities == nil {
		aux.Entities = []Entity{}
	}
	if aux.Categories == nil {
		aux.Categories = []string{}
	}
	if aux.AlsoSeenIn == nil {
		aux.AlsoSeenIn = []Provenance{}
	}
	return json.Marshal(aux)
}

// Normalize returns a copy with trimmed strings, UTC timestamps, non-nil
// slices. It does not compute ID/ContentHash; see EnsureIdentity.
func (s Signal) Normalize() Signal {
	s.ID = strings.TrimSpace(s.ID)
	s.Source = strings.TrimSpace(s.Source)
	s.SourceType = strings.ToLower(strings.TrimSpace(s.SourceType))
	if s.SourceType == "" {
		s.SourceType = SourceTypeNews
	}
	s.SourceHomepage = strings.TrimSpace(s.SourceHomepage)
	s.Headline = collapseSpace(s.Headline)
	s.Summary = collapseSpace(s.Summary)
	s.URL = strings.TrimSpace(s.URL)
	s.ContentHash = strings.TrimSpace(s.ContentHash)
	s.PublishedAt = s.PublishedAt.UTC()
	s.FetchedAt = s.FetchedAt.UTC()
	if s.Tags == nil {
		s.Tags = []string{}
	}
	if s.Entities == nil {
		s.Entities = []Entity{}
	}
	if s.Categories == nil {
		s.Categories = []string{}
	}
	return s
}

// RawItem is one untagged item returned by a Source.
type RawItem struct {
	Source         string
	SourceType     string
	SourceHomepage string
	Headline       string
	Summary        string
	URL            string
	GUID           string
	Categories     []string
	PublishedAt    time.Time
	FetchedAt      time.Time
}

// Signal converts the raw item into an untagged Signal with identity set.
// An item with no publication date hashes with a zero date, so re-fetching
// the same undated article dedupes instead of creating a new record every
// poll (F01); PublishedAt then falls back to FetchedAt for display only.
func (r RawItem) Signal() Signal {
	sig := Signal{
		Source:         r.Source,
		SourceType:     r.SourceType,
		SourceHomepage: r.SourceHomepage,
		Headline:       r.Headline,
		Summary:        r.Summary,
		PublishedAt:    r.PublishedAt,
		FetchedAt:      r.FetchedAt,
		URL:            r.URL,
		Tags:           []string{},
		Entities:       []Entity{},
		Categories:     r.Categories,
	}
	EnsureIdentity(&sig)
	if sig.PublishedAt.IsZero() {
		sig.PublishedAt = sig.FetchedAt
		sig.PublishedAtEstimated = true
	} else if sig.PublishedAt.After(sig.FetchedAt.Add(15 * time.Minute)) {
		// Publisher clock skew / scheduled post: preserve the stated
		// time but mark it uncertain rather than trusting it silently.
		sig.PublishedAtEstimated = true
	}
	return sig.Normalize()
}

// SourceConfig configures one feed source.
type SourceConfig struct {
	Name string `json:"name" yaml:"name"`
	URL  string `json:"url" yaml:"url"`
	// Kind is the adapter kind. Only "rss" (default) is built in; other
	// kinds are custom Sources in the embedding application (newspulsed
	// skips unknown kinds with a warning).
	Kind string `json:"kind,omitempty" yaml:"kind,omitempty"`
	// Type is the provenance label: official, news, company, analyst,
	// rumour, social, trend or aggregator. Default "news".
	Type    string `json:"type,omitempty" yaml:"type,omitempty"`
	Enabled bool   `json:"enabled" yaml:"enabled"`
	// PollIntervalSeconds optionally overrides the engine interval hint.
	PollIntervalSeconds int `json:"poll_interval_seconds,omitempty" yaml:"poll_interval_seconds,omitempty"`
	// Homepage is the publisher's main site URL (provenance/evidence).
	Homepage  string `json:"homepage,omitempty" yaml:"homepage,omitempty"`
	UserAgent string `json:"user_agent,omitempty" yaml:"user_agent,omitempty"`
	// AllowPrivate permits feed URLs resolving to private/loopback
	// addresses (local dev feeds). Default false: SSRF guard (S06).
	AllowPrivate bool `json:"allow_private,omitempty" yaml:"allow_private,omitempty"`
}

// PollInterval returns the configured per-source poll interval, or zero.
func (c SourceConfig) PollInterval() time.Duration {
	if c.PollIntervalSeconds <= 0 {
		return 0
	}
	return time.Duration(c.PollIntervalSeconds) * time.Second
}

// Filter selects Signals from a Store or the HTTP API. All fields are
// factual selectors; there is no direction/confidence filter because
// newspulse makes no such judgement.
type Filter struct {
	Source     string // exact source name
	SourceType string // official, news, rumour, trend, ...
	Tag        string // exact tag, e.g. "layoffs" or "company:SYS"
	Company    string // ticker (SYS) or company-name substring
	Sector     string // entity sector code, e.g. TEXTILE
	Since      time.Time
	Until      time.Time
	Limit      int
	Cursor     string
}

// EffectiveLimit returns the clamped page size.
func (f Filter) EffectiveLimit() int {
	switch {
	case f.Limit <= 0:
		return 50
	case f.Limit > 200:
		return 200
	default:
		return f.Limit
	}
}

// Validate checks filter values from user input.
func (f Filter) Validate() error {
	if f.Limit < 0 {
		return fmt.Errorf("limit must not be negative")
	}
	return nil
}

// Matches reports whether sig satisfies the whole filter. SQL stores use
// equivalent predicates; this is the reference semantics.
func (f Filter) Matches(sig Signal) bool {
	if f.Source != "" && sig.Source != f.Source {
		return false
	}
	if f.SourceType != "" && !strings.EqualFold(sig.SourceType, f.SourceType) {
		return false
	}
	if f.Tag != "" {
		found := false
		for _, tag := range sig.Tags {
			if strings.EqualFold(tag, f.Tag) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if f.Company != "" {
		found := false
		for _, e := range sig.Entities {
			if strings.EqualFold(e.Ticker, f.Company) ||
				strings.Contains(strings.ToLower(e.Name), strings.ToLower(f.Company)) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if f.Sector != "" {
		found := false
		for _, e := range sig.Entities {
			if strings.EqualFold(e.Sector, f.Sector) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if !f.Since.IsZero() && sig.PublishedAt.Before(f.Since) {
		return false
	}
	if !f.Until.IsZero() && !sig.PublishedAt.Before(f.Until) {
		return false
	}
	return true
}

// ErrNotFound is returned by Store.Get and Store.ListAfter for unknown ids.
var ErrNotFound = errors.New("newspulse: signal not found")

func collapseSpace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}
