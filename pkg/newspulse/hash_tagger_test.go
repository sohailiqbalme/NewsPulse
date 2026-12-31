package newspulse

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestContentHashDeterministicAndCanonical(t *testing.T) {
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	a := ContentHashFor("brecorder_rss",
		"https://Example.com/article/?utm_source=feed&id=7#top",
		"  Industrial   power tariff cut ", published)
	b := ContentHashFor("brecorder_rss",
		"https://example.com/article?id=7",
		"industrial power tariff cut", published)
	if a != b {
		t.Fatalf("hash not canonical:\n%s\n%s", a, b)
	}
	if !strings.HasPrefix(a, "sha256:") {
		t.Fatalf("hash missing prefix: %s", a)
	}
	if id := IDForHash(a); !strings.HasPrefix(id, "sig_") || len(id) != len("sig_")+24 {
		t.Fatalf("unexpected id %q", id)
	}
	c := ContentHashFor("brecorder_rss", "https://example.com/article?id=7",
		"industrial power tariff cut", published.Add(24*time.Hour))
	if c == a {
		t.Fatal("different publication day must hash differently")
	}
}

func TestSignalJSONShape(t *testing.T) {
	sig := Signal{
		Source:         "brecorder_rss",
		Headline:       "Industrial power tariff cut financed via bank refinancing",
		Summary:        "Short normalized excerpt",
		PublishedAt:    time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC),
		FetchedAt:      time.Date(2026, 12, 31, 4, 16, 0, 0, time.UTC),
		URL:            "https://example.com/article",
		SourceType:     SourceTypeNews,
		SourceHomepage: "https://example.com",
		Tags:           []string{"tariff", "circular_debt"},
		Entities:       []Entity{{Kind: "company", Name: "Hub Power", Ticker: "HUBC", Sector: SectorPowerIPP}},
	}
	EnsureIdentity(&sig)
	data, err := json.Marshal(sig)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"id", "source", "source_type", "source_homepage",
		"headline", "summary", "published_at", "fetched_at", "url",
		"content_hash", "tags", "entities", "categories"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("missing JSON key %q in %s", key, data)
		}
	}
	for _, banned := range []string{"impacts", "direction", "confidence", "score", "recommendation"} {
		if _, ok := decoded[banned]; ok {
			t.Errorf("judgement field %q must not exist in the contract", banned)
		}
	}
	if decoded["published_at"] != "2026-12-31T04:15:00Z" {
		t.Errorf("published_at = %v", decoded["published_at"])
	}
	// Empty slices must render as [], never null.
	empty, _ := json.Marshal(Signal{})
	if !strings.Contains(string(empty), `"tags":[]`) || !strings.Contains(string(empty), `"entities":[]`) {
		t.Errorf("empty slices not rendered as []: %s", empty)
	}
}

func tag(t *testing.T, headline string) Tagging {
	t.Helper()
	out, err := RuleTagger{}.Tag(context.Background(), Signal{Headline: headline})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func hasTag(out Tagging, want string) bool {
	for _, tag := range out.Tags {
		if tag == want {
			return true
		}
	}
	return false
}

func TestRuleTaggerFactualTopics(t *testing.T) {
	tests := []struct{ headline, wantTag string }{
		{"SBP cuts policy rate by 100 basis points", "monetary_policy"},
		{"IMF approves next tranche under extended fund facility", "imf"},
		{"Rupee devaluation accelerates as dollar demand surges", "fx"},
		{"Textile giant announces layoffs and plant closure", "layoffs"},
		{"Saudi group signs investment deal to acquire stake in refinery", "investment_deal"},
		{"Fitch downgrades Pakistan credit rating outlook", "credit_rating"},
		{"Pakistan textile exports declined as export volume fell", "exports"},
		{"Cement dispatches rise in November", "sector_output"},
		{"Systems Limited announces quarterly results, net profit up, cash dividend declared", "fundamentals"},
		{"Reportedly, a big acquisition is rumoured, sources say", "rumour"},
		{"Brokerage sets target price with buy rating", "analyst_report"},
		{"KSE 100 index closed higher with strong trading volume", "market_movement"},
		{"Floods damage cotton crop across Sindh", "weather"},
		{"Gas shortage forces industry load shedding in Punjab", "energy_supply"},
	}
	for _, tc := range tests {
		out := tag(t, tc.headline)
		if !hasTag(out, tc.wantTag) {
			t.Errorf("%q: tags %v missing %q", tc.headline, out.Tags, tc.wantTag)
		}
	}
}

func TestTaggerStockSpecificAnyCompany(t *testing.T) {
	// Registry company: ticker + sector known.
	out := tag(t, "Systems Limited lays off employees amid restructuring")
	if !hasTag(out, "company:sys") || !hasTag(out, "layoffs") {
		t.Fatalf("tags = %v, want company:sys + layoffs", out.Tags)
	}
	if len(out.Entities) != 1 || out.Entities[0].Ticker != "SYS" || out.Entities[0].Sector != SectorIT {
		t.Fatalf("entities = %+v", out.Entities)
	}

	// Unknown company: generic extraction still recognises it (any stock).
	out = tag(t, "Zorawar Textile Mills announces export orders loss")
	found := false
	for _, e := range out.Entities {
		if strings.Contains(e.Name, "Zorawar") && e.Sector == SectorTextile {
			found = true
		}
	}
	if !found {
		t.Fatalf("generic company not extracted: %+v", out.Entities)
	}

	// Longest registry name wins.
	entities := DetectCompanies("Engro Fertilizers announces plant shutdown")
	if len(entities) != 1 || entities[0].Ticker != "EFERT" {
		t.Fatalf("DetectCompanies = %+v, want only EFERT", entities)
	}
}

func TestHTTPTaggerAndFallback(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"tags":["custom"],"entities":[{"kind":"company","name":"Systems Limited","ticker":"sys"}]}`))
	}))
	defer server.Close()

	tagger := FallbackTagger{
		Primary:  HTTPTagger{URL: server.URL, APIKey: "test-key"},
		Fallback: RuleTagger{},
	}
	out, err := tagger.Tag(context.Background(), Signal{Headline: "anything"})
	if err != nil || !hasTag(out, "custom") || len(out.Entities) != 1 || out.Entities[0].Ticker != "SYS" {
		t.Fatalf("http tagger out=%+v err=%v", out, err)
	}

	broken := FallbackTagger{
		Primary:  HTTPTagger{URL: server.URL, APIKey: "wrong"},
		Fallback: RuleTagger{},
	}
	out, err = broken.Tag(context.Background(), Signal{Headline: "SBP cuts policy rate"})
	if err != nil || !hasTag(out, "monetary_policy") {
		t.Fatalf("fallback rules not used: %+v err=%v", out, err)
	}
}

func TestContentHashIgnoresSourceForCrossFeedDedupe(t *testing.T) {
	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	a := ContentHashFor("dawn_business", "https://example.com/story", "SBP cuts policy rate", published)
	b := ContentHashFor("tribune_business", "https://example.com/story", "SBP cuts policy rate", published)
	if a != b {
		t.Fatal("same article via two feeds must hash identically")
	}
}
