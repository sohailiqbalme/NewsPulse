package newspulse

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Tagging is the factual labelling of one Signal: topic tags and the
// companies mentioned. It deliberately contains NO direction, confidence
// or recommendation — newspulse collects evidence; the project consuming
// the API decides what any of it means.
type Tagging struct {
	Tags     []string `json:"tags"`
	Entities []Entity `json:"entities"`
}

// Tagger labels a Signal with factual tags/entities. Implementations must
// be safe for concurrent use.
type Tagger interface {
	Tag(ctx context.Context, sig Signal) (Tagging, error)
}

// TaggerFunc adapts a plain function to the Tagger interface.
type TaggerFunc func(ctx context.Context, sig Signal) (Tagging, error)

// Tag implements Tagger.
func (f TaggerFunc) Tag(ctx context.Context, sig Signal) (Tagging, error) {
	return f(ctx, sig)
}

// FallbackTagger tries Primary and falls back to Fallback on error, so an
// optional HTTP/LLM tagger outage degrades to rules, never a stall.
type FallbackTagger struct {
	Primary  Tagger
	Fallback Tagger
}

// Tag implements Tagger.
func (t FallbackTagger) Tag(ctx context.Context, sig Signal) (Tagging, error) {
	if t.Primary != nil {
		out, err := t.Primary.Tag(ctx, sig)
		if err == nil {
			return normalizeTagging(out), nil
		}
		if t.Fallback == nil {
			return Tagging{}, err
		}
	}
	if t.Fallback == nil {
		return Tagging{Tags: []string{}, Entities: []Entity{}}, nil
	}
	out, err := t.Fallback.Tag(ctx, sig)
	if err != nil {
		return Tagging{}, err
	}
	return normalizeTagging(out), nil
}

func normalizeTagging(in Tagging) Tagging {
	out := Tagging{Tags: []string{}, Entities: []Entity{}}
	seen := map[string]bool{}
	for _, tag := range in.Tags {
		tag = strings.ToLower(strings.TrimSpace(tag))
		if tag == "" || seen[tag] {
			continue
		}
		seen[tag] = true
		out.Tags = append(out.Tags, tag)
	}
	seenEntity := map[string]bool{}
	for _, e := range in.Entities {
		e.Kind = strings.ToLower(strings.TrimSpace(e.Kind))
		if e.Kind == "" {
			e.Kind = "company"
		}
		e.Name = collapseSpace(e.Name)
		e.Ticker = strings.ToUpper(strings.TrimSpace(e.Ticker))
		e.Sector = strings.ToUpper(strings.TrimSpace(e.Sector))
		if e.Name == "" && e.Ticker == "" {
			continue
		}
		key := e.Kind + "|" + strings.ToLower(e.Name) + "|" + e.Ticker
		if seenEntity[key] {
			continue
		}
		seenEntity[key] = true
		out.Entities = append(out.Entities, e)
	}
	return out
}

// topicRule is one factual topic: if any keyword appears, its tags apply.
// No polarity, no direction — the same tags apply whether the news is
// good, bad or neutral for a stock.
type topicRule struct {
	name     string
	tags     []string
	keywords []string
}

var topicRules = []topicRule{
	{name: "monetary policy", tags: []string{"monetary_policy", "sbp"}, keywords: []string{
		"monetary policy", "policy rate", "sbp", "state bank", "mpc",
		"interest rate", "discount rate", "benchmark rate",
	}},
	{name: "IMF/ADB program", tags: []string{"imf", "external_financing"}, keywords: []string{
		"imf", "international monetary fund", "extended fund facility",
		"staff level agreement", "staff-level agreement", "tranche",
		"adb", "asian development bank", "world bank",
	}},
	{name: "tax and tariff", tags: []string{"tax", "tariff", "fbr"}, keywords: []string{
		"fbr", "federal board of revenue", "sales tax", "income tax",
		"withholding tax", "customs duty", "regulatory duty", "tariff",
		"tax rate", "super tax", "gst", "excise duty",
	}},
	{name: "exchange rate", tags: []string{"fx", "pkr"}, keywords: []string{
		"rupee", "pkr", "usd pkr", "dollar rate", "exchange rate", "devaluation",
		"devalued", "currency depreciation",
		"interbank", "open market dollar",
	}},
	{name: "oil and fuel prices", tags: []string{"oil", "fuel_prices"}, keywords: []string{
		"brent", "crude", "oil price", "oil prices", "petrol price",
		"diesel price", "fuel price", "fuel prices", "petroleum prices",
		"ogra",
	}},
	{name: "circular debt and power tariff", tags: []string{"circular_debt", "power_tariff"}, keywords: []string{
		"circular debt", "nepra", "power tariff", "electricity tariff",
		"electricity price", "power sector", "ipp", "ipps", "discos",
		"capacity payment", "capacity payments",
	}},
	{name: "fertilizer and urea", tags: []string{"fertilizer", "urea"}, keywords: []string{
		"urea", "fertilizer", "fertiliser", "dap price", "gas tariff",
		"feedstock gas",
	}},
	{name: "cotton and textile inputs", tags: []string{"cotton", "textile_inputs"}, keywords: []string{
		"cotton price", "cotton prices", "cotton crop", "cotton import",
		"yarn price",
	}},
	{name: "cement and coal inputs", tags: []string{"cement", "coal"}, keywords: []string{
		"cement price", "cement prices", "cement dispatch", "cement dispatches",
		"coal price", "coal prices", "construction activity", "psdp",
	}},
	{name: "inflation and reserves", tags: []string{"inflation", "reserves"}, keywords: []string{
		"inflation", "cpi", "foreign exchange reserves", "forex reserves",
		"current account", "remittances", "trade deficit", "exports",
		"imports",
	}},
	{name: "layoffs and restructuring", tags: []string{"layoffs", "restructuring"}, keywords: []string{
		"layoff", "layoffs", "lays off", "laid off", "laying off", "job cuts", "downsizing", "retrenchment",
		"workforce reduction", "plant closure", "factory closure",
		"restructuring plan", "voluntary separation", "golden handshake",
		"hiring freeze", "jobs created", "new jobs",
	}},
	{name: "investment deals and M&A", tags: []string{"investment_deal", "mna", "fdi"}, keywords: []string{
		"acquisition", "acquires", "acquire", "merger", "takeover",
		"buyout", "joint venture", "investment deal", "investment agreement",
		"foreign direct investment", "fdi", "stake purchase", "divestment",
		"strategic investment", "funding round", "raises funding",
	}},
	{name: "trade and sanctions", tags: []string{"trade", "sanctions"}, keywords: []string{
		"trade deficit", "trade surplus", "trade war", "sanctions",
		"export ban", "import ban", "anti dumping", "trade agreement",
		"free trade agreement", "gsp plus", "tariff war",
	}},
	{name: "credit rating and sovereign risk", tags: []string{"credit_rating", "sovereign_risk"}, keywords: []string{
		"credit rating", "rating upgrade", "rating downgrade",
		"sovereign rating", "default risk", "debt restructuring",
		"moody", "fitch", "standard and poor",
	}},
	{name: "company distress", tags: []string{"distress", "bankruptcy"}, keywords: []string{
		"bankruptcy", "insolvency", "debt default", "winding up",
		"delisting", "liquidation", "going concern", "market cap loss",
		"value erosion", "shareholders wipeout",
	}},
	{name: "energy supply disruption", tags: []string{"energy_supply", "load_shedding"}, keywords: []string{
		"gas shortage", "load shedding", "power outage", "rlng",
		"lng cargo", "fuel shortage", "gas supply cut", "electricity shortage",
	}},
	{name: "politics and security", tags: []string{"politics", "security"}, keywords: []string{
		"election", "political instability", "protest", "strike",
		"terrorist attack", "terror attack", "ceasefire", "curfew",
		"government collapse", "no confidence",
	}},
	{name: "weather and climate shocks", tags: []string{"weather", "climate"}, keywords: []string{
		"flood", "floods", "drought", "monsoon", "heatwave",
		"earthquake", "crop damage", "climate shock", "water shortage",
	}},
	{name: "regulation and enforcement", tags: []string{"regulation", "enforcement"}, keywords: []string{
		"secp", "competition commission", "ccp", "penalty imposed",
		"fine imposed", "regulatory action", "anti trust", "cartel",
		"price fixing", "show cause notice",
	}},
	{name: "company operations", tags: []string{"company_operations"}, keywords: []string{
		"plant shutdown", "factory fire", "plant fire", "production halted",
		"production suspended", "operations suspended", "contract awarded",
		"contract terminated", "order cancelled", "export orders",
		"capacity expansion", "new plant", "ceo resigns", "chief executive resigns",
		"licence cancelled", "license cancelled", "product recall",
		"workers strike", "employees strike",
	}},
	{name: "exports and imports volume", tags: []string{"exports", "trade_volume"}, keywords: []string{
		"textile exports", "export sector", "exports declined",
		"exports fell", "exports dropped", "exports grew", "exports rose",
		"export volume", "export earnings", "rice exports", "it exports",
		"pharma exports", "leather exports", "sports goods exports",
		"imports declined", "import bill",
	}},
	{name: "sector production and sales", tags: []string{"sector_output"}, keywords: []string{
		"cement dispatches", "cement sales", "auto sales", "car sales",
		"vehicle sales", "fertilizer offtake", "urea offtake",
		"cotton arrivals", "sugar production", "large scale manufacturing",
		"lsm growth", "industrial production", "oil production",
		"gas production", "power generation", "tractor sales",
		"motorcycle sales", "bank deposits", "private sector credit",
	}},
	{name: "budget and privatisation", tags: []string{"budget", "privatisation"}, keywords: []string{
		"federal budget", "budget deficit", "privatisation", "privatization",
		"sovereign sukuk", "eurobond", "t bill", "t-bill", "pib auction",
	}},
	{name: "fundamentals and results", tags: []string{"fundamentals", "results"}, keywords: []string{
		"quarterly results", "annual results", "financial results", "net profit", "profit after tax", "earnings per share", "eps", "dividend", "cash dividend", "bonus shares", "rights issue", "share buyback", "board meeting", "revenue grew", "revenue declined", "gross profit", "operating profit", "loss after tax", "unconsolidated", "consolidated results",
	}},
	{name: "rumour and speculation", tags: []string{"rumour", "unconfirmed"}, keywords: []string{
		"reportedly", "rumour", "rumours", "rumor", "rumors", "unconfirmed", "sources say", "speculation", "speculated", "allegedly", "market talk", "buzz",
	}},
	{name: "analyst and brokerage reports", tags: []string{"analyst_report"}, keywords: []string{
		"target price", "brokerage", "analysts expect", "research report", "buy rating", "sell rating", "hold rating", "overweight", "underweight", "price target",
	}},
	{name: "market movement", tags: []string{"market_movement"}, keywords: []string{
		"kse 100", "kse100", "benchmark index", "index closed", "index gained", "index lost", "points higher", "points lower", "trading volume", "market capitalisation", "market capitalization",
	}},
	{name: "corporate actions and governance", tags: []string{"corporate_action"}, keywords: []string{
		"annual general meeting", "agm", "extraordinary general meeting", "egm", "chief executive officer", "ceo appointed", "chairman appointed", "director resigned", "auditor", "shareholding", "sponsor shares", "free float",
	}},
}

// RuleTagger is the deterministic keyword tagger. Companies come from the
// registry (seed dictionary by default) PLUS generic extraction, so any
// company — listed in the dictionary or not — can be recognised.
type RuleTagger struct {
	// Registry optionally overrides the seed company dictionary. Build one
	// with NewCompanyRegistry(seed, extra...) to cover any stock universe.
	Registry *CompanyRegistry
}

// Tag implements Tagger.
func (t RuleTagger) Tag(_ context.Context, sig Signal) (Tagging, error) {
	text := normalizeText(sig.Headline + " " + sig.Summary)
	tags := []string{}
	seen := map[string]bool{}
	add := func(tag string) {
		if !seen[tag] {
			seen[tag] = true
			tags = append(tags, tag)
		}
	}
	for _, topic := range topicRules {
		if len(matchedKeywords(text, topic.keywords)) > 0 {
			for _, tag := range topic.tags {
				add(tag)
			}
		}
	}
	// Feed-provided categories are evidence too; keep them as tags.
	for _, cat := range sig.Categories {
		add("category:" + strings.ReplaceAll(strings.TrimSpace(normalizeText(cat)), " ", "_"))
	}
	registry := t.Registry
	if registry == nil {
		registry = DefaultRegistry()
	}
	entities := registry.Detect(sig.Headline + " " + sig.Summary)
	for _, e := range entities {
		if e.Ticker != "" {
			add("company:" + strings.ToLower(e.Ticker))
		}
	}
	sort.Strings(tags)
	return normalizeTagging(Tagging{Tags: tags, Entities: entities}), nil
}

// HTTPTagger delegates tagging to an HTTP endpoint (e.g. an LLM service):
// POST {"headline","summary","source","url"} and expect
// {"tags":[...],"entities":[{"kind":"company","name":"...","ticker":"SYS"}]}.
// Layer it over RuleTagger with FallbackTagger.
type HTTPTagger struct {
	URL     string
	APIKey  string
	Client  *http.Client
	Timeout time.Duration
}

// Tag implements Tagger.
func (t HTTPTagger) Tag(ctx context.Context, sig Signal) (Tagging, error) {
	if strings.TrimSpace(t.URL) == "" {
		return Tagging{}, fmt.Errorf("newspulse: HTTP tagger URL is empty")
	}
	timeout := t.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	payload, err := json.Marshal(map[string]string{
		"headline": sig.Headline, "summary": sig.Summary,
		"source": sig.Source, "url": sig.URL,
	})
	if err != nil {
		return Tagging{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.URL, bytes.NewReader(payload))
	if err != nil {
		return Tagging{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+t.APIKey)
	}
	client := t.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return Tagging{}, fmt.Errorf("newspulse: HTTP tagger: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return Tagging{}, fmt.Errorf("newspulse: HTTP tagger status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out Tagging
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return Tagging{}, fmt.Errorf("newspulse: decode HTTP tagger response: %w", err)
	}
	return normalizeTagging(out), nil
}

func normalizeText(s string) string {
	var b strings.Builder
	b.WriteByte(' ')
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte(' ')
		}
	}
	b.WriteByte(' ')
	return collapseSpace(b.String()) + " "
}

func matchedKeywords(normalizedText string, keywords []string) []string {
	padded := " " + normalizedText
	var matched []string
	for _, kw := range keywords {
		kw = strings.TrimSpace(normalizeText(kw))
		if kw == "" {
			continue
		}
		if strings.Contains(padded, " "+kw+" ") {
			matched = append(matched, kw)
		}
	}
	return matched
}

// genericCompanyPattern extracts company-like names for ANY stock, not
// just dictionary entries: capitalised name + company suffix.
var genericCompanyPattern = regexp.MustCompile(
	`\b([A-Z][A-Za-z&.'-]+(?:\s+(?:[A-Z][A-Za-z&.'-]+|of|and|the)){0,4}?)\s+` +
		`(Limited|Ltd\.?|Bank|Cement|Textile Mills|Fertilizer|Fertilisers|Pharmaceuticals|Laboratories|Industries|Corporation|Holdings|Energy|Power|Steel|Sugar Mills|Foods|Technologies|Systems|Motors|Refinery|Petroleum|Gas Company|Insurance|Securities|Capital|Ventures|Digital|Networks|Telecom)\b`)

var suffixSectors = map[string]string{
	"bank": SectorBanking, "cement": SectorCement, "textile mills": SectorTextile,
	"fertilizer": SectorFertilizer, "fertilisers": SectorFertilizer,
	"pharmaceuticals": SectorPharma, "laboratories": SectorPharma,
	"steel": SectorSteel, "sugar mills": SectorSugar, "motors": SectorAuto,
	"refinery": SectorOilGas, "petroleum": SectorOilGas, "gas company": SectorOilGas,
	"power": SectorPowerIPP, "technologies": SectorIT, "systems": SectorIT,
	"digital": SectorIT, "networks": SectorIT, "telecom": SectorIT,
}

// ExtractGenericCompanies finds company-like names in original-case text.
func ExtractGenericCompanies(text string) []Entity {
	var out []Entity
	seen := map[string]bool{}
	for _, m := range genericCompanyPattern.FindAllStringSubmatch(text, -1) {
		name := collapseSpace(m[1] + " " + m[2])
		// Trim leading sentence words that are not part of a name.
		for _, prefix := range []string{"The ", "A ", "An ", "Pakistan's ", "Govt "} {
			name = strings.TrimPrefix(name, prefix)
		}
		if len(strings.Fields(name)) < 2 || strings.Contains(name, ". ") {
			continue
		}
		// Reject headline fragments that merely end in a suffix word.
		first := strings.Fields(name)[0]
		switch first {
		case "FBR", "SBP", "IMF", "Govt", "PM", "Will", "When", "How", "Why":
			continue
		}
		key := strings.ToLower(name)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, Entity{
			Kind:   "company",
			Name:   name,
			Sector: suffixSectors[strings.ToLower(m[2])],
		})
	}
	return out
}
