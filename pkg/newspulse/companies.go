package newspulse

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
)

// Company is one entry in the company registry: a name the tagger can
// recognise, with its ticker/sector when known. The registry is a seed,
// not a limit — generic extraction recognises any company-like name, and
// operators can load a full listed universe (see LoadCompaniesJSON).
type Company struct {
	Ticker string
	Name   string
	Sector string
	// Aliases are additional normalised name forms to match. Keep them
	// distinctive: a false company tag is worse than a missed one.
	Aliases []string
}

// SeedCompanies is the built-in starting dictionary: large, liquid PSX
// names across sectors. It is NOT the universe — any other company is
// still extracted generically, and a full registry can be loaded from a
// file. Tickers are PSX symbols; verify before relying on them (symbols
// change, e.g. after mergers).
var SeedCompanies = []Company{
	// IT / technology
	{Ticker: "SYS", Name: "Systems Limited", Sector: SectorIT, Aliases: []string{"systems ltd"}},
	{Ticker: "TRG", Name: "TRG Pakistan", Sector: SectorIT},
	{Ticker: "NETSOL", Name: "NetSol Technologies", Sector: SectorIT, Aliases: []string{"netsol"}},
	{Ticker: "AVN", Name: "Avanceon", Sector: SectorIT},
	{Ticker: "OCTOPUS", Name: "Octopus Digital", Sector: SectorIT},
	{Ticker: "AIRLINK", Name: "Air Link Communication", Sector: SectorIT, Aliases: []string{"air link"}},
	{Ticker: "TPLP", Name: "TPL Properties", Sector: SectorBroadMarket},

	// Banking
	{Ticker: "HBL", Name: "Habib Bank", Sector: SectorBanking, Aliases: []string{"habib bank limited"}},
	{Ticker: "UBL", Name: "United Bank", Sector: SectorBanking, Aliases: []string{"united bank limited"}},
	{Ticker: "MCB", Name: "MCB Bank", Sector: SectorBanking},
	{Ticker: "MEBL", Name: "Meezan Bank", Sector: SectorBanking},
	{Ticker: "BAFL", Name: "Bank Alfalah", Sector: SectorBanking},
	{Ticker: "FABL", Name: "Faysal Bank", Sector: SectorBanking},
	{Ticker: "ABL", Name: "Allied Bank", Sector: SectorBanking},
	{Ticker: "AKBL", Name: "Askari Bank", Sector: SectorBanking},
	{Ticker: "BOP", Name: "Bank of Punjab", Sector: SectorBanking},
	{Ticker: "HMB", Name: "Habib Metropolitan Bank", Sector: SectorBanking},

	// Oil & gas / energy
	{Ticker: "OGDC", Name: "Oil and Gas Development Company", Sector: SectorOilGas, Aliases: []string{"ogdc"}},
	{Ticker: "PPL", Name: "Pakistan Petroleum", Sector: SectorOilGas, Aliases: []string{"pakistan petroleum limited"}},
	{Ticker: "MARI", Name: "Mari Energies", Sector: SectorOilGas, Aliases: []string{"mari petroleum"}},
	{Ticker: "PSO", Name: "Pakistan State Oil", Sector: SectorOilGas},
	{Ticker: "APL", Name: "Attock Petroleum", Sector: SectorOilGas},
	{Ticker: "ATRL", Name: "Attock Refinery", Sector: SectorOilGas},
	{Ticker: "PRL", Name: "Pakistan Refinery", Sector: SectorOilGas},
	{Ticker: "CNERGY", Name: "Cnergyico", Sector: SectorOilGas, Aliases: []string{"byco"}},
	{Ticker: "SNGP", Name: "Sui Northern Gas", Sector: SectorOilGas, Aliases: []string{"sngpl", "sui northern"}},
	{Ticker: "SSGC", Name: "Sui Southern Gas", Sector: SectorOilGas, Aliases: []string{"ssgc", "sui southern"}},
	{Ticker: "HUBC", Name: "Hub Power", Sector: SectorPowerIPP, Aliases: []string{"hubco", "hub power company"}},
	{Ticker: "KEL", Name: "K-Electric", Sector: SectorPowerIPP, Aliases: []string{"k electric"}},
	{Ticker: "KAPCO", Name: "Kot Addu Power", Sector: SectorPowerIPP, Aliases: []string{"kapco"}},

	// Fertilizer / chemicals
	{Ticker: "ENGRO", Name: "Engro Corporation", Sector: SectorFertilizer, Aliases: []string{"engro"}},
	{Ticker: "EFERT", Name: "Engro Fertilizers", Sector: SectorFertilizer},
	{Ticker: "FFC", Name: "Fauji Fertilizer", Sector: SectorFertilizer, Aliases: []string{"fauji fertilizer company"}},
	{Ticker: "FATIMA", Name: "Fatima Fertilizer", Sector: SectorFertilizer},
	{Ticker: "EPCL", Name: "Engro Polymer", Sector: SectorFertilizer, Aliases: []string{"engro polymer and chemicals"}},
	{Ticker: "LOTCHEM", Name: "Lotte Chemical Pakistan", Sector: SectorFertilizer, Aliases: []string{"lotte chemical"}},

	// Cement / steel
	{Ticker: "LUCK", Name: "Lucky Cement", Sector: SectorCement},
	{Ticker: "DGKC", Name: "D.G. Khan Cement", Sector: SectorCement, Aliases: []string{"dg khan cement", "d g khan cement"}},
	{Ticker: "MLCF", Name: "Maple Leaf Cement", Sector: SectorCement},
	{Ticker: "PIOC", Name: "Pioneer Cement", Sector: SectorCement},
	{Ticker: "CHCC", Name: "Cherat Cement", Sector: SectorCement},
	{Ticker: "FCCL", Name: "Fauji Cement", Sector: SectorCement},
	{Ticker: "KOHC", Name: "Kohat Cement", Sector: SectorCement},
	{Ticker: "BWCL", Name: "Bestway Cement", Sector: SectorCement},
	{Ticker: "ISL", Name: "International Steels", Sector: SectorSteel},
	{Ticker: "ASTL", Name: "Amreli Steels", Sector: SectorSteel},
	{Ticker: "MUGHAL", Name: "Mughal Iron and Steel", Sector: SectorSteel, Aliases: []string{"mughal steel"}},

	// Textile / exporters
	{Ticker: "ILP", Name: "Interloop", Sector: SectorTextile, Aliases: []string{"interloop limited"}},
	{Ticker: "NML", Name: "Nishat Mills", Sector: SectorTextile},
	{Ticker: "NCL", Name: "Nishat Chunian", Sector: SectorTextile},
	{Ticker: "GATM", Name: "Gul Ahmed Textile", Sector: SectorTextile, Aliases: []string{"gul ahmed"}},
	{Ticker: "KTML", Name: "Kohinoor Textile Mills", Sector: SectorTextile},

	// Auto
	{Ticker: "INDU", Name: "Indus Motor", Sector: SectorAuto, Aliases: []string{"indus motor company", "toyota indus"}},
	{Ticker: "ATLH", Name: "Atlas Honda", Sector: SectorAuto},
	{Ticker: "HCAR", Name: "Honda Atlas Cars", Sector: SectorAuto, Aliases: []string{"honda atlas"}},
	{Ticker: "MTL", Name: "Millat Tractors", Sector: SectorAuto},
	{Ticker: "SAZEW", Name: "Sazgar Engineering", Sector: SectorAuto, Aliases: []string{"sazgar"}},
	{Ticker: "PAKT", Name: "Pakistan Suzuki", Sector: SectorAuto, Aliases: []string{"pak suzuki", "pakistan suzuki motor"}},
	{Ticker: "GHNL", Name: "Ghandhara Industries", Sector: SectorAuto, Aliases: []string{"ghandhara"}},

	// Food / pharma / consumer
	{Ticker: "NESTLE", Name: "Nestle Pakistan", Sector: SectorBroadMarket, Aliases: []string{"nestlé pakistan"}},
	{Ticker: "UNITY", Name: "Unity Foods", Sector: SectorSugar},
	{Ticker: "FFL", Name: "Fauji Foods", Sector: SectorBroadMarket},
	{Ticker: "NATF", Name: "National Foods", Sector: SectorBroadMarket},
	{Ticker: "SEARL", Name: "Searle Pakistan", Sector: SectorPharma, Aliases: []string{"the searle"}},
	{Ticker: "AGP", Name: "AGP Limited", Sector: SectorPharma, Aliases: []string{"agp pharma"}},
	{Ticker: "HINOON", Name: "Highnoon Laboratories", Sector: SectorPharma, Aliases: []string{"highnoon"}},
	{Ticker: "ABOT", Name: "Abbott Laboratories Pakistan", Sector: SectorPharma, Aliases: []string{"abbott pakistan"}},
	{Ticker: "PKGS", Name: "Packages Limited", Sector: SectorBroadMarket, Aliases: []string{"packages ltd"}},

	// Telecom / other large names
	{Ticker: "PTC", Name: "Pakistan Telecommunication", Sector: SectorIT, Aliases: []string{"ptcl"}},
	{Ticker: "AHCL", Name: "Arif Habib Corporation", Sector: SectorBanking, Aliases: []string{"arif habib"}},
	{Ticker: "PIAHCL", Name: "PIA Holding", Sector: SectorBroadMarket, Aliases: []string{"pia holding company", "pakistan international airlines"}},
}

// CompanyRegistry recognises companies in text: registry entries first
// (known ticker/sector), then generic extraction for any other
// company-like name, so coverage is not limited to the seed dictionary.
type CompanyRegistry struct {
	companies []Company
}

// NewCompanyRegistry builds a registry from the given companies. Pass
// SeedCompanies plus your own universe, or only your universe.
func NewCompanyRegistry(companies ...Company) *CompanyRegistry {
	return &CompanyRegistry{companies: append([]Company(nil), companies...)}
}

var (
	defaultRegistryOnce sync.Once
	defaultRegistry     *CompanyRegistry
)

// DefaultRegistry returns the shared seed registry.
func DefaultRegistry() *CompanyRegistry {
	defaultRegistryOnce.Do(func() {
		defaultRegistry = NewCompanyRegistry(SeedCompanies...)
	})
	return defaultRegistry
}

// LoadCompaniesJSON reads a company universe from JSON:
// [{"ticker":"SYS","name":"Systems Limited","sector":"IT","aliases":["systems ltd"]}].
// This is how an operator covers EVERY listed stock without code changes.
func LoadCompaniesJSON(r io.Reader) ([]Company, error) {
	var companies []Company
	if err := json.NewDecoder(io.LimitReader(r, 16<<20)).Decode(&companies); err != nil {
		return nil, fmt.Errorf("newspulse: decode companies JSON: %w", err)
	}
	for i, c := range companies {
		if strings.TrimSpace(c.Name) == "" {
			return nil, fmt.Errorf("newspulse: companies[%d] has no name", i)
		}
	}
	return companies, nil
}

// Detect returns company entities mentioned in text (headline + summary).
// Registry matches carry ticker/sector; generic matches carry the name
// (and a suffix-derived sector when obvious). Longest registry names win
// so "Engro Fertilizers" is EFERT, not also ENGRO.
func (r *CompanyRegistry) Detect(text string) []Entity {
	normalised := " " + normalizeText(text) + " "
	type candidate struct {
		company Company
		form    string
	}
	var candidates []candidate
	for _, c := range r.companies {
		forms := append([]string{c.Name}, c.Aliases...)
		for _, f := range forms {
			candidates = append(candidates, candidate{c, strings.TrimSpace(normalizeText(f))})
		}
	}
	for i := 0; i < len(candidates); i++ {
		for j := i + 1; j < len(candidates); j++ {
			if len(candidates[j].form) > len(candidates[i].form) {
				candidates[i], candidates[j] = candidates[j], candidates[i]
			}
		}
	}
	claimed := make([]bool, len(normalised))
	seen := map[string]bool{}
	var found []Entity
	for _, cand := range candidates {
		if cand.form == "" || seen[cand.company.Ticker] {
			continue
		}
		needle := " " + cand.form + " "
		idx := strings.Index(normalised, needle)
		if idx < 0 {
			continue
		}
		overlap := false
		for k := idx; k < idx+len(needle) && k < len(claimed); k++ {
			if claimed[k] {
				overlap = true
				break
			}
		}
		if overlap {
			continue
		}
		for k := idx; k < idx+len(needle) && k < len(claimed); k++ {
			claimed[k] = true
		}
		seen[cand.company.Ticker] = true
		found = append(found, Entity{
			Kind: "company", Name: cand.company.Name,
			Ticker: cand.company.Ticker, Sector: cand.company.Sector,
		})
	}
	// Generic extraction for any company not in the registry.
	for _, e := range ExtractGenericCompanies(text) {
		duplicate := false
		for _, existing := range found {
			if strings.EqualFold(existing.Name, e.Name) ||
				strings.Contains(strings.ToLower(existing.Name), strings.ToLower(e.Name)) ||
				strings.Contains(strings.ToLower(e.Name), strings.ToLower(existing.Name)) {
				duplicate = true
				break
			}
		}
		if !duplicate {
			found = append(found, e)
		}
	}
	return found
}

// DetectCompanies is a convenience wrapper over the default registry.
func DetectCompanies(text string) []Entity {
	return DefaultRegistry().Detect(text)
}
