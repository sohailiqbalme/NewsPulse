// Command embed_library shows another Go project importing pkg/newspulse
// directly — no newspulsed service required. It polls one feed, tags and
// stores every item as evidence, then prints items for a chosen company
// or tag. newspulse makes no judgement; this program just displays.
//
// Usage:
//
//	go run ./examples/embed_library -feed https://www.dawn.com/feeds/business -company SYS
//	go run ./examples/embed_library -feed https://www.dawn.com/feeds/business -tag layoffs
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/sohailiqbalme/NewsPulse/pkg/newspulse"
)

func main() {
	feedURL := flag.String("feed", os.Getenv("NEWSPULSE_EXAMPLE_FEED"),
		"RSS/Atom feed URL")
	company := flag.String("company", "", "ticker or company-name substring to filter by")
	tag := flag.String("tag", "", "exact tag to filter by, e.g. layoffs or fundamentals")
	flag.Parse()

	if *feedURL == "" {
		log.Fatal("set -feed or NEWSPULSE_EXAMPLE_FEED to a verified publisher RSS URL")
	}

	source, err := newspulse.NewRSSSource(
		newspulse.SourceConfig{
			Name: "example_rss", URL: *feedURL, Kind: "rss",
			Type: newspulse.SourceTypeNews,
		},
		newspulse.WithRobotsChecker(newspulse.DefaultRobotsChecker(nil, "")),
	)
	if err != nil {
		log.Fatal(err)
	}

	store := newspulse.NewMemoryStore()
	engine := newspulse.NewEngine(
		newspulse.WithSources(source),
		newspulse.WithTagger(newspulse.RuleTagger{}),
		newspulse.WithStore(store),
		newspulse.WithPollInterval(5*time.Minute),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	inserted, err := engine.RunOnce(ctx)
	if err != nil {
		log.Fatalf("poll: %v", err)
	}
	fmt.Printf("ingested %d new signal(s)\n", inserted)

	signals, _, err := store.List(ctx, newspulse.Filter{
		Company: *company,
		Tag:     *tag,
		Limit:   20,
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, sig := range signals {
		companies := []string{}
		for _, e := range sig.Entities {
			label := e.Name
			if e.Ticker != "" {
				label += " (" + e.Ticker + ")"
			}
			companies = append(companies, label)
		}
		fmt.Printf("[%s/%s] %s\n  tags: %s\n  companies: %s\n  evidence: %s\n",
			sig.Source, sig.SourceType, sig.Headline,
			strings.Join(sig.Tags, ", "), strings.Join(companies, ", "), sig.URL)
	}
	if len(signals) == 0 {
		fmt.Println("no matching signals in this poll")
	}
}
