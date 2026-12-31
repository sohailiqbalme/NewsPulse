# Catalyst sources — evidence registry

Every feed wired into [`config.example.yaml`](config.example.yaml) was
**live-fetched and verified on 2026-12-31**: HTTP 200, parseable RSS with
current items, and `robots.txt` checked for the feed path. The sample
article under each source is the newest item seen during verification —
that link is the evidence the feed was real and current. At runtime every
stored signal carries its own article `url` as evidence, plus the source
name; the publisher homepage below is the main source link for provenance.

Re-verify periodically: publisher feed URLs drift, move behind paywalls,
or start blocking. A feed that begins returning 403/429 is backed off
automatically, never hammered. Headlines, short excerpts and links only —
no full article text, no AI training use (several publishers' robots.txt
explicitly forbids training crawlers; newspulse is not one).

## What moves stocks indirectly — and where we watch it

| Factor | Examples | Watched via |
| --- | --- | --- |
| Monetary policy | SBP/MPC rate cut/hike/hold | Dawn/Tribune/Geo Business, PBS |
| IMF/ADB/World Bank | tranche, staff-level agreement, delay | Dawn/Tribune/Geo Business |
| Tax & tariffs | FBR, sales tax, customs/regulatory duty | Dawn/Tribune/Geo Business |
| Currency | rupee devaluation/appreciation, USD/PKR | Geo Business, FXStreet, Investing Economy |
| Energy | Brent, petrol/diesel, circular debt, NEPRA, load shedding | Investing Commodities, CNBC Economy, Dawn Business |
| Commodities | urea, cotton, coal, cement, gold | Investing Commodities, Dawn/Tribune Business |
| Layoffs & restructuring | job cuts, plant closure, downsizing | Guardian Business, TechCrunch, Dawn/Tribune Business |
| Investment deals / M&A / FDI | acquisition, joint venture, stake purchase, funding | Crunchbase News, TechCrunch, Arab News, Dawn Business |
| Company distress / devaluation | bankruptcy, debt default, delisting, value erosion | Dawn/Tribune Business, Guardian Business |
| Trade | trade deficit/surplus, sanctions, export/import bans, GSP+ | Geo Business, PBS, Investing Economy |
| Credit rating / sovereign risk | Fitch/Moody's upgrade/downgrade, default risk | Dawn/Tribune Business, CNBC Economy |
| Politics & security | elections, protests, strikes, attacks, ceasefire | Dawn Pakistan, Tribune Pakistan |
| Weather & climate | floods, drought, monsoon, crop damage | Dawn Pakistan, Tribune Pakistan |
| Regulation | SECP/CCP penalties, cartel/price-fixing action | Dawn/Tribune Business |
| Global risk appetite | Fed, China factory data, US/EU markets | CNBC, MarketWatch, BBC, Guardian, Economic Times |

## Verified feeds (enabled by default)

### Pakistan business / macro

- **Dawn Business** (`dawn_business`) — main source: https://www.dawn.com/business
  Feed: https://www.dawn.com/feeds/business · 30 items · robots: feed path allowed for `*` (AI-training bots disallowed; we do not train)
  Evidence (31 Dec 2026): [Trump signs legislation to ban Chinese cars through at least 2042](https://www.dawn.com/news/2054963/trump-signs-legislation-to-ban-chinese-cars-through-at-least-2042)
- **Express Tribune Business** (`tribune_business`) — main source: https://tribune.com.pk/business
  Feed: https://tribune.com.pk/feed/business · 25 items · robots: allow all
  Evidence (30 Dec 2026): [GDP grows 3.84% in first quarter](https://tribune.com.pk/story/2648187/gdp-grows-384-in-first-quarter)
- **Geo News Business** (`geo_business`) — main source: https://www.geo.tv/business
  Feed: https://www.geo.tv/rss/1/3 · 20 items · robots: allow all
  Evidence (31 Dec 2026): [Pakistan's trade deficit widens to $15.5bn as imports grow faster than exports](https://www.geo.tv/latest/697113-pakistans-trade-deficit-widens-to-155bn-as-imports-outpace-exports)
- **Pakistan Bureau of Statistics** (`pbs_official`) — main source: https://www.pbs.gov.pk/
  Feed: https://www.pbs.gov.pk/feed/ · 10 items · robots: allow all · official inflation/GDP/trade releases
  Evidence (30 Dec 2026): [National Accounts Committee (NAC) Meeting](https://www.pbs.gov.pk/national-accounts-committee-nac-meeting-2/)

### Pakistan politics / security

- **Dawn Pakistan** (`dawn_pakistan`) — main source: https://www.dawn.com/pakistan
  Feed: https://www.dawn.com/feeds/pakistan · 30 items
  Evidence (31 Dec 2026): [Record number of terrorists killed in security ops in 2026: ISPR](https://www.dawn.com/news/2054926/record-number-of-terrorists-killed-in-security-ops-in-2026-ispr)
- **Express Tribune Pakistan** (`tribune_pakistan`) — main source: https://tribune.com.pk/pakistan
  Feed: https://tribune.com.pk/feed/pakistan · 38 items
  Evidence (30 Dec 2026): [Pakistan backs Bangladesh amid strained Delhi ties](https://tribune.com.pk/story/2648220/pakistan-backs-bangladesh-amid-strained-delhi-ties)

### Global macro / markets / energy / FX

- **CNBC Economy** (`cnbc_economy`) — main source: https://www.cnbc.com/economy/
  Feed: https://www.cnbc.com/id/20910258/device/rss/rss.html · 30 items
  Evidence (31 Dec 2026): [China's factory activity contracts for a third straight month](https://www.cnbc.com/2026/12/31/chinas-factory-activity-contracts-for-a-third-straight-month.html)
- **CNBC Finance** (`cnbc_finance`) — main source: https://www.cnbc.com/finance/
  Feed: https://www.cnbc.com/id/10000664/device/rss/rss.html · 30 items
- **MarketWatch Top Stories** (`marketwatch_top`) — main source: https://www.marketwatch.com/
  Feed: https://feeds.content.dowjones.io/public/rss/mw_topstories · 10 items (HTTPS verified 2026-12-31 evening, R05; old http URL 301-redirects here)
  Evidence (31 Dec 2026): [Is the stock market open on New Year's Eve and New Year's Day?](https://www.marketwatch.com/story/is-the-stock-market-open-on-new-years-eve-and-new-years-day-8e83285c?mod=mw_rss_topstories)
- **Investing.com Economy** (`investing_economy`) — main source: https://www.investing.com/news/economy-news
  Feed: https://www.investing.com/rss/news_14.rss · 10 items
  Evidence (31 Dec 2026): [Stocks drift, dollar stands tall as AI worries loom over 2027](https://www.investing.com/news/economy-news/stocks-dip-dollar-stands-tall-as-ai-worries-loom-over-2027-5108446)
- **Investing.com Commodities** (`investing_commodities`) — main source: https://www.investing.com/news/commodities-news
  Feed: https://www.investing.com/rss/news_11.rss · 10 items
  Evidence (31 Dec 2026): [Gold heads for 4th monthly loss on hawkish Fed outlook](https://www.investing.com/news/commodities-news/gold-heads-for-4th-monthly-loss-on-hawkish-fed-outlook-set-for-annual-drops-5108418)
- **FXStreet News** (`fxstreet_news`) — main source: https://www.fxstreet.com/news
  Feed: https://www.fxstreet.com/rss/news · 30 items · robots: feed path allowed
  Evidence (31 Dec 2026): [USD/JPY Price Forecast: Trades flat while entering into new year](https://www.fxstreet.com/news/usd-jpy-price-forecast-trades-flat-while-entering-into-new-year-202612310616)
- **BBC Business** (`bbc_business`) — main source: https://www.bbc.com/business
  Feed: https://feeds.bbci.co.uk/news/business/rss.xml · 49 items (HTTPS verified 2026-12-31 evening, R05)
  Evidence (31 Dec 2026): [Trump signs legislation to ban Chinese cars from US market](https://www.bbc.co.uk/news/articles/cr622xg3x9z9o?at_medium=RSS&at_campaign=rss)
- **Guardian Business** (`guardian_business`) — main source: https://www.theguardian.com/business
  Feed: https://www.theguardian.com/business/rss · 19 items · strong layoffs/deals coverage
  Evidence (30 Dec 2026): [Gucci battles PR disaster after boss says top customers 'milked like cows'](https://www.theguardian.com/business/2026/dec/30/boss-of-gucci-owner-kering-top-customers-milk-like-cows-in-leaked-video)

### Deals / M&A / funding / layoffs

- **Crunchbase News** (`crunchbase_news`) — main source: https://news.crunchbase.com/
  Feed: https://news.crunchbase.com/feed/ · 10 items
  Evidence (30 Dec 2026): [Billion-Dollar Startup Acquisitions Surge As AI And Biotech Fuel M&A Boom](https://news.crunchbase.com/venture/billion-dollar-startup-acquisitions-surge-as-ai-biotech-boom-2026-data/)
- **TechCrunch** (`techcrunch`) — main source: https://techcrunch.com/
  Feed: https://techcrunch.com/feed/ · 20 items · layoffs/funding/deals
  Evidence (30 Dec 2026): [Is Kalshi stacked against the little guy?](https://techcrunch.com/2026/12/30/is-kalshi-stacked-against-the-little-guy/)

### Regional

- **Arab News** (`arabnews`) — main source: https://www.arabnews.com/
  Feed: https://www.arabnews.com/rss.xml · 50 items · Gulf investment, oil, remittance corridor
  Evidence (31 Dec 2026): [A defiant Netanyahu draws accusations of incitement](https://www.arabnews.com/middle-east/a-defiant-netanyahu-draws-accusations-of-incitement-with-campaign-against-his-rival-3018366)
- **Economic Times Markets** (`economictimes_markets`) — main source: https://economictimes.indiatimes.com/markets
  Feed: https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms · 50 items
  Evidence (31 Dec 2026): [India bonds buckle on last day of worst year in four](https://economictimes.indiatimes.com/markets/bonds/india-bonds-buckle-on-last-day-of-worst-year-in-four/articleshow/137189462.cms)

### Company / sector-specific news

Added 2026-12-31 for stock-level catalysts (company layoffs, plant
shutdowns, export-order losses, auto-sector sales). Named PSX companies
are tagged `company:<TICKER>` by the classifier dictionary
(`pkg/newspulse/companies.go`, ~70 large names) and filterable via
`?tag=company:SYS`.

- **ProPakistani** (`propakistani`) — main source: https://propakistani.pk/
  Feed: https://propakistani.pk/feed/ · 10 items · robots: feed path allowed
  Evidence (31 Dec 2026): [Used Cars Are Hurting Pakistan's Shrinking Car Market: PAMA](https://propakistani.pk/2026/12/31/used-cars-are-hurting-pakistans-shrinking-car-market-pama/)
- **TechJuice** (`techjuice`) — main source: https://www.techjuice.pk/
  Feed: https://www.techjuice.pk/feed/ · 15 items · robots: feed path allowed
  Evidence (31 Dec 2026): [PIA Holding Firm Gets New Name as Cabinet Panel Clears Change](https://www.techjuice.pk/pia-holding-firm-gets-new-name-as-cabinet-panel-clears-change/)
- **PakWheels Blog** (`pakwheels_blog`) — main source: https://www.pakwheels.com/blog/
  Feed: https://www.pakwheels.com/blog/feed/ · 5 items · auto-sector news
  Evidence (31 Dec 2026): [Sindh Approves Financing Structure for Karachi Port–Qayumabad Corridor](https://www.pakwheels.com/blog/karachi-port-qayumabad-corridor-financing-approved/)
- **Express Tribune Technology** (`tribune_technology`) — main source: https://tribune.com.pk/technology
  Feed: https://tribune.com.pk/feed/technology · 28 items
  Evidence (30 Dec 2026): [Cybersecurity Task Force urges public to exercise caution](https://tribune.com.pk/story/2648168/cybersecurity-task-force-urges-public-to-exercise-caution-as-it-holds-first-meeting)

## Verified but disabled by default

Broader/noisier sections, same publishers: Dawn World
(`https://www.dawn.com/feeds/world`), Tribune World
(`https://tribune.com.pk/feed/world`). Enable in config if wanted.
newspulse stores everything and judges nothing, so enabling a broad feed
means downstream filters (tag/company/source_type) do the selecting.

### Trends / press-release wire

- **Google Trends Pakistan** (`google_trends_pk`, type `trend`) — main
  source: https://trends.google.com/trending?geo=PK
  Feed: https://trends.google.com/trending/rss?geo=PK · 10 items verified
  2026-12-31. Search-trend terms, labelled trend — not news, not judged.
- **PR Newswire** (`prnewswire`, type `company`, disabled by default) —
  main source: https://www.prnewswire.com/
  Feed: https://www.prnewswire.com/rss/news-releases-list.rss · 20 items
  verified 2026-12-31. Global company press releases; noisy, opt-in.

Official-source reality check (2026-12-31): SECP, FBR, NEPRA, OGRA,
Finance/Commerce ministries, Board of Investment and the Competition
Commission publish no working public RSS at the usual paths, and SBP
returns 403. PBS is the one verified official feed; other official
decisions arrive via news publishers and are labelled `news`, honestly.
Reddit finance forums returned 404 for RSS; X/Twitter has no public RSS.
Rumour coverage therefore comes from news wording (`rumour` tag) plus
trend feeds, labelled as such — never presented as confirmed.

## Checked and NOT included (honest list, 2026-12-31)

- **Business Recorder** (https://www.brecorder.com/) — feeds exist, but the
  site returned **403** to our identifying User-Agent. Not circumvented.
  Recheck later or ask the publisher; if it opens, it is the first feed to add.
- **State Bank of Pakistan** (https://www.sbp.org.pk/) — **403**, no public
  RSS found. SBP decisions still arrive fast via Dawn/Tribune/Geo Business.
- **SAMAA** — 403. **Profit by Pakistan Today, Mettis Global, The News,
  ARY News, APP, Aaj, Daily Times, The Nation, Pakistan Observer, BOL,
  Hum News, 24NewsHD, Radio Pakistan** — no working public RSS found at
  the usual paths on verification day (errors/empty/non-feed responses).
- **Google News topic-search RSS** — works technically, but
  `news.google.com/robots.txt` is `Disallow: /` for `*`, and article links
  are Google redirects rather than publisher evidence links. Excluded on
  both grounds.
- **OilPrice.com** — feed path errored; energy is covered via Investing
  Commodities + CNBC. **Moneycontrol** feed was stale (2024 items).
- **PSX DPS announcements** — deliberately excluded (see README); opt-in
  custom adapter only, and PSX data needs a licence.

## Official disclosure adapters

- **SEC EDGAR** (`sec_edgar_example`, disabled in config) — official US
  filings via EDGAR Atom. Enable per company CIK with an identifying
  User-Agent (contact info required by SEC fair-access policy, max
  10 requests/second). This is the supported route for official company
  disclosures; there is no generic EDGAR firehose in the default config.
- **PSX announcements / market data** — not scraped: PSX's legal notice
  requires a licence for dissemination. A licensed PSX feed can be added
  as a `type: official` source once Sohail holds that licence.
- **SBP / SECP** — no working public RSS (probed 2026-12-31, SBP also
  403s the identifying User-Agent). Their decisions arrive via news
  publishers labelled `news`, never relabelled official.
