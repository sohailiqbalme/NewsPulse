package newspulse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mmcdole/gofeed/v2"
)

// DefaultUserAgent identifies newspulse to feed publishers. Operators should
// keep an identifying User-Agent (ideally with a contact URL) so publishers
// can reach them instead of silently blocking the poller.
const DefaultUserAgent = "newspulse/0.2 (+https://github.com/sohailiqbalme/NewsPulse)"

// Source is one catalyst feed. Implementations must be safe for sequential
// Fetch calls from a single Engine goroutine; the Engine never fetches the
// same source concurrently.
type Source interface {
	// Name returns the stable source identifier stored on each Signal.
	Name() string
	// Fetch returns the items currently visible in the feed. Returning an
	// empty slice with a nil error means "nothing new" (for example an
	// HTTP 304). Errors are treated as backoff events by the Engine, never
	// as fatal.
	Fetch(ctx context.Context) ([]RawItem, error)
}

// RobotsChecker reports whether fetching rawURL is allowed by the site's
// robots.txt. Returning an error blocks the fetch.
type RobotsChecker func(ctx context.Context, rawURL string) error

// ErrRobotsDisallowed is returned (wrapped) when robots.txt disallows a feed.
var ErrRobotsDisallowed = errors.New("newspulse: robots.txt disallows this feed URL")

// HTTPStatusError is returned for non-200 feed responses. 403 and 429 are
// backoff events: the Engine slows down instead of crashing.
type HTTPStatusError struct {
	// StatusCode is the HTTP status returned by the publisher.
	StatusCode int
	// URL is the feed URL that was fetched.
	URL string
}

// Error implements the error interface.
func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("newspulse: feed %s returned HTTP %d", e.URL, e.StatusCode)
}

// sensitiveQueryParams are query keys whose values must never reach logs
// or errors (R01, OWASP logging guidance).
var sensitiveQueryParams = map[string]bool{
	"token": true, "access_token": true, "api_key": true, "apikey": true,
	"key": true, "password": true, "passwd": true, "secret": true,
	"auth": true, "authorization": true, "signature": true, "sig": true,
	"session": true, "sessionid": true, "credential": true, "private_key": true,
}

// RedactURL strips credentials (userinfo) and sensitive query parameter
// values from a URL so feed URLs can be logged safely (S07/R01).
// Unparseable URLs return a fixed placeholder.
func RedactURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return "<invalid-url>"
	}
	u.User = nil
	q := u.Query()
	for key := range q {
		if sensitiveQueryParams[strings.ToLower(key)] {
			q.Set(key, "REDACTED")
		}
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// sanitizeErr returns an error whose message has every occurrence of the
// raw feed URL (and its sensitive parts) replaced by the redacted form.
// Wrapped transport errors embed the full URL, query token included.
func sanitizeErr(err error, rawURL string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	msg = strings.ReplaceAll(msg, rawURL, RedactURL(rawURL))
	if u, perr := url.Parse(rawURL); perr == nil {
		if u.User != nil {
			if pw, ok := u.User.Password(); ok && pw != "" {
				msg = strings.ReplaceAll(msg, pw, "REDACTED")
			}
		}
		for key, vals := range u.Query() {
			if sensitiveQueryParams[strings.ToLower(key)] {
				for _, v := range vals {
					if v != "" {
						msg = strings.ReplaceAll(msg, v, "REDACTED")
					}
				}
			}
		}
	}
	if msg == err.Error() {
		return err
	}
	return errors.New(msg)
}

// isBlockedIP reports whether ip is private, loopback, link-local or
// otherwise not a public destination (SSRF guard, S06). The cloud
// metadata address 169.254.169.254 is link-local and always blocked
// unless private feeds are explicitly allowed.
func isBlockedIP(ip net.IP) bool {
	return ip == nil || ip.IsLoopback() || ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified()
}

// validateFeedURL enforces scheme and destination rules for a feed URL.
func validateFeedURL(raw string, allowPrivate bool) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("newspulse: invalid feed URL %q", RedactURL(raw))
	}
	if !allowPrivate {
		if ip := net.ParseIP(u.Hostname()); ip != nil && isBlockedIP(ip) {
			return fmt.Errorf("newspulse: feed URL %q resolves to a non-public address (set allow_private for local feeds)", RedactURL(raw))
		}
	}
	return nil
}

// guardedClient builds an HTTP client with redirect limits, per-redirect
// destination validation, and a dialer that rejects non-public resolved
// IPs (DNS-rebinding defence) unless private feeds are allowed.
func guardedClient(allowPrivate bool, timeout time.Duration) *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          20,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if !allowPrivate {
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			var lastErr error
			for _, ipa := range ips {
				if isBlockedIP(ipa.IP) {
					return nil, fmt.Errorf("newspulse: %s resolves to non-public address %s (set allow_private for local feeds)", host, ipa.IP)
				}
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ipa.IP.String(), port))
				if err == nil {
					return conn, nil
				}
				lastErr = err
			}
			return nil, lastErr
		}
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("newspulse: too many feed redirects")
			}
			return validateFeedURL(req.URL.String(), allowPrivate)
		},
	}
}

// RSSSource fetches and parses one RSS/Atom feed with conditional requests
// (ETag / If-Modified-Since), jittered retry backoff on 429/5xx, and an
// optional robots.txt check hook.
type RSSSource struct {
	cfg          SourceConfig
	client       *http.Client
	allowPrivate bool
	userAgent    string
	robots       RobotsChecker
	maxRetries   int
	backoffBase  time.Duration
	backoffMax   time.Duration
	maxBodyBytes int64
	now          func() time.Time
	sleep        func(ctx context.Context, d time.Duration) error
	jitter       func() float64 // returns [0,1)
	mu           sync.Mutex
	etag         string
	lastModified string
	parser       *gofeed.Parser
}

// RSSOption customizes an RSSSource.
type RSSOption func(*RSSSource)

// WithHTTPClient sets the HTTP client used for feed and robots requests.
func WithHTTPClient(c *http.Client) RSSOption {
	return func(s *RSSSource) {
		if c != nil {
			s.client = c
		}
	}
}

// WithUserAgent overrides the User-Agent sent to the publisher.
func WithUserAgent(ua string) RSSOption {
	return func(s *RSSSource) {
		if strings.TrimSpace(ua) != "" {
			s.userAgent = ua
		}
	}
}

// WithRobotsChecker installs a robots.txt check hook run before each fetch.
// Pass DefaultRobotsChecker(nil, "") for the built-in implementation.
func WithRobotsChecker(rc RobotsChecker) RSSOption {
	return func(s *RSSSource) { s.robots = rc }
}

// WithAllowPrivateFeeds permits private/loopback feed destinations
// (local development feeds). Default false (SSRF guard, S06).
func WithAllowPrivateFeeds(allow bool) RSSOption {
	return func(s *RSSSource) { s.allowPrivate = allow }
}

// WithMaxRetries sets how many times a 429/5xx response is retried within a
// single Fetch (default 2). 403 is never retried inline.
func WithMaxRetries(n int) RSSOption {
	return func(s *RSSSource) {
		if n >= 0 {
			s.maxRetries = n
		}
	}
}

// WithBackoff sets the base and maximum jittered retry backoff.
func WithBackoff(base, max time.Duration) RSSOption {
	return func(s *RSSSource) {
		if base > 0 {
			s.backoffBase = base
		}
		if max >= base && max > 0 {
			s.backoffMax = max
		}
	}
}

// NewRSSSource builds an RSS/Atom source from config. cfg.Enabled defaults
// to true; set src.Config().Enabled = false via SetEnabled to disable it.
func NewRSSSource(cfg SourceConfig, opts ...RSSOption) (*RSSSource, error) {
	if strings.TrimSpace(cfg.Name) == "" {
		return nil, errors.New("newspulse: source name is required")
	}
	if err := validateFeedURL(cfg.URL, cfg.AllowPrivate); err != nil {
		return nil, fmt.Errorf("newspulse: source %q: %w", cfg.Name, err)
	}
	cfg.Enabled = true
	if cfg.Kind == "" {
		cfg.Kind = "rss"
	}
	s := &RSSSource{
		cfg:          cfg,
		allowPrivate: cfg.AllowPrivate,
		client:       guardedClient(cfg.AllowPrivate, 30*time.Second),
		userAgent:    DefaultUserAgent,
		maxRetries:   2,
		backoffBase:  500 * time.Millisecond,
		backoffMax:   30 * time.Second,
		maxBodyBytes: 10 << 20,
		now:          time.Now,
		sleep:        sleepContext,
		jitter:       rand.Float64,
		parser:       gofeed.NewParser(),
	}
	if cfg.UserAgent != "" {
		s.userAgent = cfg.UserAgent
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.allowPrivate != cfg.AllowPrivate {
		// Option changed the guard after construction: rebuild the
		// default client unless the caller supplied their own.
		s.client = guardedClient(s.allowPrivate, 30*time.Second)
		if err := validateFeedURL(cfg.URL, s.allowPrivate); err != nil {
			return nil, fmt.Errorf("newspulse: source %q: %w", cfg.Name, err)
		}
	}
	return s, nil
}

// Name returns the configured source name.
func (s *RSSSource) Name() string { return s.cfg.Name }

// Config returns the source configuration.
func (s *RSSSource) Config() SourceConfig { return s.cfg }

// Enabled reports whether the Engine should poll this source.
func (s *RSSSource) Enabled() bool { return s.cfg.Enabled }

// PollInterval returns the per-source poll interval from config (F04).
func (s *RSSSource) PollInterval() time.Duration { return s.cfg.PollInterval() }

// SetEnabled enables or disables polling of this source.
func (s *RSSSource) SetEnabled(enabled bool) { s.cfg.Enabled = enabled }

// Fetch retrieves the feed, honoring ETag/If-Modified-Since, and returns
// normalized raw items. An HTTP 304 returns no items and no error.
func (s *RSSSource) Fetch(ctx context.Context) ([]RawItem, error) {
	if s.robots != nil {
		if err := s.robots(ctx, s.cfg.URL); err != nil {
			return nil, err
		}
	}
	var lastErr error
	for attempt := 0; attempt <= s.maxRetries; attempt++ {
		if attempt > 0 {
			delay := s.retryDelay(attempt, lastErr)
			if err := s.sleep(ctx, delay); err != nil {
				return nil, err
			}
		}
		items, retryable, err := s.fetchOnce(ctx)
		if err == nil {
			return items, nil
		}
		lastErr = err
		if !retryable {
			return nil, err
		}
	}
	return nil, lastErr
}

// retryDelay computes jittered exponential backoff, honoring Retry-After
// when the publisher sent one (capped at backoffMax).
func (s *RSSSource) retryDelay(attempt int, err error) time.Duration {
	var ra *retryAfterError
	if errors.As(err, &ra) && ra.delay > 0 {
		if ra.delay > s.backoffMax {
			return s.backoffMax
		}
		return ra.delay
	}
	delay := s.backoffBase << (attempt - 1)
	if delay > s.backoffMax || delay <= 0 {
		delay = s.backoffMax
	}
	// Full jitter in [delay/2, delay].
	return delay/2 + time.Duration(s.jitter()*float64(delay/2))
}

type retryAfterError struct {
	delay time.Duration
	err   error
}

func (e *retryAfterError) Error() string { return e.err.Error() }
func (e *retryAfterError) Unwrap() error { return e.err }

func (s *RSSSource) fetchOnce(ctx context.Context) (items []RawItem, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.URL, nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("User-Agent", s.userAgent)
	req.Header.Set("Accept", "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.5")
	s.mu.Lock()
	etag, lastModified := s.etag, s.lastModified
	s.mu.Unlock()
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	if lastModified != "" {
		req.Header.Set("If-Modified-Since", lastModified)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		// Network errors are retryable within the attempt budget.
		return nil, true, fmt.Errorf("newspulse: fetch %s: %w", RedactURL(s.cfg.URL), sanitizeErr(err, s.cfg.URL))
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusNotModified:
		return nil, false, nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		statusErr := &HTTPStatusError{StatusCode: resp.StatusCode, URL: RedactURL(s.cfg.URL)}
		if d := parseRetryAfter(resp.Header.Get("Retry-After"), s.now()); d > 0 {
			return nil, true, &retryAfterError{delay: d, err: statusErr}
		}
		return nil, true, statusErr
	case resp.StatusCode != http.StatusOK:
		// Includes 403: a block is a backoff event for the Engine, not
		// something to hammer with inline retries.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, false, &HTTPStatusError{StatusCode: resp.StatusCode, URL: RedactURL(s.cfg.URL)}
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, s.maxBodyBytes+1))
	if err != nil {
		return nil, true, fmt.Errorf("newspulse: read %s: %w", RedactURL(s.cfg.URL), sanitizeErr(err, s.cfg.URL))
	}
	if int64(len(body)) > s.maxBodyBytes {
		return nil, false, fmt.Errorf("newspulse: feed %s exceeds %d bytes", RedactURL(s.cfg.URL), s.maxBodyBytes)
	}

	feed, err := s.parser.Parse(bytes.NewReader(body))
	if err != nil {
		return nil, false, fmt.Errorf("newspulse: parse feed %s: %w", RedactURL(s.cfg.URL), err)
	}

	// Only remember validators after a successful parse, so a broken body
	// is re-fetched next poll instead of being hidden behind a 304.
	s.mu.Lock()
	if v := resp.Header.Get("ETag"); v != "" {
		s.etag = v
	}
	if v := resp.Header.Get("Last-Modified"); v != "" {
		s.lastModified = v
	}
	s.mu.Unlock()

	fetchedAt := s.now().UTC()
	items = make([]RawItem, 0, len(feed.Items))
	for _, item := range feed.Items {
		headline := collapseSpace(stripHTML(item.Title))
		link := strings.TrimSpace(item.Link)
		if headline == "" || link == "" {
			continue
		}
		// Evidence links must be web URLs (S09): never store
		// javascript:, data: or other dangerous schemes.
		if u, err := url.Parse(link); err != nil ||
			(u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			continue
		}
		published := item.Published
		if published.IsZero() {
			published = item.Updated
		}
		summary := item.Description
		if summary == "" {
			summary = item.Content
		}
		categories := make([]string, 0, len(item.Categories))
		for _, category := range item.Categories {
			term := strings.TrimSpace(category.Term)
			if term == "" {
				term = strings.TrimSpace(category.Label)
			}
			if term != "" {
				categories = append(categories, term)
			}
		}
		items = append(items, RawItem{
			Source:         s.cfg.Name,
			SourceType:     s.cfg.Type,
			SourceHomepage: s.cfg.Homepage,
			Headline:       headline,
			Summary:        truncateRunes(collapseSpace(stripHTML(summary)), 500),
			URL:            link,
			GUID:           strings.TrimSpace(item.ID),
			Categories:     categories,
			PublishedAt:    published.UTC(),
			FetchedAt:      fetchedAt,
		})
	}
	return items, false, nil
}

var htmlTagPattern = regexp.MustCompile(`(?s)<[^>]*>`)

// stripHTML removes markup and unescapes entities from feed text.
func stripHTML(s string) string {
	return html.UnescapeString(htmlTagPattern.ReplaceAllString(s, " "))
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return strings.TrimSpace(string(r[:max])) + "…"
}

func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// DefaultRobotsChecker returns a RobotsChecker implementing the common
// subset of robots.txt: User-agent groups for "*" and for the newspulse
// product token, with Disallow/Allow path-prefix rules (longest match wins,
// Allow wins ties). A missing or unreachable robots.txt allows the fetch —
// the standard interpretation — while an explicit disallow blocks it.
//
// Results are not cached; wrap it if a deployment polls very frequently.
func DefaultRobotsChecker(client *http.Client, userAgent string) RobotsChecker {
	return defaultRobotsChecker(client, userAgent, false)
}

// DefaultRobotsCheckerFor is DefaultRobotsChecker with the same outbound
// destination policy as the feed client (R02): private/loopback robots
// hosts are refused unless allowPrivate is set for local dev feeds.
func DefaultRobotsCheckerFor(allowPrivate bool, userAgent string) RobotsChecker {
	return defaultRobotsChecker(nil, userAgent, allowPrivate)
}

func defaultRobotsChecker(client *http.Client, userAgent string, allowPrivate bool) RobotsChecker {
	if client == nil {
		client = guardedClient(allowPrivate, 10*time.Second)
	}
	if userAgent == "" {
		userAgent = DefaultUserAgent
	}
	return func(ctx context.Context, rawURL string) error {
		u, err := url.Parse(rawURL)
		if err != nil || u.Host == "" {
			return fmt.Errorf("newspulse: invalid URL %q", RedactURL(rawURL))
		}
		robotsURL := u.Scheme + "://" + u.Host + "/robots.txt"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, robotsURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", userAgent)
		resp, err := client.Do(req)
		if err != nil {
			return nil // unreachable robots.txt: allow, per convention
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			return nil
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
		if err != nil {
			return nil
		}
		path := u.EscapedPath()
		if path == "" {
			path = "/"
		}
		if !robotsAllows(string(body), path) {
			return fmt.Errorf("%w: %s", ErrRobotsDisallowed, RedactURL(rawURL))
		}
		return nil
	}
}

// robotsAllows evaluates robots.txt content for the newspulse agent.
func robotsAllows(content, path string) bool {
	type rule struct {
		allow  bool
		prefix string
	}
	var rules []rule
	applies := false
	seenRule := false
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(strings.SplitN(line, "#", 2)[0])
		if line == "" {
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.ToLower(strings.TrimSpace(key))
		value = strings.TrimSpace(value)
		switch key {
		case "user-agent":
			if seenRule {
				// A new group starts after rules of the previous group.
				applies = false
				seenRule = false
			}
			agent := strings.ToLower(value)
			if agent == "*" || agent == "newspulse" {
				applies = true
			}
		case "disallow", "allow":
			seenRule = true
			if applies && value != "" {
				rules = append(rules, rule{allow: key == "allow", prefix: value})
			}
		}
	}
	best := -1
	allowed := true
	for _, r := range rules {
		if strings.HasPrefix(path, r.prefix) {
			if len(r.prefix) > best || (len(r.prefix) == best && r.allow) {
				best = len(r.prefix)
				allowed = r.allow
			}
		}
	}
	return allowed
}
