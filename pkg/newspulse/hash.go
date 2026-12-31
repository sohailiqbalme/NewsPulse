package newspulse

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"sort"
	"strings"
	"time"
)

// trackingParams are query parameters stripped during URL canonicalization
// so the same article shared with different campaign tags deduplicates.
var trackingParams = map[string]bool{
	"utm_source": true, "utm_medium": true, "utm_campaign": true,
	"utm_term": true, "utm_content": true, "fbclid": true, "gclid": true,
	"ref": true, "source": true,
}

// CanonicalURL normalizes a URL for identity purposes: lower-cased scheme
// and host, fragment and tracking parameters removed, remaining query
// parameters sorted, and a single trailing slash trimmed from the path.
// Unparseable URLs are returned trimmed but otherwise unchanged.
func CanonicalURL(raw string) string {
	raw = strings.TrimSpace(raw)
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	u.Fragment = ""
	if len(u.Path) > 1 {
		u.Path = strings.TrimSuffix(u.Path, "/")
	}
	q := u.Query()
	for key := range q {
		if trackingParams[strings.ToLower(key)] {
			q.Del(key)
		}
	}
	// url.Values.Encode sorts keys, but sort multi-values too for stability.
	for key := range q {
		sort.Strings(q[key])
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// normalizeForHash lower-cases and whitespace-collapses text for hashing.
func normalizeForHash(s string) string {
	return strings.ToLower(collapseSpace(s))
}

// ContentHashFor computes the deterministic content hash for an item from
// its canonical URL, normalized headline and publication time. The source
// name is deliberately excluded: the same article arriving via two feeds
// (e.g. a business feed and a home feed) is one signal, not two.
// The result has the form "sha256:<hex>".
//
// The publication time is included at second precision so a publisher
// re-issuing the same headline on a different day is a new signal, while a
// re-fetch of the same feed item always hashes identically.
func ContentHashFor(source, rawURL, headline string, publishedAt time.Time) string {
	h := sha256.New()
	// Length-prefixed fields avoid ambiguity between field boundaries.
	writeField := func(s string) {
		h.Write([]byte{byte(len(s) >> 24), byte(len(s) >> 16), byte(len(s) >> 8), byte(len(s))})
		h.Write([]byte(s))
	}
	_ = source // excluded on purpose; see above
	writeField(CanonicalURL(rawURL))
	writeField(normalizeForHash(headline))
	if publishedAt.IsZero() {
		writeField("")
	} else {
		writeField(publishedAt.UTC().Truncate(time.Second).Format(time.RFC3339))
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

// IDForHash derives the public signal ID ("sig_" + 24 hex chars) from a
// content hash produced by ContentHashFor.
func IDForHash(contentHash string) string {
	digest := strings.TrimPrefix(contentHash, "sha256:")
	if len(digest) > 24 {
		digest = digest[:24]
	}
	return "sig_" + digest
}

// EnsureIdentity fills ContentHash and ID on sig when they are empty.
// Existing values are left untouched so stored signals round-trip exactly.
func EnsureIdentity(sig *Signal) {
	if sig.ContentHash == "" {
		sig.ContentHash = ContentHashFor(sig.Source, sig.URL, sig.Headline, sig.PublishedAt)
	}
	if sig.ID == "" {
		sig.ID = IDForHash(sig.ContentHash)
	}
	sig.URL = CanonicalURL(sig.URL)
}
