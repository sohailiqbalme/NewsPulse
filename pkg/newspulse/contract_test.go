package newspulse

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"
)

// TestSignalJSONMatchesSchema is the cross-language contract test: the Go
// core's JSON output must validate against schemas/signal.json, the
// language-neutral contract every SDK (Python, TypeScript, Rust, ...)
// codes against. It implements the JSON Schema subset used by that file
// (type, required, properties, additionalProperties, items, enum, pattern,
// minimum/maximum, local $ref) so the test runs offline with no extra deps.
func TestSignalJSONMatchesSchema(t *testing.T) {
	schemaPath := filepath.Join("..", "..", "schemas", "signal.json")
	rawSchema, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	var schema map[string]any
	if err := json.Unmarshal(rawSchema, &schema); err != nil {
		t.Fatalf("parse schema: %v", err)
	}

	published := time.Date(2026, 12, 31, 4, 15, 0, 0, time.UTC)
	sig := RawItem{
		Source:      "brecorder_rss",
		Headline:    "Industrial power tariff cut financed via bank refinancing to ease circular debt",
		Summary:     "Short normalized excerpt",
		URL:         "https://example.com/article",
		PublishedAt: published,
		FetchedAt:   published.Add(time.Minute),
	}.Signal()
	tagging, err := RuleTagger{}.Tag(context.Background(), sig)
	if err != nil {
		t.Fatal(err)
	}
	sig.Tags = tagging.Tags
	sig.Entities = tagging.Entities

	data, err := json.Marshal(sig)
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	validateAgainstSchema(t, schema, schema, decoded, "$")

	// The schema itself must keep the canonical field set: a renamed Go
	// JSON tag that also edits the schema would silently break SDKs.
	required, _ := schema["required"].([]any)
	want := map[string]bool{
		"id": true, "source": true, "source_type": true, "source_homepage": true,
		"headline": true, "summary": true, "published_at": true,
		"fetched_at": true, "url": true, "content_hash": true,
		"tags": true, "entities": true, "categories": true,
		"published_at_estimated": true, "also_seen_in": true,
	}
	if len(required) != len(want) {
		t.Fatalf("schema required = %v, want exactly %v", required, want)
	}
	for _, field := range required {
		if !want[field.(string)] {
			t.Fatalf("schema requires unexpected field %v", field)
		}
	}
}

func validateAgainstSchema(t *testing.T, root, schema map[string]any, value any, path string) {
	t.Helper()
	if ref, ok := schema["$ref"].(string); ok {
		validateAgainstSchema(t, root, resolveRef(t, root, ref), value, path)
		return
	}
	if enum, ok := schema["enum"].([]any); ok {
		for _, allowed := range enum {
			if value == allowed {
				return
			}
		}
		t.Errorf("%s: %v not in enum %v", path, value, enum)
		return
	}
	switch schema["type"] {
	case "object":
		obj, ok := value.(map[string]any)
		if !ok {
			t.Errorf("%s: expected object, got %T", path, value)
			return
		}
		props, _ := schema["properties"].(map[string]any)
		for _, req := range schema["required"].([]any) {
			if _, present := obj[req.(string)]; !present {
				t.Errorf("%s: missing required field %q", path, req)
			}
		}
		if schema["additionalProperties"] == false {
			for key := range obj {
				if _, known := props[key]; !known {
					t.Errorf("%s: additional property %q not in schema", path, key)
				}
			}
		}
		for key, propSchema := range props {
			if v, present := obj[key]; present {
				validateAgainstSchema(t, root, propSchema.(map[string]any), v, path+"."+key)
			}
		}
	case "array":
		arr, ok := value.([]any)
		if !ok {
			t.Errorf("%s: expected array, got %T", path, value)
			return
		}
		if items, ok := schema["items"].(map[string]any); ok {
			for i, item := range arr {
				validateAgainstSchema(t, root, items, item, path+"[]")
				_ = i
			}
		}
	case "string":
		str, ok := value.(string)
		if !ok {
			t.Errorf("%s: expected string, got %T", path, value)
			return
		}
		if pattern, ok := schema["pattern"].(string); ok {
			if !regexp.MustCompile(pattern).MatchString(str) {
				t.Errorf("%s: %q does not match pattern %q", path, str, pattern)
			}
		}
		if minLen, ok := schema["minLength"].(float64); ok && float64(len(str)) < minLen {
			t.Errorf("%s: %q shorter than minLength %v", path, str, minLen)
		}
		if schema["format"] == "date-time" {
			if _, err := time.Parse(time.RFC3339, str); err != nil {
				t.Errorf("%s: %q is not ISO-8601/RFC3339: %v", path, str, err)
			}
		}
	case "number":
		num, ok := value.(float64)
		if !ok {
			t.Errorf("%s: expected number, got %T", path, value)
			return
		}
		if min, ok := schema["minimum"].(float64); ok && num < min {
			t.Errorf("%s: %v below minimum %v", path, num, min)
		}
		if max, ok := schema["maximum"].(float64); ok && num > max {
			t.Errorf("%s: %v above maximum %v", path, num, max)
		}
	}
}

func resolveRef(t *testing.T, root map[string]any, ref string) map[string]any {
	t.Helper()
	// Only local refs of the form #/$defs/<name> are used.
	const prefix = "#/$defs/"
	if len(ref) <= len(prefix) || ref[:len(prefix)] != prefix {
		t.Fatalf("unsupported $ref %q in contract test", ref)
	}
	defs, _ := root["$defs"].(map[string]any)
	resolved, _ := defs[ref[len(prefix):]].(map[string]any)
	if resolved == nil {
		t.Fatalf("unresolvable $ref %q", ref)
	}
	return resolved
}
