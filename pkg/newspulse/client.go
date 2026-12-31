package newspulse

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ListResponse is the JSON envelope returned by GET /v1/signals.
type ListResponse struct {
	// Items is the page of signals.
	Items []Signal `json:"items"`
	// NextCursor is the cursor for the next page, empty when exhausted.
	NextCursor string `json:"next_cursor,omitempty"`
}

// Client is a thin HTTP/SSE client for a remote newspulsed instance. It uses
// the same Signal structs as the embedded library, so application code can
// switch between embedded and remote modes without changing types.
type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

// ClientOption customizes a Client.
type ClientOption func(*Client)

// WithAPIKey sets the X-API-Key header sent with every request.
func WithAPIKey(key string) ClientOption {
	return func(c *Client) { c.apiKey = key }
}

// WithClientHTTPClient sets the underlying HTTP client. Note the stream
// method needs a client without a short total timeout.
func WithClientHTTPClient(h *http.Client) ClientOption {
	return func(c *Client) {
		if h != nil {
			c.http = h
		}
	}
}

// NewClient returns a Client for the newspulsed base URL, e.g.
// "http://localhost:8080".
func NewClient(baseURL string, opts ...ClientOption) *Client {
	c := &Client{
		baseURL: strings.TrimSuffix(strings.TrimSpace(baseURL), "/"),
		http:    &http.Client{Timeout: 30 * time.Second},
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *Client) newRequest(ctx context.Context, method, path string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}
	return req, nil
}

// APIError is a non-200 response from newspulsed.
type APIError struct {
	// StatusCode is the HTTP status code.
	StatusCode int
	// Message is the server's error message, when provided.
	Message string
}

// Error implements the error interface.
func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("newspulse: API error %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("newspulse: API error %d", e.StatusCode)
}

func decodeAPIError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var payload struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(body, &payload)
	return &APIError{StatusCode: resp.StatusCode, Message: payload.Error}
}

// Health reports whether the service answers GET /healthz.
func (c *Client) Health(ctx context.Context) error {
	req, err := c.newRequest(ctx, http.MethodGet, "/healthz")
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return &APIError{StatusCode: resp.StatusCode}
	}
	return nil
}

// ListSignals fetches one page of signals matching filter.
func (c *Client) ListSignals(ctx context.Context, filter Filter) (ListResponse, error) {
	if err := filter.Validate(); err != nil {
		return ListResponse{}, err
	}
	q := url.Values{}
	if filter.Sector != "" {
		q.Set("sector", filter.Sector)
	}
	if filter.SourceType != "" {
		q.Set("source_type", filter.SourceType)
	}
	if filter.Company != "" {
		q.Set("company", filter.Company)
	}
	if filter.Source != "" {
		q.Set("source", filter.Source)
	}
	if filter.Tag != "" {
		q.Set("tag", filter.Tag)
	}
	if !filter.Since.IsZero() {
		q.Set("since", filter.Since.UTC().Format(time.RFC3339))
	}
	if !filter.Until.IsZero() {
		q.Set("until", filter.Until.UTC().Format(time.RFC3339))
	}
	if filter.Limit > 0 {
		q.Set("limit", strconv.Itoa(filter.Limit))
	}
	if filter.Cursor != "" {
		q.Set("cursor", filter.Cursor)
	}
	path := "/v1/signals"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	req, err := c.newRequest(ctx, http.MethodGet, path)
	if err != nil {
		return ListResponse{}, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return ListResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ListResponse{}, decodeAPIError(resp)
	}
	var out ListResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return ListResponse{}, fmt.Errorf("newspulse: decode signals: %w", err)
	}
	if out.Items == nil {
		out.Items = []Signal{}
	}
	return out, nil
}

// GetSignal fetches one signal by ID.
func (c *Client) GetSignal(ctx context.Context, id string) (Signal, error) {
	req, err := c.newRequest(ctx, http.MethodGet, "/v1/signals/"+url.PathEscape(id))
	if err != nil {
		return Signal{}, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return Signal{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return Signal{}, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return Signal{}, decodeAPIError(resp)
	}
	var sig Signal
	if err := json.NewDecoder(resp.Body).Decode(&sig); err != nil {
		return Signal{}, fmt.Errorf("newspulse: decode signal: %w", err)
	}
	return sig.Normalize(), nil
}

// Stream connects to GET /v1/signals/stream and calls handler for each
// signal until ctx is cancelled, the server closes the stream, or handler
// returns an error. Pass the last received signal ID as lastEventID to
// replay anything missed while disconnected ("" for live-only).
// StreamWithRecovery is Stream with automatic reconnection: on any
// drop (server restart, slow-subscriber disconnect, network error) it
// reconnects with exponential backoff (1s doubling to 30s) resuming
// from the last received signal ID, so missed signals replay instead
// of being silently lost. It returns only on ctx cancellation, a
// handler error, or an auth failure (401/403).
func (c *Client) StreamWithRecovery(ctx context.Context, lastEventID string, handler func(Signal) error) error {
	lastID := lastEventID
	failures := 0
	var handlerErr error
	for {
		handlerErr = nil
		err := c.Stream(ctx, lastID, func(sig Signal) error {
			failures = 0
			lastID = sig.ID
			if herr := handler(sig); herr != nil {
				handlerErr = herr
				return herr
			}
			return nil
		})
		if handlerErr != nil {
			return handlerErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var apiErr *APIError
		if errors.As(err, &apiErr) && (apiErr.StatusCode == 401 || apiErr.StatusCode == 403) {
			return err
		}
		// Any other error (including clean EOF, err == nil) is a
		// reconnect event.
		failures++
		shift := failures - 1
		if shift > 5 {
			shift = 5
		}
		delay := time.Second << shift
		if delay > 30*time.Second || delay <= 0 {
			delay = 30 * time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) Stream(ctx context.Context, lastEventID string, handler func(Signal) error) error {
	req, err := c.newRequest(ctx, http.MethodGet, "/v1/signals/stream")
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	// Streams are long-lived: use a client copy without the total timeout.
	httpClient := c.http
	if httpClient.Timeout != 0 {
		clone := *httpClient
		clone.Timeout = 0
		httpClient = &clone
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeAPIError(resp)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var data strings.Builder
	dispatch := func() error {
		if data.Len() == 0 {
			return nil
		}
		defer data.Reset()
		var sig Signal
		if err := json.Unmarshal([]byte(data.String()), &sig); err != nil {
			return fmt.Errorf("newspulse: decode stream event: %w", err)
		}
		return handler(sig.Normalize())
	}
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case line == "":
			if err := dispatch(); err != nil {
				return err
			}
		case strings.HasPrefix(line, ":"):
			// Heartbeat comment.
		case strings.HasPrefix(line, "data:"):
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		default:
			// id: / event: / retry: lines need no client action; the
			// signal ID travels inside the JSON payload.
		}
	}
	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return dispatch()
}
