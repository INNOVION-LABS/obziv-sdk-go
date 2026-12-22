package obziv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPTransportAndTraceDBQuery(t *testing.T) {
	var mu sync.Mutex
	var received []Span

	ingestClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var payload struct {
				Spans []Span `json:"spans"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err == nil {
				mu.Lock()
				received = append(received, payload.Spans...)
				mu.Unlock()
			}
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Body:       io.NopCloser(strings.NewReader(`{"status":"ok"}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	client := Init(Config{
		APIKey:        "obz_live_test_go",
		BaseURL:       "https://ingest.obziv.com",
		ServiceName:   "go-sdk-test",
		BatchSize:     10,
		FlushInterval: 30 * time.Millisecond,
		HTTPClient:    ingestClient,
	})
	defer client.Close()

	ctx := WithTrace(context.Background(), "tr_parent_go_1", "spn_root_1")

	// 1. Outbound external HTTP call with secret query param & 502 error
	extClient := WrapHTTPClient(&http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("X-Trace-ID") != "tr_parent_go_1" {
				t.Errorf("expected X-Trace-ID propagation, got %q", r.Header.Get("X-Trace-ID"))
			}
			body := []byte(`{"error":"bad gateway"}`)
			return &http.Response{
				StatusCode:    http.StatusBadGateway,
				ContentLength: int64(len(body)),
				Body:          io.NopCloser(bytes.NewReader(body)),
				Header:        make(http.Header),
			}, nil
		}),
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.stripe.com/v1/charge?api_key=secret123&ok=1", nil)
	resp, err := extClient.Do(req)
	if err != nil {
		t.Fatalf("external call failed: %v", err)
	}
	_ = resp.Body.Close()

	// 2. DB query span (success + error)
	if err := TraceDBQuery(ctx, "postgresql", "SELECT id FROM users WHERE email = $1", func(c context.Context) error {
		return nil
	}); err != nil {
		t.Fatalf("unexpected db err: %v", err)
	}
	_ = TraceDBQuery(ctx, "postgresql", "UPDATE orders SET status = $1", func(c context.Context) error {
		return errors.New("deadlock detected")
	})

	client.Close()

	mu.Lock()
	defer mu.Unlock()

	var sawExt, sawDBSelect, sawDBErr bool
	for _, s := range received {
		if s.Kind == "external" && s.StatusCode == "ERROR" {
			urlAttr, _ := s.Attributes["http.url"].(string)
			if !strings.Contains(urlAttr, "secret123") && strings.Contains(s.ErrorMessage, "HTTP 502") {
				sawExt = true
			}
		}
		if s.Kind == "db" && s.Name == "SELECT users" && s.StatusCode == "OK" {
			sawDBSelect = true
		}
		if s.Kind == "db" && s.Name == "UPDATE orders" && s.StatusCode == "ERROR" && strings.Contains(s.ErrorMessage, "deadlock") {
			sawDBErr = true
		}
	}

	if !sawExt || !sawDBSelect || !sawDBErr {
		t.Fatalf("missing expected spans: ext=%v dbSelect=%v dbErr=%v (total=%d)", sawExt, sawDBSelect, sawDBErr, len(received))
	}
}
