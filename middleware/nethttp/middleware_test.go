package nethttp_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/INNOVION-LABS/obziv-sdk-go"
	"github.com/INNOVION-LABS/obziv-sdk-go/middleware/nethttp"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestNetHTTPMiddleware(t *testing.T) {
	var receivedSpans []obziv.Span
	var mu sync.Mutex

	mockClient := &http.Client{
		Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			var payload struct {
				TraceID string       `json:"trace_id"`
				Spans   []obziv.Span `json:"spans"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err == nil {
				mu.Lock()
				receivedSpans = append(receivedSpans, payload.Spans...)
				mu.Unlock()
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader([]byte(`{"status":"ok"}`))),
				Header:     make(http.Header),
			}, nil
		}),
	}

	client := obziv.Init(obziv.Config{
		APIKey:        "obz_test_key",
		BaseURL:       "https://api.obziv.mock",
		HTTPClient:    mockClient,
		ServiceName:   "test-web",
		BatchSize:     1,
		FlushInterval: 50 * time.Millisecond,
	})
	defer client.Close()

	// Handler that starts a child span using context
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := obziv.TraceFromContext(r.Context())
		if traceID == "" {
			t.Error("expected TraceFromContext to return trace ID inside request handler")
		}

		ctx, endChild := obziv.StartSpan(r.Context(), "db_query", "db")
		_ = ctx
		time.Sleep(5 * time.Millisecond)
		endChild(nil)

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	wrapped := nethttp.Middleware(client)(handler)

	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	rec := httptest.NewRecorder()

	wrapped.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	traceHeader := rec.Header().Get("X-Trace-ID")
	if traceHeader == "" {
		t.Error("expected X-Trace-ID response header to be set")
	}

	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(receivedSpans) < 2 {
		t.Fatalf("expected at least 2 spans (root HTTP span + child db_query span), got %d", len(receivedSpans))
	}

	var foundHTTP, foundDB bool
	for _, s := range receivedSpans {
		if s.Name == "GET /api/users" {
			foundHTTP = true
			if s.TraceID != traceHeader {
				t.Errorf("expected span trace ID %s to match header %s", s.TraceID, traceHeader)
			}
		}
		if s.Name == "db_query" {
			foundDB = true
			if s.TraceID != traceHeader {
				t.Errorf("child span trace ID %s does not match root %s", s.TraceID, traceHeader)
			}
		}
	}

	if !foundHTTP {
		t.Error("expected to find 'GET /api/users' span in received spans")
	}
	if !foundDB {
		t.Error("expected to find 'db_query' child span in received spans")
	}
}

func TestNetHTTPMiddlewareCapturesAndRedactsPayloads(t *testing.T) {
	var receivedSpans []obziv.Span
	var mu sync.Mutex

	mockClient := &http.Client{
		Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			var payload struct {
				Spans []obziv.Span `json:"spans"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err == nil {
				mu.Lock()
				receivedSpans = append(receivedSpans, payload.Spans...)
				mu.Unlock()
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader([]byte(`{"status":"ok"}`))),
				Header:     make(http.Header),
			}, nil
		}),
	}

	client := obziv.Init(obziv.Config{
		APIKey:        "obz_test_key",
		BaseURL:       "https://api.obziv.mock",
		HTTPClient:    mockClient,
		ServiceName:   "test-web",
		BatchSize:     1,
		FlushInterval: 50 * time.Millisecond,
	})
	defer client.Close()

	var downstreamBody []byte
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"order_id":42,"api_key":"sk_secret_99"}`))
	})

	wrapped := nethttp.Middleware(client)(handler)
	rawReq := []byte(`{"item":"widget","password":"secret"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/orders", bytes.NewReader(rawReq))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	wrapped.ServeHTTP(rec, req)

	if string(downstreamBody) != string(rawReq) {
		t.Fatalf("expected downstream handler to receive intact body %q, got %q", rawReq, downstreamBody)
	}

	time.Sleep(150 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()

	if len(receivedSpans) == 0 {
		t.Fatal("expected HTTP span to be recorded")
	}
	inMap, ok := receivedSpans[0].InputPayload.(map[string]interface{})
	if !ok || inMap["password"] != "***REDACTED***" || inMap["item"] != "widget" {
		t.Fatalf("unexpected input_payload: %#v", receivedSpans[0].InputPayload)
	}
	outMap, ok := receivedSpans[0].OutputPayload.(map[string]interface{})
	if !ok || outMap["api_key"] != "***REDACTED***" || outMap["order_id"] != float64(42) {
		t.Fatalf("unexpected output_payload: %#v", receivedSpans[0].OutputPayload)
	}
}

func TestNetHTTPMiddlewareExtracts500JSONError(t *testing.T) {
	var receivedSpans []obziv.Span
	var mu sync.Mutex

	mockClient := &http.Client{
		Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			var payload struct {
				Spans []obziv.Span `json:"spans"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err == nil {
				mu.Lock()
				receivedSpans = append(receivedSpans, payload.Spans...)
				mu.Unlock()
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader([]byte(`{"status":"ok"}`))),
				Header:     make(http.Header),
			}, nil
		}),
	}

	client := obziv.Init(obziv.Config{
		APIKey:        "obz_test_key",
		BaseURL:       "https://api.obziv.mock",
		HTTPClient:    mockClient,
		ServiceName:   "test-web",
		BatchSize:     10,
		FlushInterval: 10 * time.Second,
	})
	defer client.Close()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"Simulated ledger database deadlock"}`))
	})

	wrapped := nethttp.Middleware(client)(handler)
	req := httptest.NewRequest(http.MethodPost, "/api/fail", nil)
	rec := httptest.NewRecorder()
	wrapped.ServeHTTP(rec, req)

	client.Flush()
	mu.Lock()
	defer mu.Unlock()
	if len(receivedSpans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(receivedSpans))
	}
	if receivedSpans[0].StatusCode != "ERROR" || receivedSpans[0].ErrorMessage != "Simulated ledger database deadlock" {
		t.Fatalf("unexpected 500 span: status=%s err=%q", receivedSpans[0].StatusCode, receivedSpans[0].ErrorMessage)
	}
}
