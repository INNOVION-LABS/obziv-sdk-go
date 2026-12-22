package obziv_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/INNOVION-LABS/obziv-sdk-go"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestSlogHandlerAndMetricsAndObserveHTTP(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	var payloads []map[string]interface{}

	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var body map[string]interface{}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			paths = append(paths, r.URL.Path)
			payloads = append(payloads, body)
			mu.Unlock()
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Body:       io.NopCloser(strings.NewReader(`{"status":"accepted"}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	client := obziv.Init(obziv.Config{
		APIKey:        "obz_live_test_go_sdk_key",
		BaseURL:       "https://ingest.obziv.local",
		ServiceName:   "go-api",
		Environment:   "staging",
		BatchSize:     1,
		FlushInterval: 50 * time.Millisecond,
		HTTPClient:    httpClient,
	})
	defer client.Close()

	// 1. Test slog.Handler with active trace context
	logger := slog.New(obziv.NewSlogHandler(client, nil, slog.LevelInfo))
	ctx := obziv.WithTrace(context.Background(), "tr_slog_123", "sp_slog_456")
	logger.ErrorContext(ctx, "payment gateway timeout", slog.String("provider", "stripe"))

	// 2. Test RecordMetric
	client.RecordMetric("db.pool.in_use", 12, "connections", "gauge", map[string]interface{}{"pool": "primary"})

	// 3. Test framework-agnostic ObserveHTTP (used by Gin / Echo / Fiber adapters)
	var responseTraceHeader string
	status, err := obziv.ObserveHTTP(
		context.Background(),
		client,
		obziv.HTTPRequestMeta{
			Method:      "POST",
			Path:        "/api/v1/orders",
			Route:       "/api/v1/orders",
			ClientIP:    "127.0.0.1",
			TraceHeader: "tr_inbound_999",
		},
		func(traceID string) { responseTraceHeader = traceID },
		func(reqCtx context.Context) (int, error) {
			if obziv.TraceFromContext(reqCtx) != "tr_inbound_999" {
				t.Errorf("expected trace id in context")
			}
			return http.StatusCreated, nil
		},
	)
	if err != nil || status != http.StatusCreated {
		t.Fatalf("unexpected status=%d err=%v", status, err)
	}
	if responseTraceHeader != "tr_inbound_999" {
		t.Fatalf("expected X-Trace-ID header tr_inbound_999, got %s", responseTraceHeader)
	}

	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	seen := map[string]bool{}
	for _, p := range paths {
		seen[p] = true
	}
	if !seen["/api/v1/telemetry/logs"] {
		t.Errorf("expected /api/v1/telemetry/logs to be called, got %v", paths)
	}
	if !seen["/api/v1/telemetry/metrics"] {
		t.Errorf("expected /api/v1/telemetry/metrics to be called, got %v", paths)
	}
	if !seen["/api/v1/telemetry/ingest"] {
		t.Errorf("expected /api/v1/telemetry/ingest to be called, got %v", paths)
	}
}
