package obziv_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/INNOVION-LABS/obziv-sdk-go"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestInitAndContextHelpers(t *testing.T) {
	client := obziv.Init(obziv.Config{
		APIKey:      "obz_test_1234567890",
		ServiceName: "test-service",
		Environment: "test",
	})
	if client == nil {
		t.Fatal("expected client to not be nil")
	}

	if obziv.GetClient() != client {
		t.Fatal("expected GetClient() to return initialized client")
	}

	ctx := context.Background()
	ctxWithTrace := obziv.WithTrace(ctx, "tr_custom123", "sp_custom456")

	if got := obziv.TraceFromContext(ctxWithTrace); got != "tr_custom123" {
		t.Errorf("expected trace id 'tr_custom123', got '%s'", got)
	}

	if got := obziv.SpanFromContext(ctxWithTrace); got != "sp_custom456" {
		t.Errorf("expected span id 'sp_custom456', got '%s'", got)
	}

	client.Close()
}

func TestStartSpan(t *testing.T) {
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
		ServiceName:   "test-worker",
		BatchSize:     1,
		FlushInterval: 50 * time.Millisecond,
	})
	defer client.Close()

	ctx, endSpan := obziv.StartSpan(context.Background(), "test-task", "task")
	time.Sleep(10 * time.Millisecond)
	endSpan(nil)

	// Allow flusher to process
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(receivedSpans) == 0 {
		t.Fatal("expected at least 1 span received by telemetry client")
	}

	span := receivedSpans[0]
	if span.Name != "test-task" {
		t.Errorf("expected span name 'test-task', got '%s'", span.Name)
	}
	if span.StatusCode != "OK" {
		t.Errorf("expected status 'OK', got '%s'", span.StatusCode)
	}
	if span.TraceID == "" {
		t.Error("expected non-empty trace id")
	}

	_ = ctx
}

func TestStartJobFlushAndCaptureException(t *testing.T) {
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

	t.Setenv("OBZIV_API_KEY", "obz_env_test_key")
	t.Setenv("OBZIV_SERVICE_NAME", "go-env-worker")
	t.Setenv("OBZIV_ENVIRONMENT", "staging")

	client := obziv.Init(obziv.Config{
		BaseURL:       "https://api.obziv.mock",
		HTTPClient:    mockClient,
		BatchSize:     50,
		FlushInterval: 10 * time.Second,
	})
	defer client.Close()

	jobCtx, endJob := obziv.StartJob(context.Background(), "sync_inventory")
	obziv.CaptureException(jobCtx, io.ErrUnexpectedEOF, map[string]interface{}{"batch": 7})
	endJob(nil)

	// Flush synchronously without closing client
	obziv.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(receivedSpans) != 2 {
		t.Fatalf("expected 2 spans after Flush(), got %d", len(receivedSpans))
	}
	var foundJob, foundErr bool
	for _, s := range receivedSpans {
		if s.Kind == "worker" && s.Name == "JOB sync_inventory" {
			foundJob = true
			if s.FilePath == "" || s.LineNumber == 0 {
				t.Errorf("expected worker span caller file/line, got %s:%d", s.FilePath, s.LineNumber)
			}
		}
		if s.StatusCode == "ERROR" && s.ErrorMessage == io.ErrUnexpectedEOF.Error() {
			foundErr = true
			if s.ParentSpanID == "" {
				t.Errorf("expected CaptureException span to nest under job span")
			}
		}
	}
	if !foundJob || !foundErr {
		t.Fatalf("expected both worker job span and captured error span, got %#v", receivedSpans)
	}
}
