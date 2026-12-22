package obziv

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type contextKey string

const (
	traceIDKey contextKey = "obziv_trace_id"
	spanIDKey  contextKey = "obziv_span_id"
)

// Span represents a single telemetry span emitted to Obziv.
type Span struct {
	TraceID          string                 `json:"trace_id"`
	SpanID           string                 `json:"span_id"`
	ParentSpanID     string                 `json:"parent_span_id,omitempty"`
	Name             string                 `json:"name"`
	Kind             string                 `json:"kind"`
	StartTime        string                 `json:"start_time"`
	EndTime          string                 `json:"end_time"`
	DurationMS       float64                `json:"duration_ms"`
	StatusCode       string                 `json:"status_code"`
	ErrorMessage     string                 `json:"error_message,omitempty"`
	Provider         string                 `json:"provider,omitempty"`
	Model            string                 `json:"model,omitempty"`
	PromptTokens     int                    `json:"prompt_tokens,omitempty"`
	CompletionTokens int                    `json:"completion_tokens,omitempty"`
	TotalTokens      int                    `json:"total_tokens,omitempty"`
	CostUSD          float64                `json:"cost_usd,omitempty"`
	VectorDB         string                 `json:"vector_db,omitempty"`
	QueryText        string                 `json:"query_text,omitempty"`
	FilePath         string                 `json:"file_path,omitempty"`
	LineNumber       int                    `json:"line_number,omitempty"`
	FunctionName     string                 `json:"function_name,omitempty"`
	Attributes       map[string]interface{} `json:"attributes,omitempty"`
	InputPayload     interface{}            `json:"input_payload,omitempty"`
	OutputPayload    interface{}            `json:"output_payload,omitempty"`
}

// Config provides client configuration for Obziv telemetry.
type Config struct {
	APIKey        string
	BaseURL       string
	ServiceName   string
	Environment   string
	BatchSize     int
	FlushInterval time.Duration
	HTTPClient    *http.Client
}

type asyncPostItem struct {
	path    string
	payload interface{}
}

// Client manages asynchronous buffering and transmission of telemetry spans.
type Client struct {
	cfg            Config
	httpClient     *http.Client
	queue          chan Span
	asyncQueue     chan asyncPostItem
	flushCh        chan chan struct{}
	stopCh         chan struct{}
	wg             sync.WaitGroup
	mu             sync.Mutex
	lastErrLogUnix int64
}

func (c *Client) logIngestError(statusCode int, body []byte) {
	now := time.Now().Unix()
	prev := atomic.LoadInt64(&c.lastErrLogUnix)
	if now-prev < 60 || !atomic.CompareAndSwapInt64(&c.lastErrLogUnix, prev, now) {
		return
	}
	msg := strings.TrimSpace(string(body))
	var parsed struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &parsed) == nil && parsed.Message != "" {
		msg = parsed.Message
	}
	if len(msg) > 320 {
		msg = msg[:320]
	}
	if msg == "" {
		msg = fmt.Sprintf("HTTP %d", statusCode)
	}
	log.Printf("[Obziv] Telemetry rejected (HTTP %d): %s", statusCode, msg)
}

var (
	defaultClient *Client
	clientMu      sync.RWMutex
)

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Init initializes the global Obziv telemetry client.
func Init(cfg Config) *Client {
	if cfg.APIKey == "" {
		cfg.APIKey = os.Getenv("OBZIV_API_KEY")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = os.Getenv("OBZIV_INGEST_URL")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://ingest.obziv.com"
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.ServiceName == "" {
		cfg.ServiceName = os.Getenv("OBZIV_SERVICE_NAME")
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = "default-go-service"
	}
	if cfg.Environment == "" {
		cfg.Environment = os.Getenv("OBZIV_ENVIRONMENT")
	}
	if cfg.Environment == "" {
		cfg.Environment = "production"
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 50
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 2 * time.Second
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: 5 * time.Second,
		}
	}

	c := &Client{
		cfg:        cfg,
		httpClient: httpClient,
		queue:      make(chan Span, 10000),
		asyncQueue: make(chan asyncPostItem, 4096),
		flushCh:    make(chan chan struct{}),
		stopCh:     make(chan struct{}),
	}

	c.wg.Add(1)
	go c.worker()

	clientMu.Lock()
	defaultClient = c
	clientMu.Unlock()

	return c
}

// GetClient returns the global client instance.
func GetClient() *Client {
	clientMu.RLock()
	defer clientMu.RUnlock()
	return defaultClient
}

// RecordSpan enqueues a span for non-blocking asynchronous transmission.
func (c *Client) RecordSpan(span Span) {
	if c == nil || c.cfg.APIKey == "" {
		return
	}
	select {
	case c.queue <- span:
	default:
		// Queue full; drop span to prevent blocking critical application execution
	}
}

func (c *Client) worker() {
	defer c.wg.Done()
	ticker := time.NewTicker(c.cfg.FlushInterval)
	defer ticker.Stop()

	var batch []Span

	for {
		select {
		case span := <-c.queue:
			batch = append(batch, span)
			if len(batch) >= c.cfg.BatchSize {
				c.flushBatch(batch)
				batch = nil
			}
		case item := <-c.asyncQueue:
			c.postJSON(item.path, item.payload)
		case <-ticker.C:
			if len(batch) > 0 {
				c.flushBatch(batch)
				batch = nil
			}
		case done := <-c.flushCh:
			for len(c.queue) > 0 {
				batch = append(batch, <-c.queue)
				if len(batch) >= c.cfg.BatchSize {
					c.flushBatch(batch)
					batch = nil
				}
			}
			if len(batch) > 0 {
				c.flushBatch(batch)
				batch = nil
			}
			for len(c.asyncQueue) > 0 {
				item := <-c.asyncQueue
				c.postJSON(item.path, item.payload)
			}
			close(done)
		case <-c.stopCh:
			// Drain remaining queue
			for len(c.queue) > 0 {
				batch = append(batch, <-c.queue)
				if len(batch) >= c.cfg.BatchSize {
					c.flushBatch(batch)
					batch = nil
				}
			}
			if len(batch) > 0 {
				c.flushBatch(batch)
			}
			for len(c.asyncQueue) > 0 {
				item := <-c.asyncQueue
				c.postJSON(item.path, item.payload)
			}
			return
		}
	}
}

func (c *Client) flushBatch(spans []Span) {
	if len(spans) == 0 {
		return
	}

	type ingestPayload struct {
		TraceID     string `json:"trace_id"`
		Name        string `json:"name"`
		ServiceName string `json:"service_name"`
		Environment string `json:"environment"`
		Spans       []Span `json:"spans"`
	}

	// Group spans by TraceID so concurrent requests never merge into a single trace
	grouped := make(map[string][]Span)
	var traceOrder []string
	for _, sp := range spans {
		tid := sp.TraceID
		if tid == "" {
			tid = fmt.Sprintf("tr_%s", randomHex(8))
			sp.TraceID = tid
		}
		if _, exists := grouped[tid]; !exists {
			traceOrder = append(traceOrder, tid)
		}
		grouped[tid] = append(grouped[tid], sp)
	}

	url := fmt.Sprintf("%s/api/v1/telemetry/ingest", c.cfg.BaseURL)
	for _, tid := range traceOrder {
		traceSpans := grouped[tid]
		traceName := traceSpans[0].Name
		for _, sp := range traceSpans {
			if sp.Kind == "http" && sp.ParentSpanID == "" {
				traceName = sp.Name
				break
			}
			if sp.ParentSpanID == "" {
				traceName = sp.Name
			}
		}
		payload := ingestPayload{
			TraceID:     tid,
			Name:        traceName,
			ServiceName: c.cfg.ServiceName,
			Environment: c.cfg.Environment,
			Spans:       traceSpans,
		}

		body, err := json.Marshal(payload)
		if err != nil {
			continue
		}

		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			continue
		}

		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", c.cfg.APIKey))
		req.Header.Set("X-API-Key", c.cfg.APIKey)

		resp, err := c.httpClient.Do(req)
		if err == nil && resp != nil {
			if resp.StatusCode >= 400 {
				errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
				c.logIngestError(resp.StatusCode, errBody)
			}
			_ = resp.Body.Close()
		}
	}
}

// Flush synchronously transmits all buffered spans, logs, and metrics
// without shutting down the client (ideal for cron workers and serverless handlers).
func (c *Client) Flush() {
	if c == nil {
		return
	}
	done := make(chan struct{})
	select {
	case <-c.stopCh:
	case c.flushCh <- done:
		<-done
	}
}

// Flush flushes the global Obziv client if initialized.
func Flush() {
	if c := GetClient(); c != nil {
		c.Flush()
	}
}

// Close gracefully flushes remaining spans, logs, and metrics and releases worker resources.
func (c *Client) Close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.stopCh:
		return
	default:
		close(c.stopCh)
	}
	c.wg.Wait()
}

// Context helpers for Trace and Parent Span propagation

// WithTrace returns a new Context bearing trace and parent span identifiers.
func WithTrace(ctx context.Context, traceID, spanID string) context.Context {
	ctx = context.WithValue(ctx, traceIDKey, traceID)
	return context.WithValue(ctx, spanIDKey, spanID)
}

// TraceFromContext extracts the active trace ID from context.
func TraceFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if val, ok := ctx.Value(traceIDKey).(string); ok {
		return val
	}
	return ""
}

// SpanFromContext extracts the active parent span ID from context.
func SpanFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if val, ok := ctx.Value(spanIDKey).(string); ok {
		return val
	}
	return ""
}

// CaptureException records an error span correlated with the active trace context.
func CaptureException(ctx context.Context, err error, attrs map[string]interface{}) {
	if err == nil {
		return
	}
	client := GetClient()
	if client == nil {
		return
	}
	traceID := TraceFromContext(ctx)
	if traceID == "" {
		traceID = fmt.Sprintf("tr_err_%s", randomHex(8))
	}
	parentID := SpanFromContext(ctx)
	pc, file, line, ok := runtime.Caller(1)
	funcName := ""
	if ok {
		if f := runtime.FuncForPC(pc); f != nil {
			funcName = f.Name()
		}
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	spanAttrs := map[string]interface{}{
		"error.type": fmt.Sprintf("%T", err),
	}
	for k, v := range attrs {
		spanAttrs[k] = v
	}
	client.RecordSpan(Span{
		TraceID:      traceID,
		SpanID:       fmt.Sprintf("sp_err_%s", randomHex(6)),
		ParentSpanID: parentID,
		Name:         fmt.Sprintf("exception: %T", err),
		Kind:         "internal",
		StartTime:    now,
		EndTime:      now,
		DurationMS:   0,
		StatusCode:   "ERROR",
		ErrorMessage: err.Error(),
		FilePath:     file,
		LineNumber:   line,
		FunctionName: funcName,
		Attributes:   spanAttrs,
	})
}

// StartSpan begins an instrumented span under the current context.
func StartSpan(ctx context.Context, name, kind string) (context.Context, func(err error)) {
	if ctx == nil {
		ctx = context.Background()
	}
	traceID := TraceFromContext(ctx)
	if traceID == "" {
		traceID = fmt.Sprintf("tr_%s", randomHex(8))
	}
	parentID := SpanFromContext(ctx)
	spanID := fmt.Sprintf("sp_%s", randomHex(6))

	pc, file, line, ok := runtime.Caller(1)
	funcName := ""
	if ok {
		if f := runtime.FuncForPC(pc); f != nil {
			funcName = f.Name()
		}
	}

	newCtx := WithTrace(ctx, traceID, spanID)
	startTime := time.Now()

	endFn := func(err error) {
		durMS := float64(time.Since(startTime).Microseconds()) / 1000.0
		statusCode := "OK"
		errMsg := ""
		if err != nil {
			statusCode = "ERROR"
			errMsg = err.Error()
		}

		span := Span{
			TraceID:      traceID,
			SpanID:       spanID,
			ParentSpanID: parentID,
			Name:         name,
			Kind:         kind,
			StartTime:    startTime.UTC().Format(time.RFC3339Nano),
			EndTime:      time.Now().UTC().Format(time.RFC3339Nano),
			DurationMS:   durMS,
			StatusCode:   statusCode,
			ErrorMessage: errMsg,
			FilePath:     file,
			LineNumber:   line,
			FunctionName: funcName,
		}

		client := GetClient()
		if client != nil {
			client.RecordSpan(span)
		}
	}

	return newCtx, endFn
}

// StartJob starts a parent Worker trace for standalone cron jobs, queue consumers,
// or background goroutines so nested DB and external HTTP spans attach cleanly.
func StartJob(ctx context.Context, name string) (context.Context, func(err error)) {
	if ctx == nil {
		ctx = context.Background()
	}
	traceID := fmt.Sprintf("tr_job_%s", randomHex(8))
	spanID := fmt.Sprintf("sp_job_%s", randomHex(6))
	newCtx := WithTrace(ctx, traceID, spanID)
	startTime := time.Now()
	spanName := name
	if !strings.HasPrefix(name, "JOB ") && !strings.HasPrefix(name, "CRON ") {
		spanName = "JOB " + name
	}

	pc, file, line, ok := runtime.Caller(1)
	funcName := ""
	if ok {
		if f := runtime.FuncForPC(pc); f != nil {
			funcName = f.Name()
		}
	}

	endFn := func(err error) {
		durMS := float64(time.Since(startTime).Microseconds()) / 1000.0
		statusCode := "OK"
		errMsg := ""
		if err != nil {
			statusCode = "ERROR"
			errMsg = err.Error()
		}
		if client := GetClient(); client != nil {
			client.RecordSpan(Span{
				TraceID:      traceID,
				SpanID:       spanID,
				Name:         spanName,
				Kind:         "worker",
				StartTime:    startTime.UTC().Format(time.RFC3339Nano),
				EndTime:      time.Now().UTC().Format(time.RFC3339Nano),
				DurationMS:   durMS,
				StatusCode:   statusCode,
				ErrorMessage: errMsg,
				FilePath:     file,
				LineNumber:   line,
				FunctionName: funcName,
				Attributes: map[string]interface{}{
					"process.component": "worker",
				},
			})
		}
	}
	return newCtx, endFn
}
