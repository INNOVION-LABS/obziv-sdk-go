package obziv

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
)

// LogEntry represents a structured log record sent to Obziv.
type LogEntry struct {
	Timestamp    string                 `json:"timestamp"`
	Level        string                 `json:"level"`
	Message      string                 `json:"message"`
	Logger       string                 `json:"logger,omitempty"`
	TraceID      string                 `json:"trace_id,omitempty"`
	SpanID       string                 `json:"span_id,omitempty"`
	FilePath     string                 `json:"file_path,omitempty"`
	LineNumber   int                    `json:"line_number,omitempty"`
	FunctionName string                 `json:"function_name,omitempty"`
	Attributes   map[string]interface{} `json:"attributes,omitempty"`
}

// MetricPoint represents a single numeric metric sample sent to Obziv.
type MetricPoint struct {
	Timestamp  string                 `json:"timestamp"`
	Name       string                 `json:"name"`
	Value      float64                `json:"value"`
	Unit       string                 `json:"unit,omitempty"`
	Type       string                 `json:"type,omitempty"` // gauge, counter, histogram
	TraceID    string                 `json:"trace_id,omitempty"`
	Attributes map[string]interface{} `json:"attributes,omitempty"`
}

// RecordLog sends a structured log entry asynchronously to Obziv (/api/v1/telemetry/logs),
// automatically correlating active trace_id and span_id from ctx when present.
func (c *Client) RecordLog(ctx context.Context, level, message string, attrs map[string]interface{}) {
	if c == nil || c.cfg.APIKey == "" {
		return
	}
	lvl := strings.ToUpper(strings.TrimSpace(level))
	if lvl == "" {
		lvl = "INFO"
	}
	pc, file, line, ok := runtime.Caller(1)
	funcName := ""
	if ok {
		if f := runtime.FuncForPC(pc); f != nil {
			funcName = f.Name()
		}
	}
	entry := LogEntry{
		Timestamp:    time.Now().UTC().Format(time.RFC3339Nano),
		Level:        lvl,
		Message:      message,
		TraceID:      TraceFromContext(ctx),
		SpanID:       SpanFromContext(ctx),
		FilePath:     file,
		LineNumber:   line,
		FunctionName: funcName,
		Attributes:   attrs,
	}
	c.postJSONAsync("/api/v1/telemetry/logs", map[string]interface{}{
		"service_name": c.cfg.ServiceName,
		"environment":  c.cfg.Environment,
		"logs":         []LogEntry{entry},
	})
}

// RecordMetric sends a numeric metric point asynchronously to Obziv (/api/v1/telemetry/metrics).
func (c *Client) RecordMetric(name string, value float64, unit, metricType string, attrs map[string]interface{}) {
	if c == nil || c.cfg.APIKey == "" || strings.TrimSpace(name) == "" {
		return
	}
	if metricType == "" {
		metricType = "gauge"
	}
	pt := MetricPoint{
		Timestamp:  time.Now().UTC().Format(time.RFC3339Nano),
		Name:       name,
		Value:      value,
		Unit:       unit,
		Type:       metricType,
		Attributes: attrs,
	}
	c.postJSONAsync("/api/v1/telemetry/metrics", map[string]interface{}{
		"service_name": c.cfg.ServiceName,
		"environment":  c.cfg.Environment,
		"metrics":      []MetricPoint{pt},
	})
}

func (c *Client) postJSONAsync(path string, payload interface{}) {
	if c == nil || c.asyncQueue == nil {
		return
	}
	select {
	case <-c.stopCh:
	case c.asyncQueue <- asyncPostItem{path: path, payload: payload}:
	default:
		// Bounded queue full; drop telemetry item rather than spawning unbounded goroutines
	}
}

func (c *Client) postJSON(path string, payload interface{}) {
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	base := strings.TrimRight(c.cfg.BaseURL, "/")
	req, err := http.NewRequest(http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return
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

// SlogHandler implements Go's standard log/slog.Handler, forwarding structured logs
// to Obziv with trace/span correlation and optional passthrough to a downstream handler.
type SlogHandler struct {
	client *Client
	next   slog.Handler
	level  slog.Leveler
	attrs  []slog.Attr
	group  string
}

// NewSlogHandler creates an slog.Handler that ships logs to Obziv while optionally
// delegating to an existing handler (e.g., slog.NewJSONHandler(os.Stdout, nil)).
func NewSlogHandler(client *Client, next slog.Handler, minLevel slog.Leveler) *SlogHandler {
	if minLevel == nil {
		minLevel = slog.LevelInfo
	}
	return &SlogHandler{
		client: client,
		next:   next,
		level:  minLevel,
	}
}

func (h *SlogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	if h.next != nil && h.next.Enabled(ctx, level) {
		return true
	}
	return level >= h.level.Level()
}

func (h *SlogHandler) Handle(ctx context.Context, r slog.Record) error {
	var err error
	if h.next != nil && h.next.Enabled(ctx, r.Level) {
		err = h.next.Handle(ctx, r)
	}
	if h.client != nil && r.Level >= h.level.Level() {
		attrs := make(map[string]interface{})
		for _, a := range h.attrs {
			key := a.Key
			if h.group != "" {
				key = h.group + "." + key
			}
			attrs[key] = a.Value.Any()
		}
		r.Attrs(func(a slog.Attr) bool {
			key := a.Key
			if h.group != "" {
				key = h.group + "." + key
			}
			attrs[key] = a.Value.Any()
			return true
		})

		entry := LogEntry{
			Timestamp:  r.Time.UTC().Format(time.RFC3339Nano),
			Level:      r.Level.String(),
			Message:    r.Message,
			TraceID:    TraceFromContext(ctx),
			SpanID:     SpanFromContext(ctx),
			Attributes: attrs,
		}
		if r.PC != 0 {
			frames := runtime.CallersFrames([]uintptr{r.PC})
			frame, _ := frames.Next()
			entry.FilePath = frame.File
			entry.LineNumber = frame.Line
			entry.FunctionName = frame.Function
		}
		h.client.postJSONAsync("/api/v1/telemetry/logs", map[string]interface{}{
			"service_name": h.client.cfg.ServiceName,
			"environment":  h.client.cfg.Environment,
			"logs":         []LogEntry{entry},
		})
	}
	return err
}

func (h *SlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	cp := *h
	cp.attrs = append(append([]slog.Attr(nil), h.attrs...), attrs...)
	if h.next != nil {
		cp.next = h.next.WithAttrs(attrs)
	}
	return &cp
}

func (h *SlogHandler) WithGroup(name string) slog.Handler {
	cp := *h
	if cp.group == "" {
		cp.group = name
	} else {
		cp.group = cp.group + "." + name
	}
	if h.next != nil {
		cp.next = h.next.WithGroup(name)
	}
	return &cp
}

// HTTPRequestMeta captures normalized request fields for framework-agnostic HTTP middleware
// (used by Gin, Echo, Fiber, Chi, and custom Go routers without third-party dependencies).
type HTTPRequestMeta struct {
	Method             string
	Path               string
	Route              string
	QueryString        string
	RemoteAddr         string
	ClientIP           string
	UserAgent          string
	Referer            string
	Country            string
	City               string
	TraceHeader        string
	Protocol           string
	RequestContentType string
	RequestBody        []byte
	GetResponsePayload func() (body []byte, contentType string)
}

var (
	sensitiveHTTPPayloadKeys = []string{
		"authorization", "api_key", "apikey", "token", "secret", "password", "passwd", "pwd",
		"x-api-key", "cookie", "set-cookie", "credit_card", "card_number", "cvv", "ssn",
		"private_key", "jwt", "session", "bearer", "pin",
	}
	sensitiveTextJSONRe   = regexp.MustCompile(`(?i)("[^"]*(?:password|passwd|pwd|secret|token|api_?key|authorization|cookie|credit_?card|card_?number|cvv|ssn|private_?key|jwt|session|bearer)[^"]*"\s*:\s*)("[^"\\]*(?:\\.[^"\\]*)*"|[^,}\]\s]+)`)
	sensitiveTextKVRe     = regexp.MustCompile(`(?i)\b([a-z0-9_.-]*(?:password|passwd|pwd|secret|token|api_?key|authorization|cookie|credit_?card|cvv|ssn|private_?key|jwt|session|bearer)[a-z0-9_.-]*\s*[:=]\s*)([^\s&;,"']+)`)
	sensitiveBearerRe     = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}`)
	cachedRSSBits         uint64
	cachedRSSUpdatedUnix  int64
)

// SampleMemoryRSSMB returns process memory RSS in MB, refreshed at most once every 15s
// to avoid Stop-The-World runtime.ReadMemStats pauses on hot HTTP request paths.
func SampleMemoryRSSMB() float64 {
	now := time.Now().Unix()
	prev := atomic.LoadInt64(&cachedRSSUpdatedUnix)
	if now-prev >= 15 && atomic.CompareAndSwapInt64(&cachedRSSUpdatedUnix, prev, now) {
		var memStats runtime.MemStats
		runtime.ReadMemStats(&memStats)
		mb := math.Round((float64(memStats.Sys)/(1024*1024))*100) / 100
		atomic.StoreUint64(&cachedRSSBits, math.Float64bits(mb))
		return mb
	}
	return math.Float64frombits(atomic.LoadUint64(&cachedRSSBits))
}

func isSensitiveKey(k string) bool {
	kl := strings.ToLower(k)
	for _, sk := range sensitiveHTTPPayloadKeys {
		if strings.Contains(kl, sk) {
			return true
		}
	}
	return false
}

func redactSensitiveText(s string) string {
	s = sensitiveTextJSONRe.ReplaceAllString(s, `$1"***REDACTED***"`)
	s = sensitiveTextKVRe.ReplaceAllString(s, `${1}***REDACTED***`)
	s = sensitiveBearerRe.ReplaceAllString(s, `Bearer ***REDACTED***`)
	return s
}

// SanitizeQueryString redacts sensitive query parameter values.
func SanitizeQueryString(rawQuery string) string {
	if strings.TrimSpace(rawQuery) == "" {
		return ""
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		return redactSensitiveText(rawQuery)
	}
	for k := range vals {
		if isSensitiveKey(k) {
			vals.Set(k, "***REDACTED***")
		}
	}
	return vals.Encode()
}

// SanitizeReferer strips userinfo/fragments and redacts sensitive query params in Referer headers.
func SanitizeReferer(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return redactSensitiveText(raw)
	}
	parsed.User = nil
	parsed.Fragment = ""
	if parsed.RawQuery != "" {
		parsed.RawQuery = SanitizeQueryString(parsed.RawQuery)
	}
	return parsed.String()
}

// IsCapturableContentType returns true for JSON, GraphQL, form, and plain-text payloads.
func IsCapturableContentType(ct string) bool {
	if ct == "" {
		return false
	}
	base := strings.ToLower(strings.TrimSpace(strings.SplitN(ct, ";", 2)[0]))
	switch base {
	case "application/json",
		"application/problem+json",
		"application/vnd.api+json",
		"application/x-www-form-urlencoded",
		"application/graphql",
		"text/plain":
		return true
	}
	return strings.HasSuffix(base, "+json")
}

func sanitizeHTTPValue(val interface{}) interface{} {
	switch v := val.(type) {
	case map[string]interface{}:
		out := make(map[string]interface{}, len(v))
		for k, item := range v {
			kl := strings.ToLower(k)
			redacted := false
			for _, sk := range sensitiveHTTPPayloadKeys {
				if strings.Contains(kl, sk) {
					redacted = true
					break
				}
			}
			if redacted {
				out[k] = "***REDACTED***"
			} else {
				out[k] = sanitizeHTTPValue(item)
			}
		}
		return out
	case []interface{}:
		limit := len(v)
		if limit > 20 {
			limit = 20
		}
		out := make([]interface{}, limit)
		for i := 0; i < limit; i++ {
			out[i] = sanitizeHTTPValue(v[i])
		}
		return out
	default:
		return v
	}
}

// SanitizePayloadBytes parses JSON or form-urlencoded bodies, redacts sensitive keys,
// applies regex redaction to truncated/plain text fallbacks, and caps output size.
func SanitizePayloadBytes(raw []byte) interface{} {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if len(trimmed) > 8192 {
		trimmed = trimmed[:8192]
	}
	var parsed interface{}
	if err := json.Unmarshal(trimmed, &parsed); err == nil {
		cleaned := sanitizeHTTPValue(parsed)
		if b, err := json.Marshal(cleaned); err == nil && len(b) > 2000 {
			return map[string]interface{}{"_truncated": true, "preview": redactSensitiveText(string(b[:2000]))}
		}
		return cleaned
	}
	s := string(trimmed)
	// Handle application/x-www-form-urlencoded cleanly without leaking secrets
	if !strings.HasPrefix(s, "{") && !strings.HasPrefix(s, "[") && strings.Contains(s, "=") {
		if vals, err := url.ParseQuery(s); err == nil && len(vals) > 0 {
			out := make(map[string]interface{}, len(vals))
			for k, v := range vals {
				if isSensitiveKey(k) {
					out[k] = "***REDACTED***"
				} else if len(v) == 1 {
					out[k] = v[0]
				} else {
					out[k] = v
				}
			}
			return out
		}
	}
	s = redactSensitiveText(s)
	if len(s) > 2000 {
		return s[:2000] + "...(truncated)"
	}
	return s
}

func extractHTTPJSONError(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	var obj map[string]interface{}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return ""
	}
	for _, key := range []string{"error", "message", "detail"} {
		if val, ok := obj[key].(string); ok && strings.TrimSpace(val) != "" {
			s := strings.TrimSpace(val)
			if len(s) > 400 {
				return s[:400]
			}
			return s
		}
	}
	return ""
}

// ExtractBestClientIP picks the first public IP across common proxy headers and remote addr.
func ExtractBestClientIP(candidates ...string) string {
	var all []string
	for _, raw := range candidates {
		for _, part := range strings.Split(raw, ",") {
			p := strings.TrimSpace(part)
			if p == "" {
				continue
			}
			if h, _, err := net.SplitHostPort(p); err == nil {
				p = h
			}
			all = append(all, p)
		}
	}
	for _, ipStr := range all {
		ip := net.ParseIP(ipStr)
		if ip != nil && !ip.IsLoopback() && !ip.IsPrivate() && !ip.IsLinkLocalUnicast() && !ip.IsLinkLocalMulticast() && !ip.IsUnspecified() {
			return ipStr
		}
	}
	if len(all) > 0 {
		return all[0]
	}
	return ""
}

// ObserveHTTP instruments any Go HTTP framework request (Gin, Echo, Fiber, Chi, net/http)
// and records a correlated HTTP span with status code, latency, redacted payloads, and errors.
func ObserveHTTP(
	ctx context.Context,
	client *Client,
	meta HTTPRequestMeta,
	setTraceHeader func(traceID string),
	next func(ctx context.Context) (statusCode int, err error),
) (statusCode int, err error) {
	traceID := strings.TrimSpace(meta.TraceHeader)
	if traceID == "" {
		traceID = fmt.Sprintf("tr_go_%s", randomHex(8))
	}
	spanID := fmt.Sprintf("sp_%s", randomHex(6))
	reqCtx := WithTrace(ctx, traceID, spanID)

	if setTraceHeader != nil {
		setTraceHeader(traceID)
	}

	start := time.Now()
	var panicVal interface{}
	var panicFile string
	var panicLine int
	var panicFunc string

	defer func() {
		if rec := recover(); rec != nil {
			panicVal = rec
			statusCode = http.StatusInternalServerError
			var pcs [16]uintptr
			n := runtime.Callers(3, pcs[:])
			frames := runtime.CallersFrames(pcs[:n])
			for {
				frame, more := frames.Next()
				if !strings.HasPrefix(frame.Function, "runtime.") && !strings.Contains(frame.Function, "obziv-sdk-go") {
					panicFile = frame.File
					panicLine = frame.Line
					panicFunc = frame.Function
					break
				}
				if !more {
					break
				}
			}
		}

		durMS := float64(time.Since(start).Microseconds()) / 1000.0
		if statusCode == 0 {
			statusCode = http.StatusOK
		}

		var respBody []byte
		var respCT string
		if meta.GetResponsePayload != nil {
			respBody, respCT = meta.GetResponsePayload()
		}

		status := "OK"
		errMsg := ""
		if panicVal != nil {
			status = "ERROR"
			errMsg = fmt.Sprintf("panic: %v", panicVal)
		} else if err != nil || statusCode >= 500 {
			status = "ERROR"
			if err != nil {
				errMsg = err.Error()
			} else if extracted := extractHTTPJSONError(respBody); extracted != "" {
				errMsg = extracted
			} else {
				errMsg = fmt.Sprintf("HTTP %d on %s %s", statusCode, meta.Method, meta.Path)
			}
		}

		route := meta.Route
		if route == "" {
			route = meta.Path
		}

		rssMB := SampleMemoryRSSMB()

		attrs := map[string]interface{}{
			"http.method":           meta.Method,
			"http.path":             meta.Path,
			"http.route":            route,
			"http.status_code":      statusCode,
			"http.client_ip":        meta.ClientIP,
			"http.remote_addr":      meta.RemoteAddr,
			"http.user_agent":       meta.UserAgent,
			"http.referer":          SanitizeReferer(meta.Referer),
			"http.country":          meta.Country,
			"http.city":             meta.City,
			"http.protocol":         meta.Protocol,
			"process.component":     "api",
			"process.memory.rss_mb": rssMB,
		}
		if len(respBody) > 0 {
			attrs["http.response_bytes"] = len(respBody)
		}
		if meta.QueryString != "" {
			attrs["http.query_string"] = SanitizeQueryString(meta.QueryString)
		}

		span := Span{
			TraceID:      traceID,
			SpanID:       spanID,
			Name:         fmt.Sprintf("%s %s", meta.Method, route),
			Kind:         "http",
			StartTime:    start.UTC().Format(time.RFC3339Nano),
			EndTime:      time.Now().UTC().Format(time.RFC3339Nano),
			DurationMS:   durMS,
			StatusCode:   status,
			ErrorMessage: errMsg,
			FilePath:     panicFile,
			LineNumber:   panicLine,
			FunctionName: panicFunc,
			Attributes:   attrs,
		}
		if len(meta.RequestBody) > 0 && IsCapturableContentType(meta.RequestContentType) {
			span.InputPayload = SanitizePayloadBytes(meta.RequestBody)
		}
		if len(respBody) > 0 && IsCapturableContentType(respCT) {
			span.OutputPayload = SanitizePayloadBytes(respBody)
		}

		if client != nil {
			client.RecordSpan(span)
		} else if globalClient := GetClient(); globalClient != nil {
			globalClient.RecordSpan(span)
		}

		if panicVal != nil {
			panic(panicVal)
		}
	}()

	statusCode, err = next(reqCtx)
	return statusCode, err
}
