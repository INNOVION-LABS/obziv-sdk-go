package obziv

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
)

func captureCallerLocation() (filePath string, lineNum int, funcName string) {
	var pcs [16]uintptr
	n := runtime.Callers(2, pcs[:])
	if n == 0 {
		return "", 0, ""
	}
	cwd, _ := os.Getwd()
	cwd = strings.TrimRight(strings.ReplaceAll(cwd, "\\", "/"), "/")
	frames := runtime.CallersFrames(pcs[:n])
	for {
		fr, more := frames.Next()
		f := strings.ReplaceAll(fr.File, "\\", "/")
		fn := fr.Function
		skip := f == "" ||
			strings.Contains(f, "obziv-sdk-go") ||
			strings.HasPrefix(fn, "runtime.") ||
			strings.HasPrefix(fn, "net/http.") ||
			strings.HasPrefix(fn, "database/sql.") ||
			strings.Contains(f, "/src/net/http/") ||
			strings.Contains(f, "/src/database/sql/") ||
			strings.Contains(f, "/src/runtime/")
		if !skip {
			if cwd != "" && strings.HasPrefix(f, cwd+"/") {
				f = f[len(cwd)+1:]
			}
			return f, fr.Line, fn
		}
		if !more {
			break
		}
	}
	return "", 0, ""
}

var (
	sqlTableRe            = regexp.MustCompile(`(?i)\b(?:FROM|INTO|UPDATE|JOIN|TABLE)\s+(?:ONLY\s+)?["` + "`" + `\[\]]?([a-zA-Z0-9_.]+)["` + "`" + `\[\]]?`)
	sensitiveQueryKeys    = []string{"key", "token", "secret", "auth", "password", "apikey", "api_key", "sig"}
	defaultTransportMu    sync.Mutex
	defaultTransportBound bool
)

func sanitizeExternalURL(raw string) (cleanURL, host, path string) {
	parsed, err := url.Parse(raw)
	if err != nil {
		if len(raw) > 500 {
			return raw[:500], "", "/"
		}
		return raw, "", "/"
	}
	parsed.User = nil
	if parsed.RawQuery != "" {
		q := parsed.Query()
		for k, vals := range q {
			lk := strings.ToLower(k)
			for _, s := range sensitiveQueryKeys {
				if strings.Contains(lk, s) && len(vals) > 0 {
					q.Set(k, "[REDACTED]")
					break
				}
			}
		}
		parsed.RawQuery = q.Encode()
	}
	out := parsed.String()
	if len(out) > 500 {
		out = out[:500]
	}
	p := parsed.Path
	if p == "" {
		p = "/"
	}
	return out, parsed.Host, p
}

func isObzivIngestURL(rawURL string) bool {
	u := strings.ToLower(rawURL)
	c := GetClient()
	base := ""
	if c != nil {
		base = strings.ToLower(strings.TrimRight(c.cfg.BaseURL, "/"))
	}
	if base != "" && strings.HasPrefix(u, base) {
		return true
	}
	return strings.Contains(u, "/api/v1/telemetry/") && (base == "" || strings.Contains(u, base))
}

func parseSQLSummary(query string) (op, table, stmt string) {
	collapsed := strings.Join(strings.Fields(strings.TrimSpace(query)), " ")
	if collapsed == "" {
		return "QUERY", "", ""
	}
	parts := strings.SplitN(collapsed, " ", 2)
	op = strings.ToUpper(strings.Trim(parts[0], "();"))
	if op == "" {
		op = "QUERY"
	}
	if m := sqlTableRe.FindStringSubmatch(collapsed); len(m) > 1 {
		table = m[1]
	}
	stmt = collapsed
	if len(stmt) > 500 {
		stmt = stmt[:500]
	}
	return op, table, stmt
}

// HTTPTransport is an http.RoundTripper that traces every outbound external HTTP call
// as an Obziv "external" span and propagates X-Trace-ID downstream.
type HTTPTransport struct {
	Base http.RoundTripper
}

// NewHTTPTransport wraps an existing http.RoundTripper (or http.DefaultTransport if nil).
func NewHTTPTransport(base http.RoundTripper) *HTTPTransport {
	if base == nil {
		base = http.DefaultTransport
	}
	return &HTTPTransport{Base: base}
}

// WrapHTTPClient attaches Obziv outbound tracing to any *http.Client in one line.
func WrapHTTPClient(client *http.Client) *http.Client {
	if client == nil {
		client = &http.Client{}
	}
	if _, already := client.Transport.(*HTTPTransport); !already {
		client.Transport = NewHTTPTransport(client.Transport)
	}
	return client
}

// InstrumentDefaultHTTPClient instruments http.DefaultClient globally so http.Get / http.Post
// calls automatically emit Obziv external service spans. Safe to call multiple times.
func InstrumentDefaultHTTPClient() {
	defaultTransportMu.Lock()
	defer defaultTransportMu.Unlock()
	if defaultTransportBound {
		return
	}
	defaultTransportBound = true
	base := http.DefaultTransport
	if http.DefaultClient.Transport != nil {
		base = http.DefaultClient.Transport
	}
	http.DefaultClient.Transport = NewHTTPTransport(base)
}

func (t *HTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	rawURL := req.URL.String()
	if isObzivIngestURL(rawURL) {
		return base.RoundTrip(req)
	}

	activeTraceID := TraceFromContext(req.Context())
	parentSpanID := SpanFromContext(req.Context())
	traceID := activeTraceID
	cloneReq := req.Clone(req.Context())
	if traceID != "" && cloneReq.Header.Get("X-Trace-ID") == "" {
		cloneReq.Header.Set("X-Trace-ID", traceID)
	}

	cleanURL, host, path := sanitizeExternalURL(rawURL)
	callerFile, callerLine, callerFunc := captureCallerLocation()
	start := time.Now()
	resp, err := base.RoundTrip(cloneReq)
	durMS := float64(time.Since(start).Microseconds()) / 1000.0

	status := "OK"
	errMsg := ""
	attrs := map[string]interface{}{
		"http.method":       req.Method,
		"http.url":          cleanURL,
		"http.host":         host,
		"http.path":         path,
		"http.client":       "net/http",
		"process.component": "external",
	}
	if err != nil {
		status = "ERROR"
		errMsg = err.Error()
	} else if resp != nil {
		attrs["http.status_code"] = resp.StatusCode
		if resp.ContentLength > 0 {
			attrs["http.response_bytes"] = resp.ContentLength
		}
		if resp.StatusCode >= 400 {
			status = "ERROR"
			errMsg = fmt.Sprintf("HTTP %d from %s%s", resp.StatusCode, host, path)
		}
	}

	// Suppress non-error orphan external HTTP calls outside an active trace (still capture all errors)
	if activeTraceID == "" && status != "ERROR" {
		return resp, err
	}
	if traceID == "" {
		traceID = "tr_ext_" + randomHex(8)
	}

	name := fmt.Sprintf("%s %s", req.Method, path)
	if host != "" {
		name = fmt.Sprintf("%s %s%s", req.Method, host, path)
	}

	if c := GetClient(); c != nil {
		c.RecordSpan(Span{
			TraceID:      traceID,
			SpanID:       "spn_ext_" + randomHex(6),
			ParentSpanID: parentSpanID,
			Name:         name,
			Kind:         "external",
			StartTime:    start.UTC().Format(time.RFC3339Nano),
			EndTime:      time.Now().UTC().Format(time.RFC3339Nano),
			DurationMS:   durMS,
			StatusCode:   status,
			ErrorMessage: errMsg,
			FilePath:     callerFile,
			LineNumber:   callerLine,
			FunctionName: callerFunc,
			Attributes:   attrs,
		})
	}
	return resp, err
}

// TraceDBQuery wraps any database, ORM (GORM/Ent/sqlx/pgx), or cache (Redis) operation
// and emits a structured "db" span nested under the active HTTP/Worker trace.
func TraceDBQuery(ctx context.Context, dbSystem string, query string, fn func(context.Context) error) error {
	traceID := TraceFromContext(ctx)
	parentSpanID := SpanFromContext(ctx)
	if traceID == "" {
		traceID = "tr_db_" + randomHex(8)
	}
	spanID := "spn_db_" + randomHex(6)
	childCtx := WithTrace(ctx, traceID, spanID)

	op, table, stmt := parseSQLSummary(query)
	file, line, funcName := captureCallerLocation()

	start := time.Now()
	err := fn(childCtx)
	durMS := float64(time.Since(start).Microseconds()) / 1000.0

	status := "OK"
	errMsg := ""
	if err != nil {
		status = "ERROR"
		errMsg = err.Error()
	}

	name := fmt.Sprintf("%s %s", strings.ToUpper(dbSystem), op)
	if table != "" {
		name = fmt.Sprintf("%s %s", op, table)
	}

	attrs := map[string]interface{}{
		"db.system":         dbSystem,
		"db.operation":      op,
		"process.component": "db",
	}
	if table != "" {
		attrs["db.sql.table"] = table
	}
	if stmt != "" {
		attrs["db.statement"] = stmt
	}

	if c := GetClient(); c != nil {
		c.RecordSpan(Span{
			TraceID:      traceID,
			SpanID:       spanID,
			ParentSpanID: parentSpanID,
			Name:         name,
			Kind:         "db",
			StartTime:    start.UTC().Format(time.RFC3339Nano),
			EndTime:      time.Now().UTC().Format(time.RFC3339Nano),
			DurationMS:   durMS,
			StatusCode:   status,
			ErrorMessage: errMsg,
			FilePath:     file,
			LineNumber:   line,
			FunctionName: funcName,
			Attributes:   attrs,
		})
	}
	return err
}

// TraceExternalCall traces any custom outbound gRPC, RPC, or third-party SDK call as an "external" span.
func TraceExternalCall(ctx context.Context, method string, targetURL string, fn func(context.Context) error) error {
	traceID := TraceFromContext(ctx)
	parentSpanID := SpanFromContext(ctx)
	if traceID == "" {
		traceID = "tr_ext_" + randomHex(8)
	}
	spanID := "spn_ext_" + randomHex(6)
	childCtx := WithTrace(ctx, traceID, spanID)

	cleanURL, host, path := sanitizeExternalURL(targetURL)
	callerFile, callerLine, callerFunc := captureCallerLocation()
	start := time.Now()
	err := fn(childCtx)
	durMS := float64(time.Since(start).Microseconds()) / 1000.0

	status := "OK"
	errMsg := ""
	if err != nil {
		status = "ERROR"
		errMsg = err.Error()
	}
	name := fmt.Sprintf("%s %s", strings.ToUpper(method), path)
	if host != "" {
		name = fmt.Sprintf("%s %s%s", strings.ToUpper(method), host, path)
	}
	if c := GetClient(); c != nil {
		c.RecordSpan(Span{
			TraceID:      traceID,
			SpanID:       spanID,
			ParentSpanID: parentSpanID,
			Name:         name,
			Kind:         "external",
			StartTime:    start.UTC().Format(time.RFC3339Nano),
			EndTime:      time.Now().UTC().Format(time.RFC3339Nano),
			DurationMS:   durMS,
			StatusCode:   status,
			ErrorMessage: errMsg,
			FilePath:     callerFile,
			LineNumber:   callerLine,
			FunctionName: callerFunc,
			Attributes: map[string]interface{}{
				"http.method":       strings.ToUpper(method),
				"http.url":          cleanURL,
				"http.host":         host,
				"http.path":         path,
				"process.component": "external",
			},
		})
	}
	return err
}
