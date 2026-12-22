package nethttp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/INNOVION-LABS/obziv-sdk-go"
)

const maxPayloadCaptureBytes = 8192

var sensitivePayloadKeys = []string{
	"authorization", "api_key", "apikey", "token", "secret", "password", "x-api-key",
}

// Options customizes HTTP middleware behavior.
type Options struct {
	IgnorePaths     []string
	CapturePayloads *bool
}

func isCapturableContentType(ct string) bool {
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

func sanitizeValue(val interface{}) interface{} {
	switch v := val.(type) {
	case map[string]interface{}:
		out := make(map[string]interface{}, len(v))
		for k, item := range v {
			kl := strings.ToLower(k)
			redacted := false
			for _, sk := range sensitivePayloadKeys {
				if strings.Contains(kl, sk) {
					redacted = true
					break
				}
			}
			if redacted {
				out[k] = "***REDACTED***"
			} else {
				out[k] = sanitizeValue(item)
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
			out[i] = sanitizeValue(v[i])
		}
		return out
	default:
		return v
	}
}

func sanitizePayloadBytes(raw []byte) interface{} {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	var parsed interface{}
	if err := json.Unmarshal(trimmed, &parsed); err == nil {
		cleaned := sanitizeValue(parsed)
		if b, err := json.Marshal(cleaned); err == nil && len(b) > 2000 {
			return map[string]interface{}{"_truncated": true, "preview": string(b[:2000])}
		}
		return cleaned
	}
	s := string(trimmed)
	if len(s) > 2000 {
		return s[:2000] + "...(truncated)"
	}
	return s
}

var defaultIgnorePaths = []string{
	"/health", "/health/",
	"/healthz", "/healthz/",
	"/ready", "/ready/",
	"/livez", "/livez/",
	"/metrics", "/metrics/",
}

func shouldIgnorePath(path string, custom []string) bool {
	if strings.HasPrefix(path, "/static/") {
		return true
	}
	list := defaultIgnorePaths
	if len(custom) > 0 {
		list = custom
	}
	for _, p := range list {
		if path == p {
			return true
		}
	}
	return false
}

func isPrivateIP(raw string) bool {
	host := strings.TrimSpace(raw)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return true
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified()
}

func extractClientIP(r *http.Request) string {
	var candidates []string
	for _, hdr := range []string{"CF-Connecting-IP", "True-Client-IP"} {
		if v := strings.TrimSpace(r.Header.Get(hdr)); v != "" {
			candidates = append(candidates, v)
		}
	}
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		for _, part := range strings.Split(xff, ",") {
			if p := strings.TrimSpace(part); p != "" {
				candidates = append(candidates, p)
			}
		}
	}
	if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
		candidates = append(candidates, realIP)
	}
	if remote := strings.TrimSpace(r.RemoteAddr); remote != "" {
		if h, _, err := net.SplitHostPort(remote); err == nil {
			candidates = append(candidates, h)
		} else {
			candidates = append(candidates, remote)
		}
	}
	for _, ip := range candidates {
		if !isPrivateIP(ip) {
			return ip
		}
	}
	if len(candidates) > 0 {
		return candidates[0]
	}
	return ""
}

type responseWriterInterceptor struct {
	http.ResponseWriter
	statusCode      int
	wroteHeader     bool
	bytesWritten    int
	capturePayloads bool
	respBuf         bytes.Buffer
}

func (rw *responseWriterInterceptor) WriteHeader(code int) {
	if !rw.wroteHeader {
		rw.statusCode = code
		rw.wroteHeader = true
	}
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriterInterceptor) Write(b []byte) (int, error) {
	if !rw.wroteHeader {
		rw.statusCode = http.StatusOK
		rw.wroteHeader = true
	}
	n, err := rw.ResponseWriter.Write(b)
	rw.bytesWritten += n
	if rw.capturePayloads && n > 0 && rw.respBuf.Len() < maxPayloadCaptureBytes {
		if isCapturableContentType(rw.Header().Get("Content-Type")) {
			rem := maxPayloadCaptureBytes - rw.respBuf.Len()
			take := n
			if take > rem {
				take = rem
			}
			_, _ = rw.respBuf.Write(b[:take])
		}
	}
	return n, err
}

func (rw *responseWriterInterceptor) Flush() {
	if flusher, ok := rw.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (rw *responseWriterInterceptor) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

func extractJSONErrorMessage(raw []byte) string {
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

func findPanicOrigin() (file string, line int, fnName string) {
	var pcs [16]uintptr
	n := runtime.Callers(3, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if !strings.HasPrefix(frame.Function, "runtime.") && !strings.Contains(frame.Function, "/middleware/nethttp.") {
			return frame.File, frame.Line, frame.Function
		}
		if !more {
			break
		}
	}
	return "", 0, ""
}

// Middleware creates an HTTP middleware compatible with standard net/http, Chi, Echo, and Fiber.
func Middleware(client *obziv.Client) func(http.Handler) http.Handler {
	return MiddlewareWithOptions(client, Options{})
}

// MiddlewareWithOptions creates an HTTP middleware with custom ignore paths.
func MiddlewareWithOptions(client *obziv.Client, opts Options) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if shouldIgnorePath(r.URL.Path, opts.IgnorePaths) {
				next.ServeHTTP(w, r)
				return
			}

			traceID := r.Header.Get("X-Trace-ID")
			if traceID == "" {
				traceID = r.Header.Get("X-Request-ID")
			}
			if traceID == "" {
				traceID = fmt.Sprintf("trc_go_%d", time.Now().UnixNano())
			}
			rootSpanID := fmt.Sprintf("spn_root_%d", time.Now().UnixNano()%100000000)

			ctx := obziv.WithTrace(r.Context(), traceID, rootSpanID)
			r = r.WithContext(ctx)
			w.Header().Set("X-Trace-ID", traceID)

			capturePayloads := opts.CapturePayloads == nil || *opts.CapturePayloads
			var reqPayloadBytes []byte
			if capturePayloads && r.Body != nil && r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions && isCapturableContentType(r.Header.Get("Content-Type")) {
				if r.ContentLength <= 0 || r.ContentLength <= maxPayloadCaptureBytes {
					if raw, err := io.ReadAll(io.LimitReader(r.Body, maxPayloadCaptureBytes+1)); err == nil {
						if len(raw) <= maxPayloadCaptureBytes {
							reqPayloadBytes = raw
							r.Body = io.NopCloser(bytes.NewReader(raw))
						} else {
							r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(raw), r.Body))
						}
					}
				}
			}

			rw := &responseWriterInterceptor{
				ResponseWriter:  w,
				statusCode:      http.StatusOK,
				capturePayloads: capturePayloads,
			}

			start := time.Now()
			var panicVal interface{}
			var panicFile string
			var panicLine int
			var panicFunc string

			defer func() {
				if rec := recover(); rec != nil {
					panicVal = rec
					rw.statusCode = http.StatusInternalServerError
					panicFile, panicLine, panicFunc = findPanicOrigin()
				}

				durMS := float64(time.Since(start).Microseconds()) / 1000.0
				status := "OK"
				errMsg := ""
				if panicVal != nil {
					status = "ERROR"
					errMsg = fmt.Sprintf("panic: %v", panicVal)
				} else if rw.statusCode >= 500 {
					status = "ERROR"
					if extracted := extractJSONErrorMessage(rw.respBuf.Bytes()); extracted != "" {
						errMsg = extracted
					} else {
						errMsg = fmt.Sprintf("HTTP %d on %s %s", rw.statusCode, r.Method, r.URL.Path)
					}
				}

				clientIP := extractClientIP(r)
				country := r.Header.Get("CF-IPCountry")
				if country == "" {
					country = r.Header.Get("X-Country-Code")
				}
				if country == "" {
					country = r.Header.Get("X-Vercel-IP-Country")
				}
				city := r.Header.Get("CF-IPCity")
				if city == "" {
					city = r.Header.Get("X-Vercel-IP-City")
				}

				rssMB := obziv.SampleMemoryRSSMB()

				proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Protocol"))
				if proto == "" {
					proto = strings.TrimSpace(r.Header.Get("X-HTTP-Version"))
				}
				if proto == "" {
					via := strings.ToLower(strings.TrimSpace(r.Header.Get("Via")))
					if strings.HasPrefix(via, "3.") || strings.Contains(via, "h3") {
						proto = "HTTP/3"
					} else if strings.HasPrefix(via, "2.") || strings.Contains(via, "h2") {
						proto = "HTTP/2"
					}
				}
				if proto == "" {
					proto = r.Proto
				}

				attrs := map[string]interface{}{
					"http.method":           r.Method,
					"http.path":             r.URL.Path,
					"http.route":            r.URL.Path,
					"http.status_code":      rw.statusCode,
					"http.user_agent":       r.UserAgent(),
					"http.remote_addr":      r.RemoteAddr,
					"http.client_ip":        clientIP,
					"http.referer":          obziv.SanitizeReferer(r.Referer()),
					"http.protocol":         proto,
					"http.country":          country,
					"http.city":             city,
					"process.component":     "api",
					"process.memory.rss_mb": rssMB,
				}
				if rw.bytesWritten > 0 {
					attrs["http.response_bytes"] = rw.bytesWritten
				}
				if r.URL.RawQuery != "" {
					attrs["http.query_string"] = obziv.SanitizeQueryString(r.URL.RawQuery)
				}

				span := obziv.Span{
					TraceID:      traceID,
					SpanID:       rootSpanID,
					Name:         fmt.Sprintf("%s %s", r.Method, r.URL.Path),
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
				if capturePayloads {
					if len(reqPayloadBytes) > 0 {
						span.InputPayload = obziv.SanitizePayloadBytes(reqPayloadBytes)
					}
					if rw.respBuf.Len() > 0 {
						span.OutputPayload = obziv.SanitizePayloadBytes(rw.respBuf.Bytes())
					}
				}

				if client != nil {
					client.RecordSpan(span)
				} else if globalClient := obziv.GetClient(); globalClient != nil {
					globalClient.RecordSpan(span)
				}

				if panicVal != nil {
					panic(panicVal)
				}
			}()

			next.ServeHTTP(rw, r)
		})
	}
}
