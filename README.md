<p align="center">
  <a href="https://obziv.com">
    <img src="https://raw.githubusercontent.com/INNOVION-LABS/obziv-sdk-go/main/.github/assets/banner.svg" alt="Obziv Go SDK" width="100%" />
  </a>
</p>

<p align="center">
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-go/releases"><img src="https://img.shields.io/github/v/release/INNOVION-LABS/obziv-sdk-go?style=flat-square&color=D8CBB3&labelColor=1E1E1C" alt="Release" /></a>
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-go/actions/workflows/publish.yml"><img src="https://img.shields.io/github/actions/workflow/status/INNOVION-LABS/obziv-sdk-go/publish.yml?style=flat-square&label=CI&labelColor=1E1E1C" alt="CI" /></a>
  <a href="https://docs.obziv.com/sdks/go"><img src="https://img.shields.io/badge/docs-docs.obziv.com-D8CBB3?style=flat-square&labelColor=1E1E1C" alt="Docs" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-48C78E?style=flat-square&labelColor=1E1E1C" alt="MIT License" /></a>
</p>

Official zero-dependency Go SDK for [Obziv](https://obziv.com): distributed tracing, HTTP middleware (`net/http`, Fiber, Gin, Echo, Chi), `database/sql` and outbound `http.RoundTripper` instrumentation, structured `log/slog` shipping, custom metrics, and LLM telemetry.

## Features

- **Distributed Tracing & W3C `traceparent`**: Automatic end-to-end trace propagation across HTTP servers, outbound requests, and background workers.
- **Exact Source Attribution**: Captures caller `file_path:line_number` and local source context (`+/-5` lines) on database, HTTP, and error spans so issues jump straight to the offending line.
- **Automatic PII & Secret Redaction**: Strips passwords, API keys, bearer tokens, cookies, and sensitive query parameters before leaving your service.
- **Non-Blocking Async Batching**: Bounded in-memory queue with background flushing and graceful shutdown so telemetry never slows down user requests.
- **Zero-Config Production Defaults**: Defaults to `https://ingest.obziv.com` and reads `OBZIV_API_KEY`, `OBZIV_SERVICE_NAME`, and `OBZIV_ENVIRONMENT` from environment variables.

## Prerequisites: Get Your API Key

Before installing, you need an Obziv project API key (`OBZIV_API_KEY`):

1. Create a free account at [obziv.com/register](https://obziv.com/register) (or sign in at [obziv.com/login](https://obziv.com/login)).
2. Create a project inside your workspace.
3. Open **Project -> API Keys & Ingestion** and generate an API key (`obz_live_...`).
4. Set `OBZIV_API_KEY` in your environment before starting your app.

## Installation

```bash
go get github.com/INNOVION-LABS/obziv-sdk-go@v0.1.2
```

## Quickstart (`net/http`, Chi, Fiber, Gin, Echo)

```go
package main

import (
    "context"
    "net/http"
    "os"

    obziv "github.com/INNOVION-LABS/obziv-sdk-go"
    "github.com/INNOVION-LABS/obziv-sdk-go/middleware/nethttp"
)

func main() {
    client := obziv.Init(obziv.Config{
        APIKey:      os.Getenv("OBZIV_API_KEY"),
        ServiceName: "payments-go",
        Environment: "production",
    })
    defer client.Close()

    // Auto-trace all outbound http.DefaultClient calls
    obziv.InstrumentDefaultHTTPClient()

    mux := http.NewServeMux()
    mux.HandleFunc("/orders", func(w http.ResponseWriter, r *http.Request) {
        _ = obziv.TraceDBQuery(r.Context(), "postgresql", "SELECT * FROM orders WHERE active = true", func(ctx context.Context) error {
            return nil
        })
        w.Header().Set("Content-Type", "application/json")
        _, _ = w.Write([]byte(`{"ok":true}`))
    })

    _ = http.ListenAndServe(":8080", nethttp.Middleware(client)(mux))
}
```

## Supported Helpers

- **HTTP Middleware (`net/http`, Chi)**: `nethttp.Middleware(client)` / `nethttp.MiddlewareWithOptions(client, opts)`
- **Fiber / Gin / Echo Adapter**: `obziv.ObserveHTTP(...)` (zero framework dependency)
- **Database Tracing**: `obziv.WrapSQLDB(db, "postgresql")` and `obziv.TraceDBQuery(ctx, "postgresql", query, fn)`
- **Outbound HTTP**: `obziv.InstrumentDefaultHTTPClient()`, `obziv.WrapHTTPClient(httpClient)`, and `obziv.TraceExternalCall(...)`
- **Structured Logs**: `obziv.NewSlogHandler(client, slog.Default().Handler(), slog.LevelInfo)`
- **Background Jobs & Errors**: `obziv.StartJob(ctx, name)`, `obziv.StartSpan(ctx, name, kind)`, `obziv.CaptureException(ctx, err, attrs)`

## Configuration

| Environment Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `OBZIV_API_KEY` | Yes | - | Project API key (`obz_live_...`) from your Obziv dashboard |
| `OBZIV_SERVICE_NAME` | No | App default | Logical service name displayed in Obziv |
| `OBZIV_ENVIRONMENT` | No | `production` | Environment name (`production`, `staging`, `development`) |
| `OBZIV_INGEST_URL` | No | `https://ingest.obziv.com` | Collector endpoint URL |

## Documentation & Support

- Full SDK reference: [docs.obziv.com/sdks/go](https://docs.obziv.com/sdks/go)
- Issues & feature requests: [GitHub Issues](https://github.com/INNOVION-LABS/obziv-sdk-go/issues)
- Security disclosures: `security@obziv.com`

## License

MIT License. See [LICENSE](LICENSE) for details.
