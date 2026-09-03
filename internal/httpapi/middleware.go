// Package httpapi implements GhostGuard's HTTP surface. This file provides the structured
// request-logging middleware referenced (but not code-specified) by implementation.md's repo
// layout (§0.4) and deferred by server.go's original chimiddleware.Logger placeholder.
package httpapi

import (
	"log/slog"
	"net/http"
	"time"

	chimiddleware "github.com/go-chi/chi/v5/middleware"
)

// RequestLogger returns middleware that logs one structured line per request via log/slog:
// method, path, status, bytes written, duration, and remote address. It replaces server.go's
// chimiddleware.Logger placeholder (see the comment removed there in this same change) with a
// project-native structured logger consistent with the rest of the codebase's log/slog usage.
//
// Status-aware level: 5xx logs at Error, 4xx at Warn, everything else at Info — so a spike in
// server errors is grep-able / alertable without scanning every request line.
func RequestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// chimiddleware.WrapResponseWriter is the standard way to observe the status code and
		// byte count a downstream handler actually wrote, since http.ResponseWriter itself
		// exposes neither after the fact. Reusing chi's implementation avoids hand-rolling an
		// equivalent — chimiddleware is already an import server.go depends on.
		ww := chimiddleware.NewWrapResponseWriter(w, r.ProtoMajor)

		defer func() {
			duration := time.Since(start)
			attrs := []any{
				"method", r.Method,
				"path", r.URL.Path,
				"status", ww.Status(),
				"bytes", ww.BytesWritten(),
				"duration_ms", float64(duration) / float64(time.Millisecond),
				"remote_addr", r.RemoteAddr,
			}

			switch {
			case ww.Status() >= 500:
				slog.Error("http request", attrs...)
			case ww.Status() >= 400:
				slog.Warn("http request", attrs...)
			default:
				slog.Info("http request", attrs...)
			}
		}()

		next.ServeHTTP(ww, r)
	})
}
