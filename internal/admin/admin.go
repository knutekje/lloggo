// Package admin serves the operational HTTP endpoints on a port separate from
// the data plane: Prometheus metrics, Kubernetes probes and optional pprof.
//
//	GET /metrics   Prometheus exposition
//	GET /livez     200 while the process is running (liveness probe)
//	GET /readyz    200 once serving, 503 while starting or shutting down
//	               (readiness probe; flipped to 503 on SIGTERM so the pod is
//	               removed from Service endpoints before connections drop)
//	/debug/pprof/  only when enabled
package admin

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/pprof"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Admin is the HTTP side of the service.
type Admin struct {
	ready atomic.Bool
	srv   *http.Server
}

// New builds the admin server. It starts not-ready.
func New(gatherer prometheus.Gatherer, enablePprof bool) *Admin {
	a := &Admin{}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !a.ready.Load() {
			http.Error(w, "not ready\n", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok\n"))
	})
	if enablePprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	a.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return a
}

// Handler returns the HTTP handler (useful for tests).
func (a *Admin) Handler() http.Handler { return a.srv.Handler }

// SetReady flips the readiness probe.
func (a *Admin) SetReady(ready bool) { a.ready.Store(ready) }

// Serve serves on ln until Shutdown; it returns nil after a clean shutdown.
func (a *Admin) Serve(ln net.Listener) error {
	if err := a.srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Shutdown stops the HTTP server.
func (a *Admin) Shutdown(ctx context.Context) error { return a.srv.Shutdown(ctx) }
