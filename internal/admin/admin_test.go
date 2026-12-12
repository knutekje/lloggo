package admin_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/knutekje/lloggo/internal/admin"
	"github.com/knutekje/lloggo/internal/metrics"
	"github.com/knutekje/lloggo/internal/server"
	"github.com/knutekje/lloggo/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func get(t *testing.T, h http.Handler, method, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	b, _ := io.ReadAll(rec.Result().Body)
	return rec.Code, string(b)
}

func newAdmin(t *testing.T, pprof bool) (*admin.Admin, *testutil.Env) {
	env := testutil.StartServer(t, server.Config{})
	return admin.New(metrics.NewRegistry(env.Broker, env.Server, env.Store), pprof), env
}

func TestLivenessAlwaysOK(t *testing.T) {
	a, _ := newAdmin(t, false)
	if code, body := get(t, a.Handler(), "GET", "/livez"); code != 200 || !strings.Contains(body, "ok") {
		t.Fatalf("%d %q", code, body)
	}
}

func TestReadinessFollowsSetReady(t *testing.T) {
	a, _ := newAdmin(t, false)
	if code, _ := get(t, a.Handler(), "GET", "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("starts ready: %d", code)
	}
	a.SetReady(true)
	if code, _ := get(t, a.Handler(), "GET", "/readyz"); code != 200 {
		t.Fatalf("not ready after SetReady(true): %d", code)
	}
	a.SetReady(false) // what SIGTERM does
	if code, _ := get(t, a.Handler(), "GET", "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("still ready after SetReady(false): %d", code)
	}
	// Liveness must not follow readiness, or draining pods get killed.
	if code, _ := get(t, a.Handler(), "GET", "/livez"); code != 200 {
		t.Fatalf("livez %d", code)
	}
}

func TestMetricsEndpointServesPrometheusText(t *testing.T) {
	a, env := newAdmin(t, false)
	c := testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	c.Publish("t", []byte("x"))

	code, body := get(t, a.Handler(), "GET", "/metrics")
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	for _, want := range []string{
		"# TYPE lloggo_messages_published_total counter",
		"lloggo_messages_published_total 1",
		"# TYPE lloggo_connections gauge",
		"lloggo_connections 1",
		`lloggo_frames_received_total{command="PUBLISH"} 1`,
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in /metrics output", want)
		}
	}
}

func TestOnlyGETAllowed(t *testing.T) {
	a, _ := newAdmin(t, false)
	for _, path := range []string{"/metrics", "/livez", "/readyz"} {
		if code, _ := get(t, a.Handler(), "POST", path); code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s = %d", path, code)
		}
	}
	if code, _ := get(t, a.Handler(), "GET", "/nope"); code != 404 {
		t.Errorf("unknown path = %d", code)
	}
}

func TestPprofOnlyWhenEnabled(t *testing.T) {
	off, _ := newAdmin(t, false)
	if code, _ := get(t, off.Handler(), "GET", "/debug/pprof/"); code != 404 {
		t.Errorf("pprof reachable while disabled: %d", code)
	}
	on, _ := newAdmin(t, true)
	if code, _ := get(t, on.Handler(), "GET", "/debug/pprof/"); code != 200 {
		t.Errorf("pprof unreachable while enabled: %d", code)
	}
}

func TestServeAndShutdownOverTCP(t *testing.T) {
	a, _ := newAdmin(t, false)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- a.Serve(ln) }()
	a.SetReady(true)

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + ln.Addr().String() + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := a.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Serve returned %v after clean shutdown", err)
	}
	client.CloseIdleConnections()
}

func TestServeReturnsRealErrors(t *testing.T) {
	a, _ := newAdmin(t, false)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	ln.Close() // accepting on a closed listener is a genuine error, not ErrServerClosed
	if err := a.Serve(ln); err == nil {
		t.Fatal("expected error")
	}
}
