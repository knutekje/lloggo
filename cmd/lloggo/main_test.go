package main

import (
	"context"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/knutekje/lloggo/internal/admin"
	"github.com/knutekje/lloggo/internal/protocol"
)

func TestRunRejectsInvalidEnvironment(t *testing.T) {
	err := run(nil, []string{"LLOGGO_MAX_FRAME=banana"})
	if err == nil || !strings.Contains(err.Error(), "LLOGGO_MAX_FRAME") {
		t.Fatalf("got %v", err)
	}
}

func TestRunRejectsInvalidFlag(t *testing.T) {
	if err := run([]string{"-idle-timeout", "soon"}, nil); err == nil {
		t.Fatal("invalid flag accepted")
	}
}

func TestRunFailsWhenListenFails(t *testing.T) {
	err := run([]string{"-addr", "256.256.256.256:1"}, nil) // not a valid address
	if err == nil {
		t.Fatal("expected listen error")
	}
}

func TestHealthcheck(t *testing.T) {
	a := admin.New(prometheus.NewRegistry(), false)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go a.Serve(ln)
	t.Cleanup(func() { a.Shutdown(context.Background()) })
	env := []string{"LLOGGO_ADMIN_ADDR=" + ln.Addr().String()}

	if err := run([]string{"healthcheck"}, env); err == nil {
		t.Fatal("healthy before the server was ready")
	}
	a.SetReady(true)
	if err := run([]string{"healthcheck"}, env); err != nil {
		t.Fatalf("ready server reported unhealthy: %v", err)
	}
	a.SetReady(false)
	if err := run([]string{"healthcheck"}, env); err == nil {
		t.Fatal("draining server reported healthy")
	}
}

func TestHealthcheckErrors(t *testing.T) {
	if err := run([]string{"healthcheck"}, []string{"LLOGGO_ADMIN_ADDR="}); err == nil {
		t.Fatal("disabled admin endpoint should be an error")
	}
	if err := run([]string{"healthcheck"}, []string{"LLOGGO_ADMIN_ADDR=127.0.0.1:1"}); err == nil {
		t.Fatal("connection refused should be an error")
	}
	if err := run([]string{"healthcheck"}, []string{"LLOGGO_ADMIN_ADDR=bad"}); err == nil {
		t.Fatal("invalid address should be an error")
	}
}

func TestHealthcheckProbesLoopbackForWildcardAddress(t *testing.T) {
	a := admin.New(prometheus.NewRegistry(), false)
	a.SetReady(true)
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Skip("cannot listen on wildcard:", err)
	}
	go a.Serve(ln)
	t.Cleanup(func() { a.Shutdown(context.Background()) })
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	for _, addr := range []string{":" + port, "0.0.0.0:" + port} {
		if err := run([]string{"healthcheck"}, []string{"LLOGGO_ADMIN_ADDR=" + addr}); err != nil {
			t.Errorf("%s: %v", addr, err)
		}
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// Full lifecycle of the real entry point: start from environment only, become
// ready, serve a client, then shut down cleanly on SIGTERM.
func TestRunLifecycle(t *testing.T) {
	data, adminAddr := freeAddr(t), freeAddr(t)
	env := []string{
		"LLOGGO_ADDR=" + data, "LLOGGO_ADMIN_ADDR=" + adminAddr, "LLOGGO_DATA_DIR=" + t.TempDir(),
		"LLOGGO_LOG_LEVEL=error", "LLOGGO_SHUTDOWN_GRACE=2s", "LLOGGO_NOT_A_SETTING=1",
	}
	done := make(chan error, 1)
	go func() { done <- run(nil, env) }()

	deadline := time.Now().Add(5 * time.Second)
	for healthcheck(env) != nil { // ready is set after signal handling is installed
		select {
		case err := <-done:
			t.Fatalf("run exited early: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("server never became ready")
		}
		time.Sleep(20 * time.Millisecond)
	}

	nc, err := net.Dial("tcp", data)
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.WriteFrame(nc, protocol.Frame{Cmd: protocol.CmdPing, ID: 7}); err != nil {
		t.Fatal(err)
	}
	nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if f, err := protocol.ReadFrame(nc, protocol.DefaultMaxFrame); err != nil || f.Cmd != protocol.CmdPong || f.ID != 7 {
		t.Fatalf("ping: %+v %v", f, err)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unclean shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after SIGTERM")
	}
	if _, err := nc.Read(make([]byte, 1)); err == nil {
		t.Fatal("client connection survived shutdown")
	}
	if healthcheck(env) == nil {
		t.Fatal("admin endpoint still answering after shutdown")
	}
}

func TestRunFailsWhenAdminAddressTaken(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	err = run(nil, []string{"LLOGGO_ADDR=127.0.0.1:0", "LLOGGO_ADMIN_ADDR=" + taken.Addr().String(), "LLOGGO_LOG_LEVEL=error", "LLOGGO_DATA_DIR=" + t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "admin") {
		t.Fatalf("got %v", err)
	}
}

func TestRunWithAdminDisabled(t *testing.T) {
	data := freeAddr(t)
	done := make(chan error, 1)
	go func() {
		done <- run(nil, []string{"LLOGGO_ADDR=" + data, "LLOGGO_ADMIN_ADDR=", "LLOGGO_LOG_LEVEL=error", "LLOGGO_DATA_DIR=" + t.TempDir()})
	}()
	var nc net.Conn
	var err error
	for i := 0; i < 100; i++ {
		if nc, err = net.Dial("tcp", data); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	nc.Close()
	time.Sleep(100 * time.Millisecond) // signal handler is installed before Serve starts
	syscall.Kill(os.Getpid(), syscall.SIGTERM)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no shutdown")
	}
}

func TestRunFailsWhenDataDirIsUnusable(t *testing.T) {
	f := t.TempDir() + "/file"
	if err := os.WriteFile(f, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	err := run(nil, []string{"LLOGGO_ADDR=127.0.0.1:0", "LLOGGO_ADMIN_ADDR=", "LLOGGO_DATA_DIR=" + f + "/sub"})
	if err == nil || !strings.Contains(err.Error(), "storage") {
		t.Fatalf("got %v", err)
	}
}
