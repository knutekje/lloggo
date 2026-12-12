package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/knutekje/lloggo/internal/config"
)

// healthcheck implements `lloggo healthcheck`: it asks the local admin
// endpoint whether the server is ready and returns nil if so.
//
// It exists because the container image is FROM scratch (no shell, no curl),
// so Docker's HEALTHCHECK needs a command the binary itself provides. It reads
// the same LLOGGO_* environment as the server, so it always targets the
// address the server actually listens on. Kubernetes should keep using
// httpGet probes against /livez and /readyz.
func healthcheck(environ []string) error {
	cfg, _, err := config.FromEnviron(config.Default(), environ)
	if err != nil {
		return err
	}
	if cfg.AdminAddr == "" {
		return errors.New("admin endpoint is disabled (LLOGGO_ADMIN_ADDR is empty); nothing to check")
	}
	host, port, err := net.SplitHostPort(cfg.AdminAddr)
	if err != nil {
		return err
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1" // listening on all interfaces; probe via loopback
	}
	return probe(context.Background(), "http://"+net.JoinHostPort(host, port)+"/readyz", 2*time.Second)
}

func probe(ctx context.Context, url string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", url, resp.Status)
	}
	return nil
}
