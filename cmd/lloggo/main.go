// Command lloggo runs the log streaming server.
//
// Usage:
//
//	lloggo               run the server
//	lloggo healthcheck   exit 0 if the local server is ready (for container HEALTHCHECK)
//
// Configuration comes from LLOGGO_* environment variables only (see
// internal/config); flags are local-development overrides. There is no config
// file.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/knutekje/lloggo/internal/admin"
	"github.com/knutekje/lloggo/internal/broker"
	"github.com/knutekje/lloggo/internal/config"
	"github.com/knutekje/lloggo/internal/metrics"
	"github.com/knutekje/lloggo/internal/server"
)

func main() {
	if err := run(os.Args[1:], os.Environ()); err != nil {
		fmt.Fprintln(os.Stderr, "lloggo:", err)
		os.Exit(1)
	}
}

func run(args, environ []string) error {
	if len(args) > 0 && args[0] == "healthcheck" {
		return healthcheck(environ)
	}
	cfg, unknown, err := config.FromEnviron(config.Default(), environ)
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("lloggo", flag.ContinueOnError)
	config.BindFlags(fs, &cfg)
	if err := fs.Parse(args); err != nil {
		return err
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	log.Info("configuration", "config", cfg)
	if len(unknown) > 0 {
		log.Warn("ignoring unrecognised LLOGGO_* environment variables (typo?)", "vars", unknown)
	}
	if n, err := raiseFileLimit(); err != nil {
		log.Warn("could not raise open-file limit", "err", err)
	} else if n > 0 {
		log.Info("open-file limit", "soft", n)
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}

	b := broker.New()
	srv := server.New(b, server.Config{
		MaxFrameSize:     cfg.MaxFrame,
		SubscriberBuffer: cfg.SubscriberBuffer,
		ReadBufferSize:   cfg.ReadBuffer,
		IdleTimeout:      cfg.IdleTimeout,
		WriteTimeout:     cfg.WriteTimeout,
	}, log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Admin HTTP: /metrics, /livez, /readyz (and pprof if enabled).
	var adm *admin.Admin
	var admErr chan error
	if cfg.AdminAddr != "" {
		aln, err := net.Listen("tcp", cfg.AdminAddr)
		if err != nil {
			ln.Close()
			return fmt.Errorf("admin listener: %w", err)
		}
		adm = admin.New(metrics.NewRegistry(b, srv), cfg.Pprof)
		admErr = make(chan error, 1)
		go func() { admErr <- adm.Serve(aln) }()
		log.Info("admin listening", "addr", aln.Addr().String(), "pprof", cfg.Pprof)
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("lloggo listening", "addr", ln.Addr().String())
	if adm != nil {
		adm.SetReady(true)
	}

	select {
	case err := <-serveErr:
		b.Close()
		return err
	case err := <-admErr: // nil channel when admin is disabled: never fires
		b.Close()
		srv.Shutdown(context.Background())
		return fmt.Errorf("admin server stopped: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down", "grace", cfg.ShutdownGrace.String())
	if adm != nil {
		adm.SetReady(false) // leave Service endpoints before connections drop
	}
	sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
	defer cancel()
	err = srv.Shutdown(sctx)
	b.Close()
	if adm != nil {
		err = errors.Join(err, adm.Shutdown(sctx))
	}
	if serr := <-serveErr; serr != nil && !errors.Is(serr, net.ErrClosed) {
		err = errors.Join(err, serr)
	}
	log.Info("stopped")
	return err
}
