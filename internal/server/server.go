// Package server exposes a broker over TCP using the protocol package.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/knutekje/lloggo/internal/broker"
	"github.com/knutekje/lloggo/internal/protocol"
)

// Config tunes a Server. Zero values select the defaults noted per field.
type Config struct {
	// MaxFrameSize bounds a single frame (default protocol.DefaultMaxFrame).
	MaxFrameSize uint32
	// SubscriberBuffer is the per-subscription queue length in the broker
	// (default broker.DefaultSubscriberBuffer).
	SubscriberBuffer int
	// ReadBufferSize is the per-connection bufio size (default 4096). Kept
	// small on purpose: thousands of mostly idle device connections must fit
	// in the memory budget.
	ReadBufferSize int
	// WriteTimeout bounds each write to a client (default 10s). A client that
	// cannot accept data in time is disconnected.
	WriteTimeout time.Duration
	// IdleTimeout disconnects clients that send nothing (not even PING) for
	// this long. Zero disables it.
	IdleTimeout time.Duration
}

func (c Config) withDefaults() Config {
	if c.MaxFrameSize == 0 {
		c.MaxFrameSize = protocol.DefaultMaxFrame
	}
	if c.SubscriberBuffer <= 0 {
		c.SubscriberBuffer = broker.DefaultSubscriberBuffer
	}
	if c.ReadBufferSize <= 0 {
		c.ReadBufferSize = 4096
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 10 * time.Second
	}
	return c
}

// Server accepts connections and serves the lloggo protocol.
type Server struct {
	b   *broker.Broker
	cfg Config
	log *slog.Logger

	mu      sync.Mutex
	ln      net.Listener
	conns   map[*conn]struct{}
	closing bool
	wg      sync.WaitGroup

	// Observability counters (atomic adds on the hot path, read at scrape).
	connsTotal atomic.Uint64
	frames     [256]atomic.Uint64 // frames received, by command byte
	errsSent   [32]atomic.Uint64  // ERR frames sent, by protocol.ErrCode (clamped)
}

// Stats is a point-in-time snapshot of server counters.
type Stats struct {
	Connections      int
	ConnectionsTotal uint64
	Frames           map[protocol.Command]uint64 // non-zero entries only
	Errors           map[protocol.ErrCode]uint64 // non-zero entries only
}

// Stats returns a snapshot of the server's counters.
func (s *Server) Stats() Stats {
	st := Stats{
		Connections:      s.ConnCount(),
		ConnectionsTotal: s.connsTotal.Load(),
		Frames:           map[protocol.Command]uint64{},
		Errors:           map[protocol.ErrCode]uint64{},
	}
	for i := range s.frames {
		if n := s.frames[i].Load(); n > 0 {
			st.Frames[protocol.Command(i)] = n
		}
	}
	for i := range s.errsSent {
		if n := s.errsSent[i].Load(); n > 0 {
			st.Errors[protocol.ErrCode(i)] = n
		}
	}
	return st
}

func (s *Server) countErr(code protocol.ErrCode) {
	i := int(code)
	if i >= len(s.errsSent) {
		i = 0 // unknown codes are bucketed under 0
	}
	s.errsSent[i].Add(1)
}

// New creates a Server. A nil logger discards logs.
func New(b *broker.Broker, cfg Config, log *slog.Logger) *Server {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Server{b: b, cfg: cfg.withDefaults(), log: log, conns: make(map[*conn]struct{})}
}

// Serve accepts connections on ln until Shutdown is called, then returns nil.
// It returns a non-nil error if accepting fails for any other reason.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		ln.Close()
		return nil
	}
	s.ln = ln
	s.mu.Unlock()

	var backoff time.Duration
	for {
		nc, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closing := s.closing
			s.mu.Unlock()
			if closing {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				// Transient (e.g. out of file descriptors): back off and retry.
				if backoff == 0 {
					backoff = 5 * time.Millisecond
				} else if backoff *= 2; backoff > time.Second {
					backoff = time.Second
				}
				s.log.Warn("accept failed, retrying", "err", err, "delay", backoff)
				time.Sleep(backoff)
				continue
			}
			return err
		}
		backoff = 0

		c := newConn(s, nc)
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			nc.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.connsTotal.Add(1)
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			c.run()
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
		}()
	}
}

// Shutdown stops accepting, closes every connection and waits for handlers to
// finish or ctx to expire. (Draining in-flight work gracefully arrives with
// the durable log in M2.)
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	ln := s.ln
	conns := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	if ln != nil {
		ln.Close()
	}
	for _, c := range conns {
		c.close()
	}

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ConnCount returns the number of open client connections.
func (s *Server) ConnCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}
