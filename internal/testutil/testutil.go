// Package testutil holds helpers shared by the test suites: an in-process
// server and a small synchronous protocol client. It grows with each
// milestone (fault-injecting filesystem, cluster harness, history checker).
package testutil

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/knutekje/lloggo/internal/broker"
	"github.com/knutekje/lloggo/internal/protocol"
	"github.com/knutekje/lloggo/internal/server"
)

// Env is a running in-process server on a loopback port.
type Env struct {
	Addr   string
	Broker *broker.Broker
	Server *server.Server
}

// StartServer starts a server and shuts it down when the test ends.
func StartServer(t testing.TB, cfg server.Config) *Env {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := broker.New()
	s := server.New(b, cfg, nil)
	serveErr := make(chan error, 1)
	go func() { serveErr <- s.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
		if err := <-serveErr; err != nil {
			t.Errorf("serve: %v", err)
		}
		b.Close()
	})
	return &Env{Addr: ln.Addr().String(), Broker: b, Server: s}
}

// Client is a minimal synchronous client. It is not safe for concurrent use.
// MESSAGE frames that arrive while waiting for a reply are queued for Recv.
type Client struct {
	t       testing.TB
	nc      net.Conn
	br      *bufio.Reader
	nextID  uint32
	pending []protocol.Frame
	Timeout time.Duration
}

// Dial connects a client and closes it when the test ends.
func Dial(t testing.TB, addr string) *Client {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	c := &Client{t: t, nc: nc, br: bufio.NewReader(nc), Timeout: 2 * time.Second}
	t.Cleanup(func() { nc.Close() })
	return c
}

// Conn exposes the raw connection for tests that need to misbehave.
func (c *Client) Conn() net.Conn { return c.nc }

func (c *Client) Close() { c.nc.Close() }

// Send writes a request and returns its id.
func (c *Client) Send(cmd protocol.Command, body []byte) uint32 {
	c.t.Helper()
	c.nextID++
	if err := protocol.WriteFrame(c.nc, protocol.Frame{Cmd: cmd, ID: c.nextID, Body: body}); err != nil {
		c.t.Fatalf("send %v: %v", cmd, err)
	}
	return c.nextID
}

// ReadFrame reads the next frame from the wire (not from the queue).
func (c *Client) ReadFrame() (protocol.Frame, error) {
	c.nc.SetReadDeadline(time.Now().Add(c.Timeout))
	return protocol.ReadFrame(c.br, protocol.DefaultMaxFrame)
}

// Call sends a request and waits for the frame carrying its id.
func (c *Client) Call(cmd protocol.Command, body []byte) protocol.Frame {
	c.t.Helper()
	id := c.Send(cmd, body)
	return c.WaitFor(id)
}

// WaitFor returns the next non-MESSAGE frame with the given id; MESSAGE
// frames seen on the way are queued for Recv.
func (c *Client) WaitFor(id uint32) protocol.Frame {
	c.t.Helper()
	for {
		f, err := c.ReadFrame()
		if err != nil {
			c.t.Fatalf("waiting for reply %d: %v", id, err)
		}
		if f.Cmd == protocol.CmdMessage {
			c.pending = append(c.pending, f)
			continue
		}
		if f.ID == id {
			return f
		}
		c.t.Fatalf("unexpected frame while waiting for %d: %v id=%d", id, f.Cmd, f.ID)
	}
}

// Publish publishes and returns the assigned offset, failing on any error.
func (c *Client) Publish(topic string, payload []byte) uint64 {
	c.t.Helper()
	body, err := protocol.PublishBody{Topic: topic, Payload: payload}.Marshal()
	if err != nil {
		c.t.Fatal(err)
	}
	f := c.Call(protocol.CmdPublish, body)
	if f.Cmd != protocol.CmdOK {
		c.t.Fatalf("publish %q: %s", topic, Describe(f))
	}
	var ack protocol.PublishAckBody
	if err := ack.Unmarshal(f.Body); err != nil {
		c.t.Fatal(err)
	}
	return ack.Offset
}

// Subscribe subscribes live and returns the request id (stamped on MESSAGEs).
func (c *Client) Subscribe(topic string) uint32 {
	c.t.Helper()
	body, err := protocol.SubscribeBody{Topic: topic}.Marshal()
	if err != nil {
		c.t.Fatal(err)
	}
	id := c.Send(protocol.CmdSubscribe, body)
	if f := c.WaitFor(id); f.Cmd != protocol.CmdOK {
		c.t.Fatalf("subscribe %q: %s", topic, Describe(f))
	}
	return id
}

// Recv returns the next MESSAGE, or ok=false if none arrives within d.
// An ERR push (e.g. slow consumer) is returned via the frame instead.
func (c *Client) Recv(d time.Duration) (f protocol.Frame, ok bool) {
	c.t.Helper()
	if len(c.pending) > 0 {
		f, c.pending = c.pending[0], c.pending[1:]
		return f, true
	}
	c.nc.SetReadDeadline(time.Now().Add(d))
	f, err := protocol.ReadFrame(c.br, protocol.DefaultMaxFrame)
	if err != nil {
		if ne, isNet := err.(net.Error); isNet && ne.Timeout() {
			return protocol.Frame{}, false
		}
		c.t.Fatalf("recv: %v", err)
	}
	return f, true
}

// RecvMessage waits for a MESSAGE and decodes it, failing otherwise.
func (c *Client) RecvMessage() (id uint32, m protocol.MessageBody) {
	c.t.Helper()
	f, ok := c.Recv(c.Timeout)
	if !ok {
		c.t.Fatal("timed out waiting for MESSAGE")
	}
	if f.Cmd != protocol.CmdMessage {
		c.t.Fatalf("expected MESSAGE, got %s", Describe(f))
	}
	if err := m.Unmarshal(f.Body); err != nil {
		c.t.Fatal(err)
	}
	return f.ID, m
}

// Describe renders a frame for failure messages.
func Describe(f protocol.Frame) string {
	if f.Cmd == protocol.CmdErr {
		var e protocol.ErrBody
		if e.Unmarshal(f.Body) == nil {
			return fmt.Sprintf("ERR id=%d %v %q", f.ID, e.Code, e.Message)
		}
	}
	return fmt.Sprintf("%v id=%d body=%q", f.Cmd, f.ID, f.Body)
}

// ErrCodeOf decodes an ERR frame's code, failing the test if f is not an ERR.
func ErrCodeOf(t testing.TB, f protocol.Frame) protocol.ErrCode {
	t.Helper()
	if f.Cmd != protocol.CmdErr {
		t.Fatalf("expected ERR, got %s", Describe(f))
	}
	var e protocol.ErrBody
	if err := e.Unmarshal(f.Body); err != nil {
		t.Fatal(err)
	}
	return e.Code
}
