package server

import (
	"bufio"
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/knutekje/lloggo/internal/broker"
	"github.com/knutekje/lloggo/internal/protocol"
)

type conn struct {
	s   *Server
	nc  net.Conn
	log *slog.Logger

	wmu sync.Mutex // serialises writes; one frame per Write call

	ctx       context.Context // cancelled when the connection closes
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once

	mu   sync.Mutex
	subs map[string]*sub // by topic
}

// sub is one active subscription plus the goroutine that forwards it.
type sub struct {
	id     uint32 // id of the SUBSCRIBE request; stamped on every MESSAGE
	topic  string
	bs     *broker.Subscription
	cancel context.CancelFunc // stops the forwarder (UNSUBSCRIBE or disconnect)
	ctx    context.Context
	exit   chan struct{} // closed when the forwarder has returned
}

func newConn(s *Server, nc net.Conn) *conn {
	ctx, cancel := context.WithCancel(context.Background())
	return &conn{
		s:      s,
		nc:     nc,
		log:    s.log.With("remote", nc.RemoteAddr().String()),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
		subs:   make(map[string]*sub),
	}
}

func (c *conn) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.cancel()
		c.nc.Close()
	})
}

func (c *conn) run() {
	c.log.Debug("connected")
	defer c.log.Debug("disconnected")
	defer c.cleanup()

	br := bufio.NewReaderSize(c.nc, c.s.cfg.ReadBufferSize)
	for {
		if d := c.s.cfg.IdleTimeout; d > 0 {
			c.nc.SetReadDeadline(time.Now().Add(d))
		}
		f, err := protocol.ReadFrame(br, c.s.cfg.MaxFrameSize)
		if err != nil {
			switch {
			case errors.Is(err, protocol.ErrFrameTooLarge):
				c.sendErr(0, protocol.ErrCodeFrameTooLarge, err.Error())
			case errors.Is(err, protocol.ErrFrameTooShort):
				c.sendErr(0, protocol.ErrCodeMalformed, err.Error())
			}
			return // EOF, timeout, reset, or an unrecoverable framing error
		}
		c.s.frames[f.Cmd].Add(1)
		if !c.dispatch(f) {
			return
		}
	}
}

// cleanup closes the connection and every subscription it owns, and waits for
// the forwarders so no goroutine outlives the connection.
func (c *conn) cleanup() {
	c.close()
	c.mu.Lock()
	subs := make([]*sub, 0, len(c.subs))
	for _, sb := range c.subs {
		subs = append(subs, sb)
	}
	c.subs = map[string]*sub{}
	c.mu.Unlock()
	for _, sb := range subs {
		sb.cancel()
		sb.bs.Close()
		<-sb.exit
	}
}

// write sends one frame, failing the connection if the client is too slow.
func (c *conn) write(f protocol.Frame) bool {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	select {
	case <-c.done:
		return false
	default:
	}
	c.nc.SetWriteDeadline(time.Now().Add(c.s.cfg.WriteTimeout))
	if err := protocol.WriteFrame(c.nc, f); err != nil {
		c.log.Debug("write failed", "err", err)
		c.close()
		return false
	}
	return true
}

// writeFrames sends several frames with a single network write.
func (c *conn) writeFrames(fs []protocol.Frame) bool {
	var buf []byte
	for _, f := range fs {
		var err error
		if buf, err = protocol.AppendFrame(buf, f); err != nil {
			c.log.Error("encode frame", "err", err)
			return false
		}
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	select {
	case <-c.done:
		return false
	default:
	}
	c.nc.SetWriteDeadline(time.Now().Add(c.s.cfg.WriteTimeout))
	if _, err := c.nc.Write(buf); err != nil {
		c.log.Debug("write failed", "err", err)
		c.close()
		return false
	}
	return true
}

func (c *conn) sendErr(id uint32, code protocol.ErrCode, msg string) bool {
	c.s.countErr(code)
	return c.write(protocol.Frame{Cmd: protocol.CmdErr, ID: id, Body: protocol.ErrBody{Code: code, Message: msg}.Marshal()})
}

// dispatch handles one request. It returns false if the connection must end.
func (c *conn) dispatch(f protocol.Frame) bool {
	switch f.Cmd {
	case protocol.CmdPing:
		return c.write(protocol.Frame{Cmd: protocol.CmdPong, ID: f.ID})
	case protocol.CmdPublish:
		return c.handlePublish(f)
	case protocol.CmdSubscribe:
		return c.handleSubscribe(f)
	case protocol.CmdUnsubscribe:
		return c.handleUnsubscribe(f)
	default:
		return c.sendErr(f.ID, protocol.ErrCodeUnsupported, "unsupported command "+f.Cmd.String())
	}
}

func (c *conn) brokerErr(id uint32, err error) bool {
	switch {
	case errors.Is(err, broker.ErrInvalidTopic):
		return c.sendErr(id, protocol.ErrCodeInvalidTopic, err.Error())
	case errors.Is(err, broker.ErrInvalidHeaders):
		return c.sendErr(id, protocol.ErrCodeMalformed, err.Error())
	case errors.Is(err, broker.ErrOutOfRange):
		return c.sendErr(id, protocol.ErrCodeOutOfRange, "offset or time is outside the retained range of the topic")
	case errors.Is(err, broker.ErrTooLarge):
		return c.sendErr(id, protocol.ErrCodeFrameTooLarge, err.Error())
	case errors.Is(err, broker.ErrUnavailable):
		return c.sendErr(id, protocol.ErrCodeUnavailable, "storage unavailable, retry later")
	case errors.Is(err, broker.ErrClosed):
		return c.sendErr(id, protocol.ErrCodeShuttingDown, err.Error())
	case errors.Is(err, context.Canceled):
		return false // the connection is going away
	default:
		c.log.Error("internal error", "err", err)
		return c.sendErr(id, protocol.ErrCodeInternal, "internal error")
	}
}

func (c *conn) handlePublish(f protocol.Frame) bool {
	var p protocol.PublishBody
	if err := p.Unmarshal(f.Body); err != nil {
		return c.sendErr(f.ID, protocol.ErrCodeMalformed, err.Error())
	}
	off, err := c.s.b.Publish(c.ctx, p.Topic, broker.Headers{ContentType: p.Headers.ContentType, SourceTime: p.Headers.SourceTime}, p.Payload)
	if err != nil {
		return c.brokerErr(f.ID, err)
	}
	return c.write(protocol.Frame{Cmd: protocol.CmdOK, ID: f.ID, Body: protocol.PublishAckBody{Offset: off}.Marshal()})
}

func (c *conn) handleSubscribe(f protocol.Frame) bool {
	var req protocol.SubscribeBody
	if err := req.Unmarshal(f.Body); err != nil {
		return c.sendErr(f.ID, protocol.ErrCodeMalformed, err.Error())
	}
	start := broker.Start{Value: req.Offset}
	switch req.Start {
	case protocol.StartLatest:
		start.Mode = broker.StartLatest
	case protocol.StartEarliest:
		start.Mode = broker.StartEarliest
	case protocol.StartOffset:
		start.Mode = broker.StartOffset
	case protocol.StartTime:
		start.Mode = broker.StartTime
	}

	c.mu.Lock()
	if _, dup := c.subs[req.Topic]; dup {
		c.mu.Unlock()
		return c.sendErr(f.ID, protocol.ErrCodeAlreadySubscribed, "already subscribed to "+req.Topic)
	}
	bs, err := c.s.b.Subscribe(req.Topic, start)
	if err != nil {
		c.mu.Unlock()
		return c.brokerErr(f.ID, err)
	}
	ctx, cancel := context.WithCancel(c.ctx)
	sb := &sub{id: f.ID, topic: req.Topic, bs: bs, ctx: ctx, cancel: cancel, exit: make(chan struct{})}
	c.subs[req.Topic] = sb
	c.mu.Unlock()

	// Reply before forwarding so the client sees OK (with the resolved start
	// offset) ahead of any MESSAGE.
	if !c.write(protocol.Frame{Cmd: protocol.CmdOK, ID: f.ID, Body: protocol.SubscribeAckBody{Offset: bs.StartOffset()}.Marshal()}) {
		close(sb.exit) // no forwarder will run; cleanup() waits on exit
		return false   // cleanup() will close the subscription
	}
	go c.forward(sb)
	return true
}

func (c *conn) handleUnsubscribe(f protocol.Frame) bool {
	var req protocol.TopicBody
	if err := req.Unmarshal(f.Body); err != nil {
		return c.sendErr(f.ID, protocol.ErrCodeMalformed, err.Error())
	}
	c.mu.Lock()
	sb, ok := c.subs[req.Topic]
	delete(c.subs, req.Topic)
	c.mu.Unlock()
	if !ok {
		return c.sendErr(f.ID, protocol.ErrCodeNotSubscribed, "not subscribed to "+req.Topic)
	}
	sb.cancel()
	sb.bs.Close()
	<-sb.exit // guarantees no MESSAGE follows the OK below
	return c.write(protocol.Frame{Cmd: protocol.CmdOK, ID: f.ID})
}

// forward streams the subscription to the client: replay first, then live.
func (c *conn) forward(sb *sub) {
	defer close(sb.exit)
	frames := make([]protocol.Frame, 0, c.s.cfg.DeliveryBatch)
	for {
		msgs, err := sb.bs.Next(sb.ctx, c.s.cfg.DeliveryBatch)
		if err != nil {
			c.subscriptionEnded(sb, err)
			return
		}
		frames = frames[:0]
		for _, m := range msgs {
			body, err := protocol.MessageBody{
				Topic: m.Topic, Offset: m.Offset, Timestamp: m.Timestamp,
				Headers: protocol.Headers{ContentType: m.Headers.ContentType, SourceTime: m.Headers.SourceTime},
				Payload: m.Payload,
			}.Marshal()
			if err != nil {
				c.log.Error("marshal message", "err", err)
				continue
			}
			frames = append(frames, protocol.Frame{Cmd: protocol.CmdMessage, ID: sb.id, Body: body})
		}
		if !c.writeFrames(frames) {
			return
		}
	}
}

// subscriptionEnded handles the forwarder stopping. A requested stop
// (unsubscribe, disconnect) is silent; anything else is reported to the
// client under the id of its SUBSCRIBE request.
func (c *conn) subscriptionEnded(sb *sub, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, broker.ErrSubscriptionClosed) {
		return
	}
	c.mu.Lock()
	if c.subs[sb.topic] == sb {
		delete(c.subs, sb.topic)
	}
	c.mu.Unlock()
	switch {
	case errors.Is(err, broker.ErrClosed):
		c.sendErr(sb.id, protocol.ErrCodeShuttingDown, "server shutting down")
	case errors.Is(err, broker.ErrOutOfRange):
		c.sendErr(sb.id, protocol.ErrCodeOutOfRange, "subscription to "+sb.topic+" fell behind retention: the data it needed was deleted")
	default:
		c.log.Error("subscription failed", "topic", sb.topic, "err", err)
		c.sendErr(sb.id, protocol.ErrCodeInternal, "subscription to "+sb.topic+" failed")
	}
}
