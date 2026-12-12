package server

import (
	"bufio"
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

	done      chan struct{}
	closeOnce sync.Once

	mu   sync.Mutex
	subs map[string]*sub // by topic
}

// sub is one active subscription plus the goroutine that forwards it.
type sub struct {
	id    uint32 // id of the SUBSCRIBE request; stamped on every MESSAGE
	topic string
	bs    *broker.Subscription
	stop  chan struct{} // closed by UNSUBSCRIBE
	exit  chan struct{} // closed when the forwarder has returned
}

func newConn(s *Server, nc net.Conn) *conn {
	return &conn{
		s:    s,
		nc:   nc,
		log:  s.log.With("remote", nc.RemoteAddr().String()),
		done: make(chan struct{}),
		subs: make(map[string]*sub),
	}
}

func (c *conn) close() {
	c.closeOnce.Do(func() {
		close(c.done)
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
	case errors.Is(err, broker.ErrClosed):
		return c.sendErr(id, protocol.ErrCodeShuttingDown, err.Error())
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
	off, err := c.s.b.Publish(p.Topic, p.Payload)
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
	if req.Start != protocol.StartLatest {
		return c.sendErr(f.ID, protocol.ErrCodeUnsupported, "only live (latest) subscriptions are supported yet")
	}

	c.mu.Lock()
	if _, dup := c.subs[req.Topic]; dup {
		c.mu.Unlock()
		return c.sendErr(f.ID, protocol.ErrCodeAlreadySubscribed, "already subscribed to "+req.Topic)
	}
	bs, err := c.s.b.Subscribe(req.Topic, c.s.cfg.SubscriberBuffer)
	if err != nil {
		c.mu.Unlock()
		return c.brokerErr(f.ID, err)
	}
	sb := &sub{id: f.ID, topic: req.Topic, bs: bs, stop: make(chan struct{}), exit: make(chan struct{})}
	c.subs[req.Topic] = sb
	c.mu.Unlock()

	// Reply before forwarding so the client sees OK ahead of any MESSAGE.
	if !c.write(protocol.Frame{Cmd: protocol.CmdOK, ID: f.ID}) {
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
	close(sb.stop)
	sb.bs.Close()
	<-sb.exit // guarantees no MESSAGE follows the OK below
	return c.write(protocol.Frame{Cmd: protocol.CmdOK, ID: f.ID})
}

// forward copies messages from the broker subscription to the client.
func (c *conn) forward(sb *sub) {
	defer close(sb.exit)
	for {
		select {
		case <-sb.stop:
			return
		case <-c.done:
			return
		case m, ok := <-sb.bs.C():
			if !ok {
				c.subscriptionEnded(sb)
				return
			}
			body, err := protocol.MessageBody{Topic: m.Topic, Offset: m.Offset, Payload: m.Payload}.Marshal()
			if err != nil {
				c.log.Error("marshal message", "err", err)
				continue
			}
			if !c.write(protocol.Frame{Cmd: protocol.CmdMessage, ID: sb.id, Body: body}) {
				return
			}
		}
	}
}

// subscriptionEnded tells the client its subscription was ended by the broker.
func (c *conn) subscriptionEnded(sb *sub) {
	c.mu.Lock()
	if c.subs[sb.topic] == sb {
		delete(c.subs, sb.topic)
	}
	c.mu.Unlock()

	switch err := sb.bs.Err(); {
	case errors.Is(err, broker.ErrSlowConsumer):
		c.log.Warn("dropping slow subscriber", "topic", sb.topic)
		c.sendErr(sb.id, protocol.ErrCodeSlowConsumer, "subscription to "+sb.topic+" dropped: consumer too slow")
	case errors.Is(err, broker.ErrClosed):
		c.sendErr(sb.id, protocol.ErrCodeShuttingDown, "broker shutting down")
	}
}
