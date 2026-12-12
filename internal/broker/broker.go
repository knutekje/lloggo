// Package broker routes published messages to subscribers, per topic.
//
// Milestone M1: everything is in memory and subscriptions are live-only
// (they see messages published after they subscribed). Offsets are assigned
// per topic, starting at 0, so the wire format and API already look like the
// durable log that replaces this in M2-M4.
//
// Design rules that survive into later milestones:
//   - Publish never blocks on a subscriber. A subscriber that cannot keep up
//     is dropped with ErrSlowConsumer (once messages are persisted it will
//     instead fall behind in the log and catch up by replay).
//   - Idle topics cost one small struct; there is no goroutine per topic.
package broker

import (
	"errors"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

var (
	ErrInvalidTopic = errors.New("broker: invalid topic")
	ErrSlowConsumer = errors.New("broker: slow consumer")
	ErrClosed       = errors.New("broker: closed")
)

const (
	// MaxTopicLen is the longest topic name in bytes.
	MaxTopicLen = 255
	// DefaultSubscriberBuffer is the per-subscription queue length used when
	// Subscribe is called with a non-positive buffer.
	DefaultSubscriberBuffer = 256
)

// ValidateTopic reports whether name is a legal topic: 1..MaxTopicLen bytes of
// valid UTF-8 without control characters. '+' and '#' are reserved for
// wildcard subscriptions and therefore rejected.
func ValidateTopic(name string) error {
	if len(name) == 0 || len(name) > MaxTopicLen || !utf8.ValidString(name) {
		return ErrInvalidTopic
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f || r == '+' || r == '#' {
			return ErrInvalidTopic
		}
	}
	return nil
}

// Message is a delivered message. Payload is shared between all subscribers
// and must be treated as read-only.
type Message struct {
	Topic   string
	Offset  uint64
	Payload []byte
}

// Broker is safe for concurrent use.
type Broker struct {
	mu     sync.RWMutex
	topics map[string]*topic
	closed bool

	// Counters read by the metrics collector. Atomic adds only: nothing on
	// the publish path takes a lock or allocates for observability.
	published     atomic.Uint64
	publishedByte atomic.Uint64
	delivered     atomic.Uint64
	slowDrops     atomic.Uint64
	subs          atomic.Int64
}

// Stats is a point-in-time snapshot of broker counters.
type Stats struct {
	Topics         int
	Subscriptions  int64  // currently live
	Published      uint64 // messages accepted
	PublishedBytes uint64 // payload bytes accepted
	Delivered      uint64 // messages placed on subscriber queues
	SlowDrops      uint64 // subscriptions ended for being too slow
}

// Stats returns a snapshot of the broker's counters.
func (b *Broker) Stats() Stats {
	return Stats{
		Topics:         b.TopicCount(),
		Subscriptions:  b.subs.Load(),
		Published:      b.published.Load(),
		PublishedBytes: b.publishedByte.Load(),
		Delivered:      b.delivered.Load(),
		SlowDrops:      b.slowDrops.Load(),
	}
}

func New() *Broker {
	return &Broker{topics: make(map[string]*topic)}
}

type topic struct {
	name string

	mu     sync.Mutex // guards everything below; also serialises publishes
	next   uint64
	subs   map[*Subscription]struct{}
	closed bool
}

func (b *Broker) topic(name string) (*topic, error) {
	b.mu.RLock()
	t, ok := b.topics[name]
	closed := b.closed
	b.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if ok {
		return t, nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	if t, ok = b.topics[name]; ok {
		return t, nil
	}
	t = &topic{name: name, subs: make(map[*Subscription]struct{})}
	b.topics[name] = t
	return t, nil
}

// Publish appends payload to topic (creating it on first use) and delivers it
// to current subscribers. It returns the offset assigned to the message. The
// payload is not copied; callers must not modify it afterwards.
func (b *Broker) Publish(name string, payload []byte) (uint64, error) {
	if err := ValidateTopic(name); err != nil {
		return 0, err
	}
	t, err := b.topic(name)
	if err != nil {
		return 0, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return 0, ErrClosed
	}
	off := t.next
	t.next++
	b.published.Add(1)
	b.publishedByte.Add(uint64(len(payload)))
	msg := Message{Topic: name, Offset: off, Payload: payload}
	for s := range t.subs {
		select {
		case s.ch <- msg:
			b.delivered.Add(1)
		default:
			b.slowDrops.Add(1)
			s.closeLocked(ErrSlowConsumer)
		}
	}
	return off, nil
}

// Subscribe registers a live subscription on topic (creating it on first
// use). buffer is the queue length; non-positive selects the default.
func (b *Broker) Subscribe(name string, buffer int) (*Subscription, error) {
	if err := ValidateTopic(name); err != nil {
		return nil, err
	}
	if buffer <= 0 {
		buffer = DefaultSubscriberBuffer
	}
	t, err := b.topic(name)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, ErrClosed
	}
	s := &Subscription{t: t, b: b, ch: make(chan Message, buffer)}
	t.subs[s] = struct{}{}
	b.subs.Add(1)
	return s, nil
}

// SubscriberCount returns the number of live subscriptions on a topic.
func (b *Broker) SubscriberCount(name string) int {
	b.mu.RLock()
	t := b.topics[name]
	b.mu.RUnlock()
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.subs)
}

// TopicCount returns the number of topics created so far.
func (b *Broker) TopicCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.topics)
}

// Close terminates every subscription with ErrClosed and rejects further
// operations. It is idempotent.
func (b *Broker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	// Lock order is always Broker.mu -> topic.mu; no code path takes them in
	// the opposite order.
	for _, t := range b.topics {
		t.mu.Lock()
		t.closed = true
		for s := range t.subs {
			s.closeLocked(ErrClosed)
		}
		t.mu.Unlock()
	}
}

// Subscription is a live feed of one topic.
type Subscription struct {
	t    *topic
	b    *Broker
	ch   chan Message
	err  error // written before ch is closed; read after observing the close
	done bool  // guarded by t.mu
}

// C delivers messages in offset order. It is closed when the subscription
// ends, whether by Close, by the broker closing, or by falling behind.
func (s *Subscription) C() <-chan Message { return s.ch }

// Err explains why C was closed: nil after Close, otherwise ErrSlowConsumer or
// ErrClosed. It must only be called after C has been observed closed.
func (s *Subscription) Err() error { return s.err }

// Close ends the subscription. It is idempotent and safe to call
// concurrently with Publish.
func (s *Subscription) Close() {
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	s.closeLocked(nil)
}

func (s *Subscription) closeLocked(err error) {
	if s.done {
		return
	}
	s.done = true
	s.err = err
	delete(s.t.subs, s)
	s.b.subs.Add(-1)
	close(s.ch)
}
