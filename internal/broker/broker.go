// Package broker connects publishers and subscribers through the durable log.
//
// Publishing appends to the storage engine and returns once the record is
// durable. A subscription is a cursor into a topic's log: it can start at the
// oldest retained record, at an offset, at a point in time, or at the live
// end, and it then keeps following the log. Because the log is the source of
// truth, a slow subscriber never loses messages or blocks publishers: it just
// falls behind and catches up by reading, which is what makes replay and
// live delivery the same code path.
package broker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/knutekje/lloggo/internal/storage"
)

var (
	ErrInvalidTopic       = errors.New("broker: invalid topic")
	ErrInvalidHeaders     = errors.New("broker: invalid headers")
	ErrClosed             = errors.New("broker: closed")
	ErrSubscriptionClosed = errors.New("broker: subscription closed")
	// ErrOutOfRange: the start position or cursor is older than the oldest
	// retained record or beyond the end of the topic.
	ErrOutOfRange = errors.New("broker: offset out of range")
	// ErrUnavailable: storage cannot take the request now (failed or
	// backpressured). Safe to retry later.
	ErrUnavailable = errors.New("broker: storage unavailable")
	ErrTooLarge    = errors.New("broker: message too large")
)

const (
	// MaxTopicLen is the longest topic name in bytes.
	MaxTopicLen = 255
	// MaxContentTypeLen bounds the content-type header.
	MaxContentTypeLen = 128

	// deliveryBytes bounds the payload bytes returned by one Next call.
	deliveryBytes = 256 << 10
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

// Headers is optional per-message metadata.
type Headers struct {
	ContentType string // e.g. "application/json"
	SourceTime  int64  // when the value was measured at the source, unix ns; 0 = unset
}

func (h Headers) validate() error {
	if len(h.ContentType) > MaxContentTypeLen || !utf8.ValidString(h.ContentType) {
		return ErrInvalidHeaders
	}
	for _, r := range h.ContentType {
		if r < 0x20 || r == 0x7f {
			return ErrInvalidHeaders
		}
	}
	return nil
}

// Message is a stored message as delivered to a subscriber.
type Message struct {
	Topic     string
	Offset    uint64
	Timestamp int64 // ingest time assigned by the broker, unix ns
	Headers   Headers
	Payload   []byte
}

// StartMode selects where a subscription begins.
type StartMode uint8

const (
	StartLatest   StartMode = iota // only messages published from now on
	StartEarliest                  // oldest retained message
	StartOffset                    // Start.Value is an offset
	StartTime                      // Start.Value is unix nanoseconds: first message at or after
)

// Start is a subscription's starting position.
type Start struct {
	Mode  StartMode
	Value uint64
}

// Broker is safe for concurrent use.
type Broker struct {
	store *storage.Store

	mu     sync.Mutex
	subs   map[*Subscription]struct{}
	closed bool

	published, publishedBytes, delivered atomic.Uint64
}

// New creates a broker on top of an open store. The caller owns the store and
// closes it after the broker.
func New(store *storage.Store) *Broker {
	return &Broker{store: store, subs: make(map[*Subscription]struct{})}
}

func mapErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storage.ErrOutOfRange):
		return ErrOutOfRange
	case errors.Is(err, storage.ErrClosed):
		return ErrClosed
	case errors.Is(err, storage.ErrBackpressure), errors.Is(err, storage.ErrStoreFailed):
		return errors.Join(ErrUnavailable, err)
	case errors.Is(err, storage.ErrRecordTooLarge):
		return ErrTooLarge
	case errors.Is(err, storage.ErrInvalidTopic):
		return ErrInvalidTopic
	default:
		return err
	}
}

// Publish durably appends a message and returns its offset. The payload is
// not copied; callers must not modify it afterwards.
func (b *Broker) Publish(ctx context.Context, topic string, h Headers, payload []byte) (uint64, error) {
	if err := ValidateTopic(topic); err != nil {
		return 0, err
	}
	if err := h.validate(); err != nil {
		return 0, err
	}
	if b.isClosed() {
		return 0, ErrClosed
	}
	res, err := b.store.Append(ctx, topic, storage.Record{ContentType: h.ContentType, SourceTime: h.SourceTime, Payload: payload})
	if err != nil {
		return 0, mapErr(err)
	}
	b.published.Add(1)
	b.publishedBytes.Add(uint64(len(payload)))
	return res.Offset, nil
}

func (b *Broker) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

// Subscribe creates a cursor at the requested position.
func (b *Broker) Subscribe(topic string, start Start) (*Subscription, error) {
	if err := ValidateTopic(topic); err != nil {
		return nil, err
	}
	first, next, exists := b.store.Range(topic)
	var cursor uint64
	switch start.Mode {
	case StartLatest:
		cursor = next
	case StartEarliest:
		cursor = first
	case StartOffset:
		if (exists && (start.Value < first || start.Value > next)) || (!exists && start.Value != 0) {
			return nil, ErrOutOfRange
		}
		cursor = start.Value
	case StartTime:
		off, err := b.store.OffsetForTime(topic, int64(start.Value))
		if err != nil {
			return nil, mapErr(err)
		}
		cursor = off
	default:
		return nil, ErrOutOfRange
	}

	s := &Subscription{b: b, topic: topic, closed: make(chan struct{})}
	s.start = cursor
	s.cursor.Store(cursor)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	b.subs[s] = struct{}{}
	return s, nil
}

// Close ends every subscription (their Next returns ErrClosed) and rejects
// further publishes. It does not close the store.
func (b *Broker) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	subs := make([]*Subscription, 0, len(b.subs))
	for s := range b.subs {
		subs = append(subs, s)
	}
	b.mu.Unlock()
	for _, s := range subs {
		s.brokerClosed.Store(true)
		s.Close()
	}
}

// Stats is a snapshot of broker counters.
type Stats struct {
	Topics         int
	Subscriptions  int
	Published      uint64
	PublishedBytes uint64
	Delivered      uint64
	MaxLag         uint64 // largest number of messages any subscription is behind
	TotalLag       uint64
}

// Stats returns a snapshot. Lag is computed on demand (one pass over the
// subscriptions), which is cheap at scrape frequency.
func (b *Broker) Stats() Stats {
	st := Stats{
		Topics:         b.store.Stats().Topics,
		Published:      b.published.Load(),
		PublishedBytes: b.publishedBytes.Load(),
		Delivered:      b.delivered.Load(),
	}
	b.mu.Lock()
	subs := make([]*Subscription, 0, len(b.subs))
	for s := range b.subs {
		subs = append(subs, s)
	}
	b.mu.Unlock()
	st.Subscriptions = len(subs)
	for _, s := range subs {
		_, next, ok := b.store.Range(s.topic)
		if !ok {
			continue
		}
		if cur := s.cursor.Load(); next > cur {
			lag := next - cur
			st.TotalLag += lag
			if lag > st.MaxLag {
				st.MaxLag = lag
			}
		}
	}
	return st
}

// TopicCount returns the number of topics that exist.
func (b *Broker) TopicCount() int { return b.store.Stats().Topics }

// SubscriberCount returns the live subscriptions on a topic.
func (b *Broker) SubscriberCount(topic string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for s := range b.subs {
		if s.topic == topic {
			n++
		}
	}
	return n
}

// Subscription is a cursor over one topic. Next must be called from one
// goroutine at a time; Close may be called from any.
type Subscription struct {
	b      *Broker
	topic  string
	start  uint64
	cursor atomic.Uint64 // next offset to deliver

	closeOnce    sync.Once
	closed       chan struct{}
	brokerClosed atomic.Bool // set when the broker, not the caller, ended the subscription
}

func (s *Subscription) closedErr() error {
	if s.brokerClosed.Load() {
		return ErrClosed
	}
	return ErrSubscriptionClosed
}

// StartOffset is the offset of the first message this subscription delivers.
func (s *Subscription) StartOffset() uint64 { return s.start }

// Next blocks until at least one message is available and returns up to max
// messages in offset order. It returns ctx.Err() if ctx ends,
// ErrSubscriptionClosed after Close, ErrClosed if the broker or store shuts
// down, and ErrOutOfRange if retention deleted the data the cursor points at.
func (s *Subscription) Next(ctx context.Context, max int) ([]Message, error) {
	if max <= 0 {
		max = 1
	}
	for {
		select {
		case <-s.closed:
			return nil, s.closedErr()
		default:
		}
		cursor := s.cursor.Load()
		recs, err := s.b.store.Read(s.topic, cursor, max, deliveryBytes)
		if err != nil {
			return nil, mapErr(err)
		}
		if len(recs) > 0 {
			out := make([]Message, len(recs))
			for i, r := range recs {
				out[i] = Message{
					Topic: s.topic, Offset: r.Offset, Timestamp: r.Timestamp,
					Headers: Headers{ContentType: r.ContentType, SourceTime: r.SourceTime},
					Payload: r.Payload,
				}
			}
			s.cursor.Store(recs[len(recs)-1].Offset + 1)
			s.b.delivered.Add(uint64(len(out)))
			return out, nil
		}
		select {
		case <-s.b.store.Wait(s.topic, cursor):
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.closed:
			return nil, s.closedErr()
		case <-s.b.store.Closing():
			return nil, ErrClosed
		}
	}
}

// Close ends the subscription. Idempotent.
func (s *Subscription) Close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.b.mu.Lock()
		delete(s.b.subs, s)
		s.b.mu.Unlock()
	})
}
