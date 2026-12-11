package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/knutekje/lloggo/internal/storage"
)

func newBroker(t testing.TB, mod func(*storage.Options)) (*Broker, *storage.Store) {
	t.Helper()
	o := storage.Options{FS: storage.NewMemFS(), Dir: "/data", CommitWindow: -1, FlushInterval: time.Hour, CheckpointInterval: time.Hour}
	if mod != nil {
		mod(&o)
	}
	return newBrokerOn(t, o)
}

func newBrokerOn(t testing.TB, o storage.Options) (*Broker, *storage.Store) {
	t.Helper()
	st, err := storage.Open(o)
	if err != nil {
		t.Fatal(err)
	}
	b := New(st)
	t.Cleanup(func() { b.Close(); st.Close() })
	return b, st
}

func pub(t testing.TB, b *Broker, topic, payload string) uint64 {
	t.Helper()
	off, err := b.Publish(context.Background(), topic, Headers{}, []byte(payload))
	if err != nil {
		t.Fatalf("Publish(%s): %v", topic, err)
	}
	return off
}

func next(t testing.TB, s *Subscription, max int) []Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	msgs, err := s.Next(ctx, max)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return msgs
}

func expectNone(t testing.TB, s *Subscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if msgs, err := s.Next(ctx, 10); err == nil {
		t.Fatalf("unexpected messages: %+v", msgs)
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a timeout, got %v", err)
	}
}

func TestValidateTopic(t *testing.T) {
	for _, n := range []string{"a", "sensors/temp", "ünï/トピック", strings.Repeat("a", MaxTopicLen), "a b", "a.b-c_d"} {
		if err := ValidateTopic(n); err != nil {
			t.Errorf("%q rejected: %v", n, err)
		}
	}
	for _, n := range []string{"", strings.Repeat("a", MaxTopicLen+1), "a\x00b", "a\nb", "a\x7fb", "sensors/+/temp", "sensors/#", "+", "#", "\xff\xfe"} {
		if err := ValidateTopic(n); !errors.Is(err, ErrInvalidTopic) {
			t.Errorf("%q accepted (err=%v)", n, err)
		}
	}
}

func TestPublishAssignsMonotonicOffsetsPerTopic(t *testing.T) {
	b, _ := newBroker(t, nil)
	for want := uint64(0); want < 5; want++ {
		if got := pub(t, b, "a", "x"); got != want {
			t.Fatalf("a: got %d want %d", got, want)
		}
	}
	if got := pub(t, b, "b", "x"); got != 0 {
		t.Fatalf("b started at %d", got)
	}
	if got := pub(t, b, "a", "x"); got != 5 {
		t.Fatalf("a continued at %d", got)
	}
}

func TestPublishValidation(t *testing.T) {
	b, _ := newBroker(t, nil)
	ctx := context.Background()
	if _, err := b.Publish(ctx, "", Headers{}, nil); !errors.Is(err, ErrInvalidTopic) {
		t.Fatalf("topic: %v", err)
	}
	for _, h := range []Headers{
		{ContentType: strings.Repeat("x", MaxContentTypeLen+1)},
		{ContentType: "bad\nvalue"},
		{ContentType: "\xff"},
	} {
		if _, err := b.Publish(ctx, "t", h, nil); !errors.Is(err, ErrInvalidHeaders) {
			t.Fatalf("headers %+v: %v", h, err)
		}
	}
	if b.TopicCount() != 0 {
		t.Fatal("invalid publishes created topics")
	}
	if _, err := b.Subscribe("a/#", Start{}); !errors.Is(err, ErrInvalidTopic) {
		t.Fatalf("subscribe: %v", err)
	}
}

func TestHeadersAndTimestampsAreDelivered(t *testing.T) {
	b, _ := newBroker(t, nil)
	s, _ := b.Subscribe("t", Start{Mode: StartLatest})
	before := time.Now().UnixNano()
	if _, err := b.Publish(context.Background(), "t", Headers{ContentType: "application/json", SourceTime: 1234}, []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	m := next(t, s, 10)[0]
	if m.Headers.ContentType != "application/json" || m.Headers.SourceTime != 1234 || string(m.Payload) != `{"v":1}` || m.Topic != "t" {
		t.Fatalf("%+v", m)
	}
	if m.Timestamp < before || m.Timestamp > time.Now().UnixNano() {
		t.Fatalf("ingest timestamp %d not assigned by the broker", m.Timestamp)
	}
}

func TestLatestSkipsHistoryAndFollowsLive(t *testing.T) {
	b, _ := newBroker(t, nil)
	pub(t, b, "t", "old")
	s, err := b.Subscribe("t", Start{Mode: StartLatest})
	if err != nil || s.StartOffset() != 1 {
		t.Fatalf("%v start=%d", err, s.StartOffset())
	}
	expectNone(t, s)
	off := pub(t, b, "t", "new")
	if m := next(t, s, 10); len(m) != 1 || m[0].Offset != off || string(m[0].Payload) != "new" {
		t.Fatalf("%+v", m)
	}
}

func TestReplayFromEarliestOffsetAndTime(t *testing.T) {
	var now time.Time = time.Unix(1_700_000_000, 0)
	var cmu sync.Mutex
	b, _ := newBroker(t, func(o *storage.Options) {
		o.Clock = func() time.Time { cmu.Lock(); defer cmu.Unlock(); return now }
		o.SegmentSize = 300
	})
	for i := 0; i < 50; i++ {
		cmu.Lock()
		now = now.Add(time.Second)
		cmu.Unlock()
		pub(t, b, "t", fmt.Sprintf("m%d", i)) // m_i ingested at base+(i+1)s
	}
	base := time.Unix(1_700_000_000, 0)

	collect := func(s *Subscription, n int) []string {
		var out []string
		for len(out) < n {
			for _, m := range next(t, s, 7) {
				out = append(out, string(m.Payload))
			}
		}
		return out
	}

	e, err := b.Subscribe("t", Start{Mode: StartEarliest})
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(e, 50); got[0] != "m0" || got[49] != "m49" || len(got) != 50 {
		t.Fatalf("earliest: %v", got)
	}
	expectNone(t, e) // caught up, now following live
	pub(t, b, "t", "live")
	if m := next(t, e, 5); string(m[0].Payload) != "live" || m[0].Offset != 50 {
		t.Fatalf("live after replay: %+v", m)
	}

	o, err := b.Subscribe("t", Start{Mode: StartOffset, Value: 40})
	if err != nil || o.StartOffset() != 40 {
		t.Fatalf("%v", err)
	}
	if got := collect(o, 11); got[0] != "m40" || got[10] != "live" {
		t.Fatalf("offset: %v", got)
	}

	ts, err := b.Subscribe("t", Start{Mode: StartTime, Value: uint64(base.Add(31 * time.Second).UnixNano())})
	if err != nil || ts.StartOffset() != 30 {
		t.Fatalf("time start offset %d, %v", ts.StartOffset(), err)
	}
	if got := collect(ts, 1); got[0] != "m30" {
		t.Fatalf("time: %v", got)
	}
	// A time after everything starts at the live end.
	late, _ := b.Subscribe("t", Start{Mode: StartTime, Value: uint64(base.Add(time.Hour).UnixNano())})
	if late.StartOffset() != 51 {
		t.Fatalf("late start %d", late.StartOffset())
	}
}

func TestStartOutOfRange(t *testing.T) {
	b, _ := newBroker(t, nil)
	pub(t, b, "t", "x")
	if _, err := b.Subscribe("t", Start{Mode: StartOffset, Value: 5}); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("beyond end: %v", err)
	}
	if s, err := b.Subscribe("t", Start{Mode: StartOffset, Value: 1}); err != nil || s.StartOffset() != 1 {
		t.Fatalf("at end: %v", err)
	}
	if _, err := b.Subscribe("nope", Start{Mode: StartOffset, Value: 3}); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("unknown topic: %v", err)
	}
	if s, err := b.Subscribe("nope", Start{Mode: StartEarliest}); err != nil || s.StartOffset() != 0 {
		t.Fatalf("earliest on a topic that does not exist yet: %v", err)
	}
	if _, err := b.Subscribe("t", Start{Mode: 99}); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("bad mode: %v", err)
	}
}

func TestRetentionBehindCursorIsReported(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	b, st := newBroker(t, func(o *storage.Options) {
		o.Clock = func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
		o.SegmentSize = 200
		o.RetentionAge = time.Minute
	})
	for i := 0; i < 40; i++ {
		mu.Lock()
		clock = clock.Add(time.Second)
		mu.Unlock()
		pub(t, b, "t", fmt.Sprintf("payload-%d", i))
	}
	s, _ := b.Subscribe("t", Start{Mode: StartEarliest})
	st.Sync()
	mu.Lock()
	clock = clock.Add(time.Hour)
	mu.Unlock()
	if st.ApplyRetention() == 0 {
		t.Fatal("nothing deleted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := s.Next(ctx, 10); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("cursor behind retention: %v", err)
	}
	if _, err := b.Subscribe("t", Start{Mode: StartOffset, Value: 0}); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("subscribing to deleted data: %v", err)
	}
	if e, err := b.Subscribe("t", Start{Mode: StartEarliest}); err != nil || e.StartOffset() == 0 {
		t.Fatalf("earliest after retention: %v %v", e, err)
	}
}

func TestFanOutAndTopicIsolation(t *testing.T) {
	b, _ := newBroker(t, nil)
	a1, _ := b.Subscribe("a", Start{})
	a2, _ := b.Subscribe("a", Start{})
	other, _ := b.Subscribe("b", Start{})
	pub(t, b, "a", "for-a")
	for _, s := range []*Subscription{a1, a2} {
		if m := next(t, s, 10); string(m[0].Payload) != "for-a" {
			t.Fatalf("%+v", m)
		}
	}
	expectNone(t, other)
}

func TestSlowSubscriberLagsInsteadOfLosingMessages(t *testing.T) {
	b, _ := newBroker(t, nil)
	slow, _ := b.Subscribe("t", Start{})
	for i := 0; i < 1000; i++ { // far more than any queue would have held
		pub(t, b, "t", fmt.Sprint(i))
	}
	st := b.Stats()
	if st.MaxLag != 1000 || st.TotalLag != 1000 || st.Subscriptions != 1 {
		t.Fatalf("lag not reported: %+v", st)
	}
	got := 0
	for got < 1000 {
		for _, m := range next(t, slow, 64) {
			if m.Offset != uint64(got) || string(m.Payload) != fmt.Sprint(got) {
				t.Fatalf("message %d wrong: %+v", got, m)
			}
			got++
		}
	}
	if st := b.Stats(); st.MaxLag != 0 || st.Delivered != 1000 {
		t.Fatalf("after catching up: %+v", st)
	}
}

func TestNextReturnsAtMostMax(t *testing.T) {
	b, _ := newBroker(t, nil)
	s, _ := b.Subscribe("t", Start{})
	for i := 0; i < 10; i++ {
		pub(t, b, "t", "x")
	}
	if m := next(t, s, 4); len(m) != 4 {
		t.Fatalf("got %d", len(m))
	}
	if m := next(t, s, 0); len(m) != 1 { // non-positive max means one
		t.Fatalf("got %d", len(m))
	}
}

func TestSubscriptionCloseUnblocksNext(t *testing.T) {
	b, _ := newBroker(t, nil)
	s, _ := b.Subscribe("t", Start{})
	errc := make(chan error, 1)
	go func() { _, err := s.Next(context.Background(), 1); errc <- err }()
	time.Sleep(20 * time.Millisecond)
	if b.SubscriberCount("t") != 1 {
		t.Fatal("not counted")
	}
	s.Close()
	s.Close() // idempotent
	select {
	case err := <-errc:
		if !errors.Is(err, ErrSubscriptionClosed) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Next did not return after Close")
	}
	if b.SubscriberCount("t") != 0 || b.Stats().Subscriptions != 0 {
		t.Fatal("subscription not removed")
	}
	if _, err := s.Next(context.Background(), 1); !errors.Is(err, ErrSubscriptionClosed) {
		t.Fatalf("Next after Close: %v", err)
	}
}

func TestNextHonoursContext(t *testing.T) {
	b, _ := newBroker(t, nil)
	s, _ := b.Subscribe("t", Start{})
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { _, err := s.Next(ctx, 1); errc <- err }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Next ignored its context")
	}
}

func TestOrderingUnderConcurrentPublishers(t *testing.T) {
	const publishers, each = 8, 100
	b, _ := newBroker(t, func(o *storage.Options) { o.CommitWindow = time.Millisecond })
	s, _ := b.Subscribe("t", Start{})
	var wg sync.WaitGroup
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := b.Publish(context.Background(), "t", Headers{}, []byte("x")); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	for want := uint64(0); want < publishers*each; {
		for _, m := range next(t, s, 50) {
			if m.Offset != want {
				t.Fatalf("offset %d, want %d", m.Offset, want)
			}
			want++
		}
	}
}

func TestManyTopics(t *testing.T) {
	b, _ := newBroker(t, nil)
	const n = 500
	subs := make([]*Subscription, n)
	for i := range subs {
		subs[i], _ = b.Subscribe(fmt.Sprintf("dev/%d/temp", i), Start{})
	}
	for i := range subs {
		pub(t, b, fmt.Sprintf("dev/%d/temp", i), fmt.Sprint(i))
	}
	for i, s := range subs {
		if m := next(t, s, 5); len(m) != 1 || string(m[0].Payload) != fmt.Sprint(i) {
			t.Fatalf("topic %d: %+v", i, m)
		}
	}
	if b.TopicCount() != n {
		t.Fatalf("TopicCount = %d", b.TopicCount())
	}
}

func TestBrokerCloseEndsSubscriptionsWithErrClosed(t *testing.T) {
	b, _ := newBroker(t, nil)
	s, _ := b.Subscribe("t", Start{})
	errc := make(chan error, 1)
	go func() { _, err := s.Next(context.Background(), 1); errc <- err }()
	time.Sleep(20 * time.Millisecond)
	b.Close()
	b.Close() // idempotent
	if err := <-errc; !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := b.Publish(context.Background(), "t", Headers{}, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("publish: %v", err)
	}
	if _, err := b.Subscribe("t", Start{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("subscribe: %v", err)
	}
	s.Close() // closing afterwards must not panic
}

func TestStoreShutdownEndsNext(t *testing.T) {
	b, st := newBroker(t, nil)
	s, _ := b.Subscribe("t", Start{})
	errc := make(chan error, 1)
	go func() { _, err := s.Next(context.Background(), 1); errc <- err }()
	time.Sleep(20 * time.Millisecond)
	st.Close()
	if err := <-errc; !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

func TestStorageFailureSurfacesAsUnavailable(t *testing.T) {
	base := storage.NewMemFS()
	ffs := &storage.FaultFS{FS: base}
	b, _ := newBroker(t, func(o *storage.Options) { o.FS = ffs })
	pub(t, b, "t", "ok")
	ffs.SetHook(func(op, path string) error {
		if op == "sync" {
			return errors.New("disk on fire")
		}
		return nil
	})
	if _, err := b.Publish(context.Background(), "t", Headers{}, []byte("x")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("got %v", err)
	}
	// Reads keep working.
	s, _ := b.Subscribe("t", Start{Mode: StartEarliest})
	if m := next(t, s, 5); string(m[0].Payload) != "ok" {
		t.Fatalf("%+v", m)
	}
}

func TestTooLargeMessage(t *testing.T) {
	b, _ := newBroker(t, func(o *storage.Options) { o.MaxRecordBytes = 500 })
	if _, err := b.Publish(context.Background(), "t", Headers{}, make([]byte, 1000)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("got %v", err)
	}
}

func TestStatsCounters(t *testing.T) {
	b, _ := newBroker(t, nil)
	s, _ := b.Subscribe("t", Start{})
	pub(t, b, "t", "12345")
	pub(t, b, "u", "123")
	next(t, s, 10)
	st := b.Stats()
	if st.Published != 2 || st.PublishedBytes != 8 || st.Delivered != 1 || st.Topics != 2 || st.Subscriptions != 1 {
		t.Fatalf("%+v", st)
	}
}

func BenchmarkPublish(b *testing.B) {
	br, _ := newBroker(b, func(o *storage.Options) { o.CommitWindow = 100 * time.Microsecond })
	payload := make([]byte, 256)
	b.ReportAllocs()
	b.SetParallelism(8)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			br.Publish(context.Background(), "sensors/1", Headers{}, payload)
		}
	})
}
