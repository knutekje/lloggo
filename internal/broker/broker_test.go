package broker

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func recv(t *testing.T, s *Subscription) Message {
	t.Helper()
	select {
	case m, ok := <-s.C():
		if !ok {
			t.Fatalf("subscription closed: %v", s.Err())
		}
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message")
		return Message{}
	}
}

func expectNone(t *testing.T, s *Subscription) {
	t.Helper()
	select {
	case m, ok := <-s.C():
		t.Fatalf("unexpected receive: %+v ok=%v", m, ok)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestValidateTopic(t *testing.T) {
	valid := []string{"a", "sensors/temp", "ünï/トピック", strings.Repeat("a", MaxTopicLen), "a b", "a.b-c_d"}
	for _, n := range valid {
		if err := ValidateTopic(n); err != nil {
			t.Errorf("%q rejected: %v", n, err)
		}
	}
	invalid := []string{
		"", strings.Repeat("a", MaxTopicLen+1), "a\x00b", "a\nb", "a\x7fb",
		"sensors/+/temp", "sensors/#", "+", "#", "\xff\xfe",
	}
	for _, n := range invalid {
		if err := ValidateTopic(n); !errors.Is(err, ErrInvalidTopic) {
			t.Errorf("%q accepted (err=%v)", n, err)
		}
	}
}

func TestPublishAssignsMonotonicOffsetsPerTopic(t *testing.T) {
	b := New()
	for want := uint64(0); want < 5; want++ {
		got, err := b.Publish("a", []byte("x"))
		if err != nil || got != want {
			t.Fatalf("a: got %d,%v want %d", got, err, want)
		}
	}
	// A second topic has its own offset space.
	if got, _ := b.Publish("b", nil); got != 0 {
		t.Fatalf("b started at %d", got)
	}
	if got, _ := b.Publish("a", nil); got != 5 {
		t.Fatalf("a continued at %d", got)
	}
}

func TestPublishRejectsInvalidTopic(t *testing.T) {
	b := New()
	if _, err := b.Publish("", nil); !errors.Is(err, ErrInvalidTopic) {
		t.Fatalf("got %v", err)
	}
	if b.TopicCount() != 0 {
		t.Fatal("invalid publish created a topic")
	}
}

func TestSubscribeRejectsInvalidTopic(t *testing.T) {
	if _, err := New().Subscribe("a/#", 0); !errors.Is(err, ErrInvalidTopic) {
		t.Fatalf("got %v", err)
	}
}

func TestSubscriberGetsLiveMessagesOnly(t *testing.T) {
	b := New()
	if _, err := b.Publish("t", []byte("before")); err != nil {
		t.Fatal(err)
	}
	s, err := b.Subscribe("t", 0)
	if err != nil {
		t.Fatal(err)
	}
	expectNone(t, s) // history is not replayed in M1

	off, _ := b.Publish("t", []byte("after"))
	m := recv(t, s)
	if m.Topic != "t" || m.Offset != off || string(m.Payload) != "after" || off != 1 {
		t.Fatalf("got %+v (off %d)", m, off)
	}
}

func TestFanOutToAllSubscribers(t *testing.T) {
	b := New()
	var subs []*Subscription
	for i := 0; i < 3; i++ {
		s, _ := b.Subscribe("t", 0)
		subs = append(subs, s)
	}
	b.Publish("t", []byte("hi"))
	for i, s := range subs {
		if m := recv(t, s); string(m.Payload) != "hi" {
			t.Errorf("sub %d: %+v", i, m)
		}
	}
}

func TestTopicIsolation(t *testing.T) {
	b := New()
	sa, _ := b.Subscribe("a", 0)
	sb, _ := b.Subscribe("b", 0)
	b.Publish("a", []byte("for a"))
	if m := recv(t, sa); string(m.Payload) != "for a" {
		t.Fatalf("%+v", m)
	}
	expectNone(t, sb)
}

func TestSubscriptionCloseStopsDelivery(t *testing.T) {
	b := New()
	s, _ := b.Subscribe("t", 0)
	if b.SubscriberCount("t") != 1 {
		t.Fatal("subscriber not counted")
	}
	s.Close()
	s.Close() // idempotent
	if _, ok := <-s.C(); ok {
		t.Fatal("channel not closed")
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err after Close = %v, want nil", err)
	}
	if b.SubscriberCount("t") != 0 {
		t.Fatal("subscriber not removed")
	}
	if _, err := b.Publish("t", nil); err != nil {
		t.Fatalf("publish after unsubscribe: %v", err)
	}
}

func TestSlowConsumerIsDroppedAndPublisherNeverBlocks(t *testing.T) {
	b := New()
	slow, _ := b.Subscribe("t", 2)
	fast, _ := b.Subscribe("t", 100)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 50; i++ {
			if _, err := b.Publish("t", []byte{byte(i)}); err != nil {
				t.Errorf("publish %d: %v", i, err)
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher blocked by slow consumer")
	}

	// slow: gets what fit in its buffer, then is closed with ErrSlowConsumer.
	n := 0
	for range slow.C() {
		n++
	}
	if n != 2 {
		t.Errorf("slow consumer received %d, want 2", n)
	}
	if !errors.Is(slow.Err(), ErrSlowConsumer) {
		t.Errorf("slow.Err() = %v", slow.Err())
	}
	if b.SubscriberCount("t") != 1 {
		t.Errorf("subscribers = %d, want 1", b.SubscriberCount("t"))
	}
	// fast is unaffected and complete.
	for i := 0; i < 50; i++ {
		if m := recv(t, fast); m.Offset != uint64(i) {
			t.Fatalf("fast got offset %d at position %d", m.Offset, i)
		}
	}
}

func TestOrderingUnderConcurrentPublishers(t *testing.T) {
	const publishers, each = 8, 500
	b := New()
	s, _ := b.Subscribe("t", publishers*each)

	var wg sync.WaitGroup
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := b.Publish("t", []byte("x")); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()

	// The subscriber must observe a gapless, strictly increasing sequence.
	for want := uint64(0); want < publishers*each; want++ {
		if m := recv(t, s); m.Offset != want {
			t.Fatalf("offset %d, want %d", m.Offset, want)
		}
	}
}

func TestConcurrentSubscribeUnsubscribePublish(t *testing.T) {
	b := New()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // publisher
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				b.Publish("t", []byte("x"))
			}
		}
	}()
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				s, err := b.Subscribe("t", 4)
				if err != nil {
					t.Error(err)
					return
				}
				select {
				case <-s.C():
				default:
				}
				s.Close()
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	if n := b.SubscriberCount("t"); n != 0 {
		t.Fatalf("%d leaked subscriptions", n)
	}
}

func TestManyTopicsAreIndependent(t *testing.T) {
	b := New()
	const n = 2000
	subs := make([]*Subscription, n)
	for i := range subs {
		s, err := b.Subscribe(fmt.Sprintf("dev/%d/temp", i), 0)
		if err != nil {
			t.Fatal(err)
		}
		subs[i] = s
	}
	for i := range subs {
		b.Publish(fmt.Sprintf("dev/%d/temp", i), []byte{byte(i)})
	}
	for i, s := range subs {
		if m := recv(t, s); m.Offset != 0 || m.Payload[0] != byte(i) {
			t.Fatalf("topic %d got %+v", i, m)
		}
	}
	if b.TopicCount() != n {
		t.Fatalf("TopicCount = %d", b.TopicCount())
	}
}

func TestCloseEndsSubscriptionsAndRejectsOperations(t *testing.T) {
	b := New()
	s, _ := b.Subscribe("t", 0)
	b.Close()
	b.Close() // idempotent
	if _, ok := <-s.C(); ok {
		t.Fatal("channel still open")
	}
	if !errors.Is(s.Err(), ErrClosed) {
		t.Fatalf("Err = %v", s.Err())
	}
	if _, err := b.Publish("t", nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("publish: %v", err)
	}
	if _, err := b.Publish("new", nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("publish new topic: %v", err)
	}
	if _, err := b.Subscribe("t", 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("subscribe: %v", err)
	}
	s.Close() // closing after broker close must not panic
}

func TestSubscriberCountUnknownTopic(t *testing.T) {
	if n := New().SubscriberCount("nope"); n != 0 {
		t.Fatalf("got %d", n)
	}
}

func BenchmarkPublishNoSubscribers(b *testing.B) {
	br := New()
	payload := make([]byte, 256)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		br.Publish("sensors/1", payload)
	}
}

func BenchmarkPublishOneSubscriber(b *testing.B) {
	br := New()
	s, _ := br.Subscribe("sensors/1", 1024)
	go func() {
		for range s.C() {
		}
	}()
	payload := make([]byte, 256)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		br.Publish("sensors/1", payload)
	}
}
