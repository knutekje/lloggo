package server_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/knutekje/lloggo/internal/protocol"
	"github.com/knutekje/lloggo/internal/server"
	"github.com/knutekje/lloggo/internal/storage"
	"github.com/knutekje/lloggo/internal/testutil"
)

func TestMain(m *testing.M) {
	// Every test must leave no goroutines behind: connections, forwarders and
	// the accept loop all have to terminate on disconnect or shutdown.
	goleak.VerifyTestMain(m)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func sub(t *testing.T, topic string, start protocol.StartMode) []byte {
	t.Helper()
	b, err := protocol.SubscribeBody{Topic: topic, Start: start}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func topicBody(t *testing.T, topic string) []byte {
	t.Helper()
	b, err := protocol.TopicBody{Topic: topic}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func pubBody(t *testing.T, topic string, payload []byte) []byte {
	t.Helper()
	b, err := protocol.PublishBody{Topic: topic, Payload: payload}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPing(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	for i := 0; i < 3; i++ {
		id := c.Send(protocol.CmdPing, nil)
		f := c.WaitFor(id)
		if f.Cmd != protocol.CmdPong || f.ID != id {
			t.Fatalf("got %s", testutil.Describe(f))
		}
	}
}

func TestPublishWithoutSubscribersReturnsOffsets(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	for want := uint64(0); want < 3; want++ {
		if got := c.Publish("t", []byte("x")); got != want {
			t.Fatalf("offset %d, want %d", got, want)
		}
	}
}

func TestPublishSubscribeAcrossClients(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	subscriber := testutil.Dial(t, env.Addr)
	publisher := testutil.Dial(t, env.Addr)

	subID := subscriber.Subscribe("sensors/temp")
	off := publisher.Publish("sensors/temp", []byte("21.5"))

	id, m := subscriber.RecvMessage()
	if id != subID {
		t.Errorf("MESSAGE id = %d, want subscribe id %d", id, subID)
	}
	if m.Topic != "sensors/temp" || m.Offset != off || string(m.Payload) != "21.5" {
		t.Fatalf("got %+v", m)
	}
}

func TestSubscriberOnSameConnectionReceivesOwnPublish(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	c.Publish("t", []byte("echo"))
	if _, m := c.RecvMessage(); string(m.Payload) != "echo" {
		t.Fatalf("%+v", m)
	}
}

func TestFanOutAndTopicIsolation(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	a1, a2, b1 := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	pub := testutil.Dial(t, env.Addr)
	a1.Subscribe("a")
	a2.Subscribe("a")
	b1.Subscribe("b")

	pub.Publish("a", []byte("for-a"))
	for _, c := range []*testutil.Client{a1, a2} {
		if _, m := c.RecvMessage(); string(m.Payload) != "for-a" {
			t.Fatalf("%+v", m)
		}
	}
	if f, ok := b1.Recv(50 * time.Millisecond); ok {
		t.Fatalf("topic b received %s", testutil.Describe(f))
	}
}

func TestOneConnectionManyTopics(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	idA, idB := c.Subscribe("a"), c.Subscribe("b")
	pub := testutil.Dial(t, env.Addr)
	pub.Publish("b", []byte("1"))
	pub.Publish("a", []byte("2"))

	got := map[string]uint32{}
	for i := 0; i < 2; i++ {
		id, m := c.RecvMessage()
		got[m.Topic] = id
	}
	if got["a"] != idA || got["b"] != idB {
		t.Fatalf("ids by topic %v, want a=%d b=%d", got, idA, idB)
	}
}

func TestPipelinedPublishesAreAckedInOrder(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	const n = 200
	ids := make([]uint32, n)
	for i := range ids {
		ids[i] = c.Send(protocol.CmdPublish, pubBody(t, "t", []byte{byte(i)}))
	}
	for i, id := range ids {
		f := c.WaitFor(id)
		var ack protocol.PublishAckBody
		if f.Cmd != protocol.CmdOK || ack.Unmarshal(f.Body) != nil || ack.Offset != uint64(i) {
			t.Fatalf("publish %d: %s", i, testutil.Describe(f))
		}
	}
}

func TestMessagesArriveInPublishOrder(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	s, p := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	s.Subscribe("t")
	const n = 300
	for i := 0; i < n; i++ {
		p.Publish("t", []byte(fmt.Sprint(i)))
	}
	for i := 0; i < n; i++ {
		_, m := s.RecvMessage()
		if m.Offset != uint64(i) || string(m.Payload) != fmt.Sprint(i) {
			t.Fatalf("position %d: %+v", i, m)
		}
	}
}

func TestBinaryAndLargePayloads(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	s, p := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	s.Subscribe("t")
	for _, payload := range [][]byte{
		{},
		{0, 0, 0},
		bytes.Repeat([]byte{0xde, 0xad, 0x00}, 100),
		bytes.Repeat([]byte("L"), 512*1024),
	} {
		p.Publish("t", payload)
		if _, m := s.RecvMessage(); !bytes.Equal(m.Payload, payload) {
			t.Fatalf("payload of %d bytes corrupted (got %d)", len(payload), len(m.Payload))
		}
	}
}

func TestDuplicateSubscribeRejected(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	f := c.Call(protocol.CmdSubscribe, sub(t, "t", protocol.StartLatest))
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeAlreadySubscribed {
		t.Fatalf("code %v", code)
	}
	// Connection and original subscription still work.
	c.Publish("t", []byte("still-works"))
	if _, m := c.RecvMessage(); string(m.Payload) != "still-works" {
		t.Fatalf("%+v", m)
	}
}

func TestUnsubscribe(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c, p := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	p.Publish("t", []byte("1"))
	c.RecvMessage()

	if f := c.Call(protocol.CmdUnsubscribe, topicBody(t, "t")); f.Cmd != protocol.CmdOK {
		t.Fatalf("unsubscribe: %s", testutil.Describe(f))
	}
	if n := env.Broker.SubscriberCount("t"); n != 0 {
		t.Fatalf("broker still has %d subscribers", n)
	}
	p.Publish("t", []byte("2"))
	if f, ok := c.Recv(50 * time.Millisecond); ok {
		t.Fatalf("received after unsubscribe: %s", testutil.Describe(f))
	}

	// Unsubscribing again fails, and resubscribing works.
	f := c.Call(protocol.CmdUnsubscribe, topicBody(t, "t"))
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeNotSubscribed {
		t.Fatalf("code %v", code)
	}
	c.Subscribe("t")
	p.Publish("t", []byte("3"))
	if _, m := c.RecvMessage(); string(m.Payload) != "3" {
		t.Fatalf("%+v", m)
	}
}

func TestNoMessageFollowsUnsubscribeOK(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c, p := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	for i := 0; i < 50; i++ {
		p.Publish("t", []byte("x"))
	}
	id := c.Send(protocol.CmdUnsubscribe, topicBody(t, "t"))
	// Anything already queued before the OK is fine; nothing may come after it.
	for {
		f, err := c.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if f.Cmd == protocol.CmdOK && f.ID == id {
			break
		}
		if f.Cmd != protocol.CmdMessage {
			t.Fatalf("unexpected %s", testutil.Describe(f))
		}
	}
	if f, ok := c.Recv(100 * time.Millisecond); ok {
		t.Fatalf("frame after unsubscribe OK: %s", testutil.Describe(f))
	}
}

func TestInvalidTopicsRejectedConnectionSurvives(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	for _, topic := range []string{"", "a/+/b", "a/#", "bad\x00name", string(bytes.Repeat([]byte("a"), 256))} {
		f := c.Call(protocol.CmdPublish, pubBody(t, topic, []byte("x")))
		if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeInvalidTopic {
			t.Errorf("publish %q: %v", topic, code)
		}
		f = c.Call(protocol.CmdSubscribe, sub(t, topic, protocol.StartLatest))
		if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeInvalidTopic {
			t.Errorf("subscribe %q: %v", topic, code)
		}
	}
	if env.Broker.TopicCount() != 0 {
		t.Errorf("invalid requests created %d topics", env.Broker.TopicCount())
	}
	c.Publish("ok", nil) // still usable
}

func TestMalformedBodiesRejectedConnectionSurvives(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	for _, cmd := range []protocol.Command{protocol.CmdPublish, protocol.CmdSubscribe, protocol.CmdUnsubscribe} {
		for _, body := range [][]byte{nil, {0}, {0, 9, 'a'}} {
			f := c.Call(cmd, body)
			if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeMalformed {
				t.Errorf("%v body %v: code %v", cmd, body, code)
			}
		}
	}
	c.Publish("ok", nil)
}

func TestUnknownCommandRejectedConnectionSurvives(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	for _, cmd := range []protocol.Command{0x00, 0x55, protocol.CmdOK, protocol.CmdMessage, 0xff} {
		f := c.Call(cmd, []byte("x"))
		if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeUnsupported {
			t.Errorf("cmd %v: code %v", cmd, code)
		}
	}
	c.Publish("ok", nil)
}

// Guards the "every protocol command has a server test" rule: adding a
// command to protocol.RequestCommands without handling it fails here.
func TestEveryRequestCommandIsHandled(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	for _, cmd := range protocol.RequestCommands() {
		f := c.Call(cmd, nil)
		if f.Cmd == protocol.CmdErr && testutil.ErrCodeOf(t, f) == protocol.ErrCodeUnsupported {
			t.Errorf("request command %v is not handled by the server", cmd)
		}
	}
}

func TestReplayFromEarliestOffsetAndTime(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	p := testutil.Dial(t, env.Addr)
	t0 := time.Now().UnixNano()
	for i := 0; i < 20; i++ {
		p.Publish("t", []byte(fmt.Sprintf("m%d", i)))
		if i == 9 {
			time.Sleep(5 * time.Millisecond)
			t0 = time.Now().UnixNano() // records 10.. are ingested at or after t0
			time.Sleep(5 * time.Millisecond)
		}
	}
	read := func(c *testutil.Client, n int) []string {
		var out []string
		for len(out) < n {
			_, m := c.RecvMessage()
			out = append(out, string(m.Payload))
		}
		return out
	}

	c := testutil.Dial(t, env.Addr)
	id, reply := c.SubscribeFrom("t", protocol.StartEarliest, 0)
	var ack protocol.SubscribeAckBody
	if reply.Cmd != protocol.CmdOK || ack.Unmarshal(reply.Body) != nil || ack.Offset != 0 {
		t.Fatalf("earliest: %s", testutil.Describe(reply))
	}
	if got := read(c, 20); got[0] != "m0" || got[19] != "m19" {
		t.Fatalf("earliest replay: %v", got)
	}
	// ...and it keeps following the live end afterwards, with the same id.
	p.Publish("t", []byte("live"))
	if mid, m := c.RecvMessage(); mid != id || string(m.Payload) != "live" || m.Offset != 20 {
		t.Fatalf("live after replay: id=%d %+v", mid, m)
	}

	c2 := testutil.Dial(t, env.Addr)
	_, reply = c2.SubscribeFrom("t", protocol.StartOffset, 15)
	if reply.Cmd != protocol.CmdOK || ack.Unmarshal(reply.Body) != nil || ack.Offset != 15 {
		t.Fatalf("offset: %s", testutil.Describe(reply))
	}
	if got := read(c2, 6); got[0] != "m15" || got[5] != "live" {
		t.Fatalf("offset replay: %v", got)
	}

	c3 := testutil.Dial(t, env.Addr)
	_, reply = c3.SubscribeFrom("t", protocol.StartTime, uint64(t0))
	if reply.Cmd != protocol.CmdOK || ack.Unmarshal(reply.Body) != nil || ack.Offset != 10 {
		t.Fatalf("time: %s (start %d)", testutil.Describe(reply), ack.Offset)
	}
	if got := read(c3, 1); got[0] != "m10" {
		t.Fatalf("time replay: %v", got)
	}

	// Latest reports the live end as its start offset.
	c4 := testutil.Dial(t, env.Addr)
	_, reply = c4.SubscribeFrom("t", protocol.StartLatest, 0)
	if ack.Unmarshal(reply.Body) != nil || ack.Offset != 21 {
		t.Fatalf("latest start %d", ack.Offset)
	}
}

func TestReplayOutOfRangeIsAnErrorAndConnectionSurvives(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	c.Publish("t", []byte("x"))
	_, reply := c.SubscribeFrom("t", protocol.StartOffset, 99)
	if code := testutil.ErrCodeOf(t, reply); code != protocol.ErrCodeOutOfRange {
		t.Fatalf("code %v", code)
	}
	_, reply = c.SubscribeFrom("never", protocol.StartOffset, 5)
	if code := testutil.ErrCodeOf(t, reply); code != protocol.ErrCodeOutOfRange {
		t.Fatalf("unknown topic: code %v", code)
	}
	if env.Broker.SubscriberCount("t") != 0 {
		t.Fatal("rejected subscribe left a subscription behind")
	}
	c.Publish("t", nil) // still usable
}

func TestHeadersAndTimestampTravelEndToEnd(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	s, p := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	s.Subscribe("t")
	before := time.Now().UnixNano()
	p.PublishH("t", protocol.Headers{ContentType: "application/json", SourceTime: 1700000000123456789}, []byte(`{"temp":21.5}`))
	p.Publish("t", []byte("plain"))

	_, m := s.RecvMessage()
	if m.Headers.ContentType != "application/json" || m.Headers.SourceTime != 1700000000123456789 || string(m.Payload) != `{"temp":21.5}` {
		t.Fatalf("%+v", m)
	}
	if m.Timestamp < before || m.Timestamp > time.Now().UnixNano() {
		t.Fatalf("ingest timestamp %d", m.Timestamp)
	}
	_, m2 := s.RecvMessage()
	if m2.Headers != (protocol.Headers{}) || m2.Timestamp < m.Timestamp {
		t.Fatalf("%+v", m2)
	}
}

func TestOversizedHeaderRejected(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	body, _ := protocol.PublishBody{Topic: "t", Headers: protocol.Headers{ContentType: string(bytes.Repeat([]byte("x"), 500))}}.Marshal()
	if code := testutil.ErrCodeOf(t, c.Call(protocol.CmdPublish, body)); code != protocol.ErrCodeMalformed {
		t.Fatalf("code %v", code)
	}
	c.Publish("t", nil)
}

// A client that does not read for a while falls behind in the log, loses
// nothing, and catches up in order once it reads again.
func TestLaggingSubscriberCatchesUp(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	s, p := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	s.Subscribe("t")
	const n = 1500
	for i := 0; i < n; i++ {
		p.Publish("t", []byte(fmt.Sprintf("message-%d", i)))
	}
	for i := 0; i < n; i++ {
		_, m := s.RecvMessage()
		if m.Offset != uint64(i) || string(m.Payload) != fmt.Sprintf("message-%d", i) {
			t.Fatalf("position %d: %+v", i, m)
		}
	}
}

// Everything the server acknowledged must be there after a restart, and after
// a power cut that loses all unsynced data.
func TestPublishedMessagesSurviveRestartAndCrash(t *testing.T) {
	fsys := storage.NewMemFS()
	mod := func(fs storage.FS) func(*storage.Options) {
		return func(o *storage.Options) { o.FS = fs }
	}
	env1 := testutil.StartServerWith(t, server.Config{}, mod(fsys))
	p := testutil.Dial(t, env1.Addr)
	for i := 0; i < 30; i++ {
		p.Publish("a", []byte(fmt.Sprintf("a%d", i)))
		p.PublishH("b/c", protocol.Headers{ContentType: "text/plain"}, []byte(fmt.Sprintf("b%d", i)))
	}
	crashed := fsys.Crash() // power cut while the server is still running
	env1.Stop()             // graceful restart of the same data
	for name, fs := range map[string]storage.FS{"after power cut": crashed, "after clean restart": fsys} {
		env := testutil.StartServerWith(t, server.Config{}, mod(fs))
		c := testutil.Dial(t, env.Addr)
		c.SubscribeFrom("a", protocol.StartEarliest, 0)
		c.SubscribeFrom("b/c", protocol.StartEarliest, 0)
		seen := map[string]int{}
		for i := 0; i < 60; i++ {
			_, m := c.RecvMessage()
			want := fmt.Sprintf("%s%d", map[string]string{"a": "a", "b/c": "b"}[m.Topic], seen[m.Topic])
			if string(m.Payload) != want || m.Offset != uint64(seen[m.Topic]) {
				t.Fatalf("%s: topic %s offset %d payload %q, want %q", name, m.Topic, m.Offset, m.Payload, want)
			}
			if m.Topic == "b/c" && m.Headers.ContentType != "text/plain" {
				t.Fatalf("%s: headers lost: %+v", name, m.Headers)
			}
			seen[m.Topic]++
		}
		if off := c.Publish("a", []byte("after")); off != 30 {
			t.Fatalf("%s: offsets must continue, got %d", name, off)
		}
		env.Stop()
	}
}

func TestStorageFailureIsReportedAsUnavailable(t *testing.T) {
	ffs := &storage.FaultFS{FS: storage.NewMemFS()}
	env := testutil.StartServerWith(t, server.Config{}, func(o *storage.Options) { o.FS = ffs })
	c := testutil.Dial(t, env.Addr)
	c.Publish("t", []byte("ok"))
	ffs.SetHook(func(op, path string) error {
		if op == "sync" {
			return errors.New("disk failure")
		}
		return nil
	})
	f := c.Call(protocol.CmdPublish, pubBody(t, "t", []byte("lost")))
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeUnavailable {
		t.Fatalf("code %v", code)
	}
	// Existing data stays readable and the connection stays up.
	r := testutil.Dial(t, env.Addr)
	r.SubscribeFrom("t", protocol.StartEarliest, 0)
	if _, m := r.RecvMessage(); string(m.Payload) != "ok" {
		t.Fatalf("%+v", m)
	}
}

func TestOversizedFrameGetsErrorThenDisconnect(t *testing.T) {
	env := testutil.StartServer(t, server.Config{MaxFrameSize: 1024})
	c := testutil.Dial(t, env.Addr)
	hdr := binary.BigEndian.AppendUint32(nil, 2000)
	if _, err := c.Conn().Write(hdr); err != nil {
		t.Fatal(err)
	}
	f, err := c.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeFrameTooLarge {
		t.Fatalf("code %v", code)
	}
	if _, err := c.ReadFrame(); err == nil {
		t.Fatal("connection stayed open after unrecoverable framing error")
	}
}

func TestFrameAtMaxSizeAccepted(t *testing.T) {
	const max = 1024
	env := testutil.StartServer(t, server.Config{MaxFrameSize: max})
	c := testutil.Dial(t, env.Addr)
	topic := "t"
	payload := make([]byte, max-protocol.HeaderSize-2-len(topic)-1) // 1 = headers flags byte
	c.Publish(topic, payload)                                       // frame length == max exactly
}

func TestTooShortFrameGetsErrorThenDisconnect(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	c.Conn().Write(binary.BigEndian.AppendUint32(nil, 2))
	f, err := c.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeMalformed {
		t.Fatalf("code %v", code)
	}
	if _, err := c.ReadFrame(); err == nil {
		t.Fatal("connection stayed open")
	}
}

func TestGarbageDoesNotKillServer(t *testing.T) {
	env := testutil.StartServer(t, server.Config{MaxFrameSize: 4096})
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 20; i++ {
		nc, err := net.Dial("tcp", env.Addr)
		if err != nil {
			t.Fatal(err)
		}
		junk := make([]byte, rng.Intn(512))
		rng.Read(junk)
		nc.Write(junk)
		nc.Close()
	}
	c := testutil.Dial(t, env.Addr)
	c.Publish("alive", nil)
	eventually(t, "garbage connections to be reaped", func() bool { return env.Server.ConnCount() == 1 })
}

func TestClientDisconnectReleasesSubscriptions(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	c.Subscribe("a")
	c.Subscribe("b")
	if env.Broker.SubscriberCount("a") != 1 || env.Server.ConnCount() != 1 {
		t.Fatal("setup failed")
	}
	c.Close()
	eventually(t, "subscriptions released", func() bool {
		return env.Broker.SubscriberCount("a") == 0 && env.Broker.SubscriberCount("b") == 0 && env.Server.ConnCount() == 0
	})
}

func TestIdleTimeoutDisconnects(t *testing.T) {
	env := testutil.StartServer(t, server.Config{IdleTimeout: 100 * time.Millisecond})
	c := testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	// Keepalive pings hold the connection open past several idle periods.
	for i := 0; i < 4; i++ {
		time.Sleep(50 * time.Millisecond)
		c.Call(protocol.CmdPing, nil)
	}
	// Silence gets it closed, and its subscription released.
	eventually(t, "idle disconnect", func() bool { return env.Server.ConnCount() == 0 })
	if env.Broker.SubscriberCount("t") != 0 {
		t.Fatal("idle-disconnected client kept its subscription")
	}
}

func TestStalledClientIsDisconnectedAndPublisherUnaffected(t *testing.T) {
	env := testutil.StartServer(t, server.Config{WriteTimeout: 200 * time.Millisecond})
	stalled := testutil.Dial(t, env.Addr) // subscribes, then never reads
	stalled.Subscribe("t")
	pub := testutil.Dial(t, env.Addr)

	big := make([]byte, 512*1024)
	for i := 0; env.Server.ConnCount() > 1 || i < 40; i++ {
		if i > 2000 {
			t.Fatal("stalled client was never disconnected")
		}
		pub.Publish("t", big)
	}
	eventually(t, "stalled client reaped", func() bool {
		return env.Server.ConnCount() == 1 && env.Broker.SubscriberCount("t") == 0
	})
	pub.Publish("t", []byte("publisher still fine"))
}

func TestBrokerCloseNotifiesSubscribers(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	subID := c.Subscribe("t")
	env.Broker.Close()
	f, ok := c.Recv(2 * time.Second)
	if !ok {
		t.Fatal("no notification")
	}
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeShuttingDown || f.ID != subID {
		t.Fatalf("got %s", testutil.Describe(f))
	}
	// New operations are refused politely.
	f = c.Call(protocol.CmdPublish, pubBody(t, "t", nil))
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeShuttingDown {
		t.Fatalf("publish after close: %v", code)
	}
}

func TestShutdownClosesClientsAndServeReturnsNil(t *testing.T) {
	env := testutil.StartServer(t, server.Config{}) // supplies the broker
	// A dedicated server lets us assert on Serve's return value.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := server.New(env.Broker, server.Config{}, nil)
	serveErr := make(chan error, 1)
	go func() { serveErr <- s.Serve(ln) }()

	c := testutil.Dial(t, ln.Addr().String())
	c.Subscribe("t")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-serveErr; err != nil {
		t.Fatalf("Serve returned %v after Shutdown", err)
	}
	if _, err := c.ReadFrame(); err == nil {
		t.Fatal("client connection survived shutdown")
	}
	if _, err := net.DialTimeout("tcp", ln.Addr().String(), 200*time.Millisecond); err == nil {
		t.Fatal("listener still accepting after shutdown")
	}
	if env.Broker.SubscriberCount("t") != 0 {
		t.Fatal("subscription leaked through shutdown")
	}
	// Shutdown is idempotent.
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func TestServeAfterShutdownReturnsImmediately(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	s := server.New(env.Broker, server.Config{}, nil)
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	if err := s.Serve(ln); err != nil {
		t.Fatalf("got %v", err)
	}
	if _, err := ln.Accept(); err == nil {
		t.Fatal("listener not closed")
	}
}

type failingListener struct{ err error }

func (l failingListener) Accept() (net.Conn, error) { return nil, l.err }
func (l failingListener) Close() error              { return nil }
func (l failingListener) Addr() net.Addr            { return &net.TCPAddr{} }

func TestServeReturnsFatalAcceptError(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	s := server.New(env.Broker, server.Config{}, nil)
	boom := errors.New("boom")
	if err := s.Serve(failingListener{boom}); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
}

func TestManyConcurrentClients(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	const clients, msgs = 50, 40
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			topic := fmt.Sprintf("dev/%d", i)
			s, p := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
			s.Subscribe(topic)
			for n := 0; n < msgs; n++ {
				p.Publish(topic, []byte{byte(n)})
			}
			for n := 0; n < msgs; n++ {
				if _, m := s.RecvMessage(); m.Offset != uint64(n) || m.Payload[0] != byte(n) {
					t.Errorf("client %d msg %d: %+v", i, n, m)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestClientHalfClosedMidFrame(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	nc, err := net.Dial("tcp", env.Addr)
	if err != nil {
		t.Fatal(err)
	}
	full, _ := protocol.AppendFrame(nil, protocol.Frame{Cmd: protocol.CmdPublish, ID: 1, Body: pubBody(t, "t", []byte("payload"))})
	nc.Write(full[:len(full)-3])
	nc.Close()
	eventually(t, "partial-frame client reaped", func() bool { return env.Server.ConnCount() == 0 })
	if env.Broker.TopicCount() != 0 {
		t.Fatal("truncated publish was applied")
	}
}

func TestRecordTooLargeForStorageIsRejected(t *testing.T) {
	env := testutil.StartServerWith(t, server.Config{}, func(o *storage.Options) { o.MaxRecordBytes = 2000 })
	c := testutil.Dial(t, env.Addr)
	f := c.Call(protocol.CmdPublish, pubBody(t, "t", make([]byte, 5000)))
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeFrameTooLarge {
		t.Fatalf("code %v", code)
	}
	c.Publish("t", []byte("small is fine"))
}

func TestServerStatsCountTrafficByCommandAndError(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	c.Publish("t", nil)
	c.Publish("t", nil)
	c.Call(protocol.CmdPing, nil)
	c.Call(protocol.Command(0x55), nil)
	c.Call(protocol.CmdPublish, []byte{0})
	st := env.Server.Stats()
	if st.Connections != 1 || st.ConnectionsTotal != 1 {
		t.Fatalf("%+v", st)
	}
	if st.Frames[protocol.CmdPublish] != 3 || st.Frames[protocol.CmdPing] != 1 || st.Frames[protocol.Command(0x55)] != 1 {
		t.Fatalf("frames %v", st.Frames)
	}
	if st.Errors[protocol.ErrCodeUnsupported] != 1 || st.Errors[protocol.ErrCodeMalformed] != 1 {
		t.Fatalf("errors %v", st.Errors)
	}
}

func TestSubscriberToldWhenBrokerShutsDownMidReplay(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	p := testutil.Dial(t, env.Addr)
	for i := 0; i < 5; i++ {
		p.Publish("t", []byte("x"))
	}
	id, _ := c.SubscribeFrom("t", protocol.StartEarliest, 0)
	for i := 0; i < 5; i++ {
		c.RecvMessage()
	}
	env.Broker.Close()
	f, ok := c.Recv(2 * time.Second)
	if !ok {
		t.Fatal("no shutdown notice")
	}
	if code := testutil.ErrCodeOf(t, f); code != protocol.ErrCodeShuttingDown || f.ID != id {
		t.Fatalf("%s", testutil.Describe(f))
	}
}
