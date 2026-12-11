package protocol

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestPublishBodyRoundTrip(t *testing.T) {
	tests := []PublishBody{
		{Topic: "sensors/temp", Payload: []byte("21.5")},
		{Topic: "t", Payload: nil},
		{Topic: "", Payload: []byte("empty topic is a codec-level success")},
		{Topic: "ünïcödé/トピック", Payload: []byte{0, 1, 2, 255}},
	}
	for _, in := range tests {
		b, err := in.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		var out PublishBody
		if err := out.Unmarshal(b); err != nil {
			t.Fatal(err)
		}
		if out.Topic != in.Topic || !bytes.Equal(out.Payload, in.Payload) {
			t.Fatalf("got %+v want %+v", out, in)
		}
	}
}

func TestPublishBodyMalformed(t *testing.T) {
	for name, in := range map[string][]byte{
		"empty":                  nil,
		"one byte":               {0},
		"length beyond body":     {0, 5, 'a', 'b'},
		"length exactly missing": {0xff, 0xff},
	} {
		t.Run(name, func(t *testing.T) {
			var p PublishBody
			if err := p.Unmarshal(in); !errors.Is(err, ErrMalformed) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestMarshalStringTooLong(t *testing.T) {
	long := strings.Repeat("a", 1<<16)
	if _, err := (PublishBody{Topic: long}).Marshal(); !errors.Is(err, ErrStringTooLong) {
		t.Errorf("publish: %v", err)
	}
	if _, err := (SubscribeBody{Topic: long}).Marshal(); !errors.Is(err, ErrStringTooLong) {
		t.Errorf("subscribe: %v", err)
	}
	if _, err := (TopicBody{Topic: long}).Marshal(); !errors.Is(err, ErrStringTooLong) {
		t.Errorf("topic: %v", err)
	}
	if _, err := (MessageBody{Topic: long}).Marshal(); !errors.Is(err, ErrStringTooLong) {
		t.Errorf("message: %v", err)
	}
	// The largest representable string is accepted.
	if _, err := (TopicBody{Topic: long[:1<<16-1]}).Marshal(); err != nil {
		t.Errorf("max length rejected: %v", err)
	}
}

func TestSubscribeBodyRoundTrip(t *testing.T) {
	for _, in := range []SubscribeBody{
		{Topic: "a", Start: StartLatest},
		{Topic: "a/b", Start: StartEarliest},
		{Topic: "a/b/c", Start: StartOffset, Offset: 1<<63 + 5},
	} {
		b, err := in.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		var out SubscribeBody
		if err := out.Unmarshal(b); err != nil {
			t.Fatal(err)
		}
		if out != in {
			t.Fatalf("got %+v want %+v", out, in)
		}
	}
}

func TestSubscribeBodyMalformed(t *testing.T) {
	good, _ := SubscribeBody{Topic: "t", Start: StartLatest}.Marshal()
	badMode := append([]byte(nil), good...)
	badMode[len(badMode)-9] = 3 // StartMode beyond StartOffset

	for name, in := range map[string][]byte{
		"empty":         nil,
		"no tail":       {0, 1, 't'},
		"short tail":    good[:len(good)-1],
		"trailing byte": append(append([]byte(nil), good...), 0),
		"bad mode":      badMode,
	} {
		t.Run(name, func(t *testing.T) {
			var s SubscribeBody
			if err := s.Unmarshal(in); !errors.Is(err, ErrMalformed) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestTopicBody(t *testing.T) {
	b, err := TopicBody{Topic: "x/y"}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var out TopicBody
	if err := out.Unmarshal(b); err != nil || out.Topic != "x/y" {
		t.Fatalf("%+v %v", out, err)
	}
	if err := out.Unmarshal(append(b, 'z')); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing data: %v", err)
	}
	if err := out.Unmarshal(nil); !errors.Is(err, ErrMalformed) {
		t.Fatalf("empty: %v", err)
	}
}

func TestPublishAckBody(t *testing.T) {
	for _, off := range []uint64{0, 1, 1<<64 - 1} {
		var out PublishAckBody
		if err := out.Unmarshal(PublishAckBody{Offset: off}.Marshal()); err != nil || out.Offset != off {
			t.Fatalf("offset %d: %+v %v", off, out, err)
		}
	}
	var out PublishAckBody
	for _, n := range []int{0, 7, 9} {
		if err := out.Unmarshal(make([]byte, n)); !errors.Is(err, ErrMalformed) {
			t.Errorf("len %d: %v", n, err)
		}
	}
}

func TestErrBody(t *testing.T) {
	for _, in := range []ErrBody{
		{Code: ErrCodeInvalidTopic, Message: "bad topic"},
		{Code: ErrCodeInternal},
		{Code: 65535, Message: "unknown codes survive"},
	} {
		var out ErrBody
		if err := out.Unmarshal(in.Marshal()); err != nil || out != in {
			t.Fatalf("got %+v %v want %+v", out, err, in)
		}
	}
	var out ErrBody
	if err := out.Unmarshal([]byte{1}); !errors.Is(err, ErrMalformed) {
		t.Fatalf("short: %v", err)
	}
}

func TestErrCodeString(t *testing.T) {
	for c := ErrCodeMalformed; c <= ErrCodeShuttingDown; c++ {
		if s := c.String(); s == "" || strings.HasPrefix(s, "code(") {
			t.Errorf("code %d has no name: %q", uint16(c), s)
		}
	}
	if s := ErrCode(999).String(); s != "code(999)" {
		t.Errorf("unknown: %q", s)
	}
}

func TestMessageBodyRoundTrip(t *testing.T) {
	for _, in := range []MessageBody{
		{Topic: "a", Offset: 0, Payload: []byte("x")},
		{Topic: "a/b", Offset: 1<<64 - 1},
	} {
		b, err := in.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		var out MessageBody
		if err := out.Unmarshal(b); err != nil {
			t.Fatal(err)
		}
		if out.Topic != in.Topic || out.Offset != in.Offset || !bytes.Equal(out.Payload, in.Payload) {
			t.Fatalf("got %+v want %+v", out, in)
		}
	}
	var out MessageBody
	for name, in := range map[string][]byte{
		"empty":        nil,
		"no offset":    {0, 1, 't'},
		"short offset": {0, 1, 't', 1, 2, 3},
	} {
		if err := out.Unmarshal(in); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func FuzzUnmarshalBodies(f *testing.F) {
	pub, _ := PublishBody{Topic: "t", Payload: []byte("p")}.Marshal()
	sub, _ := SubscribeBody{Topic: "t", Start: StartOffset, Offset: 3}.Marshal()
	msg, _ := MessageBody{Topic: "t", Offset: 1, Payload: []byte("p")}.Marshal()
	for _, s := range [][]byte{nil, pub, sub, msg, {0xff, 0xff, 0}} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		// Decoders must never panic, and whatever they accept must survive a
		// marshal/unmarshal round trip unchanged.
		var p PublishBody
		if p.Unmarshal(in) == nil {
			b, err := p.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			var q PublishBody
			if err := q.Unmarshal(b); err != nil || q.Topic != p.Topic || !bytes.Equal(q.Payload, p.Payload) {
				t.Fatalf("publish round trip: %+v vs %+v (%v)", q, p, err)
			}
		}
		var s SubscribeBody
		if s.Unmarshal(in) == nil {
			b, err := s.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			var q SubscribeBody
			if err := q.Unmarshal(b); err != nil || q != s {
				t.Fatalf("subscribe round trip: %+v vs %+v (%v)", q, s, err)
			}
		}
		var m MessageBody
		if m.Unmarshal(in) == nil {
			b, err := m.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			var q MessageBody
			if err := q.Unmarshal(b); err != nil || q.Topic != m.Topic || q.Offset != m.Offset || !bytes.Equal(q.Payload, m.Payload) {
				t.Fatalf("message round trip: %+v vs %+v (%v)", q, m, err)
			}
		}
		var tb TopicBody
		_ = tb.Unmarshal(in)
		var a PublishAckBody
		_ = a.Unmarshal(in)
		var e ErrBody
		_ = e.Unmarshal(in)
	})
}
