package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func encode(t testing.TB, f Frame) []byte {
	t.Helper()
	b, err := AppendFrame(nil, f)
	if err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	return b
}

func TestFrameRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		f    Frame
	}{
		{"empty body", Frame{Cmd: CmdPing, ID: 1}},
		{"with body", Frame{Cmd: CmdPublish, ID: 42, Body: []byte("hello")}},
		{"max id", Frame{Cmd: CmdOK, ID: 0xffffffff, Body: []byte{0}}},
		{"unknown cmd is preserved", Frame{Cmd: Command(0x7f), ID: 7, Body: []byte{1, 2, 3}}},
		{"binary body", Frame{Cmd: CmdMessage, ID: 9, Body: bytes.Repeat([]byte{0x00, 0xff}, 1000)}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteFrame(&buf, tc.f); err != nil {
				t.Fatal(err)
			}
			got, err := ReadFrame(&buf, DefaultMaxFrame)
			if err != nil {
				t.Fatal(err)
			}
			if got.Cmd != tc.f.Cmd || got.ID != tc.f.ID || !bytes.Equal(got.Body, tc.f.Body) {
				t.Fatalf("got %+v want %+v", got, tc.f)
			}
			if buf.Len() != 0 {
				t.Fatalf("%d trailing bytes", buf.Len())
			}
		})
	}
}

func TestReadFrameSequence(t *testing.T) {
	var buf bytes.Buffer
	for i := uint32(0); i < 5; i++ {
		if err := WriteFrame(&buf, Frame{Cmd: CmdPublish, ID: i, Body: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(0); i < 5; i++ {
		f, err := ReadFrame(&buf, DefaultMaxFrame)
		if err != nil {
			t.Fatal(err)
		}
		if f.ID != i || f.Body[0] != byte(i) {
			t.Fatalf("frame %d: %+v", i, f)
		}
	}
	if _, err := ReadFrame(&buf, DefaultMaxFrame); err != io.EOF {
		t.Fatalf("want io.EOF at clean end, got %v", err)
	}
}

// A reader that returns one byte at a time must still produce whole frames.
func TestReadFrameFragmentedStream(t *testing.T) {
	want := Frame{Cmd: CmdPublish, ID: 3, Body: []byte("fragmented payload")}
	got, err := ReadFrame(iotest.OneByteReader(bytes.NewReader(encode(t, want))), DefaultMaxFrame)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != want.ID || !bytes.Equal(got.Body, want.Body) {
		t.Fatalf("got %+v", got)
	}
}

func TestReadFrameErrors(t *testing.T) {
	lenOnly := func(n uint32) []byte { return binary.BigEndian.AppendUint32(nil, n) }
	full := encode(t, Frame{Cmd: CmdPublish, ID: 1, Body: []byte("abcdef")})

	tests := []struct {
		name  string
		in    []byte
		max   uint32
		is    error
		exact bool
	}{
		{"empty stream", nil, 100, io.EOF, true},
		{"partial length", []byte{0, 0}, 100, io.ErrUnexpectedEOF, true},
		{"length below header", lenOnly(HeaderSize - 1), 100, ErrFrameTooShort, false},
		{"zero length", lenOnly(0), 100, ErrFrameTooShort, false},
		{"over limit", lenOnly(101), 100, ErrFrameTooLarge, false},
		{"huge length does not allocate", lenOnly(0xffffffff), 100, ErrFrameTooLarge, false},
		{"length but no body", lenOnly(10), 100, io.ErrUnexpectedEOF, true},
		{"truncated body", full[:len(full)-1], 100, io.ErrUnexpectedEOF, true},
		{"truncated header", full[:6], 100, io.ErrUnexpectedEOF, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadFrame(bytes.NewReader(tc.in), tc.max)
			if err == nil {
				t.Fatal("expected error")
			}
			if tc.exact && err != tc.is {
				t.Fatalf("got %v want %v", err, tc.is)
			}
			if !errors.Is(err, tc.is) {
				t.Fatalf("got %v want %v", err, tc.is)
			}
		})
	}
}

func TestReadFrameAtExactLimit(t *testing.T) {
	body := bytes.Repeat([]byte("x"), 100)
	max := uint32(HeaderSize + len(body))
	if _, err := ReadFrame(bytes.NewReader(encode(t, Frame{Cmd: CmdPublish, Body: body})), max); err != nil {
		t.Fatalf("frame at exact limit rejected: %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader(encode(t, Frame{Cmd: CmdPublish, Body: append(body, 'x')})), max); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("frame one byte over limit: %v", err)
	}
}

func TestReadFramePropagatesReaderError(t *testing.T) {
	boom := errors.New("boom")
	r := io.MultiReader(bytes.NewReader(encode(t, Frame{Cmd: CmdPing})[:3]), iotest.ErrReader(boom))
	if _, err := ReadFrame(r, 100); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
}

type shortWriter struct{ calls int }

func (w *shortWriter) Write(p []byte) (int, error) { w.calls++; return len(p), nil }

func TestWriteFrameIsSingleWrite(t *testing.T) {
	var w shortWriter
	if err := WriteFrame(&w, Frame{Cmd: CmdPublish, ID: 1, Body: []byte("payload")}); err != nil {
		t.Fatal(err)
	}
	if w.calls != 1 {
		t.Fatalf("WriteFrame used %d writes, want 1", w.calls)
	}
}

func TestWriteFramePropagatesWriterError(t *testing.T) {
	boom := errors.New("boom")
	err := WriteFrame(errWriter{boom}, Frame{Cmd: CmdPing})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
}

type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

func TestAppendFramePreservesPrefix(t *testing.T) {
	got, err := AppendFrame([]byte("pre"), Frame{Cmd: CmdPing, ID: 5})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(got, []byte("pre")) {
		t.Fatalf("prefix lost: %x", got)
	}
	f, err := ReadFrame(bytes.NewReader(got[3:]), 100)
	if err != nil || f.ID != 5 {
		t.Fatalf("%+v %v", f, err)
	}
}

func TestCommandString(t *testing.T) {
	for _, c := range append(RequestCommands(), CmdOK, CmdErr, CmdMessage, CmdPong) {
		if s := c.String(); s == "" || strings.HasPrefix(s, "CMD(") {
			t.Errorf("command 0x%02x has no name: %q", uint8(c), s)
		}
	}
	if s := Command(0x7e).String(); s != "CMD(0x7e)" {
		t.Errorf("unknown command string: %q", s)
	}
}

func TestRequestCommandsAreBelow0x80(t *testing.T) {
	seen := map[Command]bool{}
	for _, c := range RequestCommands() {
		if c >= 0x80 {
			t.Errorf("request command %v >= 0x80", c)
		}
		if seen[c] {
			t.Errorf("duplicate request command %v", c)
		}
		seen[c] = true
	}
}

func FuzzReadFrame(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 5, 0x04, 0, 0, 0, 1})
	f.Add(encodeSeed(Frame{Cmd: CmdPublish, ID: 9, Body: []byte("\x00\x01tpayload")}))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, in []byte) {
		const max = 1 << 16
		fr, err := ReadFrame(bytes.NewReader(in), max)
		if err != nil {
			return
		}
		// A frame that decodes must re-encode to exactly the bytes consumed.
		out, err := AppendFrame(nil, fr)
		if err != nil {
			t.Fatalf("re-encode: %v", err)
		}
		if !bytes.HasPrefix(in, out) {
			t.Fatalf("re-encoded frame %x is not a prefix of input %x", out, in)
		}
	})
}

func encodeSeed(f Frame) []byte {
	b, _ := AppendFrame(nil, f)
	return b
}
