package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"reflect"
	"testing"
)

func sampleRecords() []Record {
	return []Record{
		{Topic: "a", Gseq: 1, Offset: 0, Timestamp: 100, Payload: []byte("hello")},
		{Topic: "b/c", Gseq: 2, Offset: 0, Timestamp: 101, SourceTime: 55, ContentType: "application/json", Payload: []byte(`{"v":1}`)},
		{Topic: "a", Gseq: 3, Offset: 1, Timestamp: 102, Payload: nil},
		{Topic: "ünï", Gseq: 4, Offset: 0, Timestamp: 103, Payload: bytes.Repeat([]byte{0, 0xff}, 500)},
	}
}

func encodeAll(recs []Record, withTopic bool) []byte {
	var b []byte
	for i := range recs {
		b = appendRecord(b, &recs[i], withTopic)
	}
	return b
}

func readAll(b []byte, withTopic bool) ([]Record, error) {
	rr := newRecordReader("test", bytes.NewReader(b), 0, int64(len(b)), withTopic, 1<<20)
	var out []Record
	for {
		r, _, err := rr.next()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
}

func eqRec(a, b Record, withTopic bool) bool {
	if !withTopic {
		a.Topic, b.Topic = "", ""
	}
	if len(a.Payload) == 0 && len(b.Payload) == 0 {
		a.Payload, b.Payload = nil, nil
	}
	return reflect.DeepEqual(a, b)
}

func TestRecordRoundTrip(t *testing.T) {
	for _, withTopic := range []bool{true, false} {
		in := sampleRecords()
		got, err := readAll(encodeAll(in, withTopic), withTopic)
		if err != nil || len(got) != len(in) {
			t.Fatalf("withTopic=%v: %v (%d records)", withTopic, err, len(got))
		}
		for i := range in {
			if !eqRec(in[i], got[i], withTopic) {
				t.Errorf("record %d: got %+v want %+v", i, got[i], in[i])
			}
		}
	}
}

func TestEncodedSizeMatchesEncoding(t *testing.T) {
	for _, r := range sampleRecords() {
		r := r
		for _, wt := range []bool{true, false} {
			if got, want := len(appendRecord(nil, &r, wt)), r.encodedSize(wt); got != want {
				t.Errorf("withTopic=%v: encodedSize %d, actual %d", wt, want, got)
			}
		}
	}
}

// Cutting the stream at any byte must yield exactly the records that are
// fully present, then a torn tail, never an error or a bogus record.
func TestTornTailAtEveryByte(t *testing.T) {
	recs := sampleRecords()
	full := encodeAll(recs, true)
	var ends []int
	n := 0
	for i := range recs {
		n += recs[i].encodedSize(true)
		ends = append(ends, n)
	}
	for cut := 0; cut <= len(full); cut++ {
		got, err := readAll(full[:cut], true)
		want := 0
		for _, e := range ends {
			if e <= cut {
				want++
			}
		}
		if len(got) != want {
			t.Fatalf("cut %d: got %d records, want %d", cut, len(got), want)
		}
		clean := cut == 0 || (want > 0 && cut == ends[want-1])
		if clean && err != nil {
			t.Fatalf("cut %d on a boundary: %v", cut, err)
		}
		if !clean && !errors.Is(err, errTorn) {
			t.Fatalf("cut %d mid-record: want torn tail, got %v", cut, err)
		}
	}
}

func TestZeroFilledTailIsTorn(t *testing.T) {
	b := append(encodeAll(sampleRecords()[:2], true), make([]byte, 100)...)
	got, err := readAll(b, true)
	if len(got) != 2 || !errors.Is(err, errTorn) {
		t.Fatalf("%d records, err %v", len(got), err)
	}
}

func TestCorruptionInTheMiddleIsReported(t *testing.T) {
	recs := sampleRecords()
	full := encodeAll(recs, true)
	for flip := 0; flip < recs[0].encodedSize(true); flip++ {
		b := append([]byte(nil), full...)
		b[flip] ^= 0x40
		_, err := readAll(b, true)
		if err == nil {
			t.Fatalf("flip at %d went unnoticed", flip)
		}
		if errors.Is(err, errTorn) {
			t.Fatalf("flip at %d inside the first of several records was treated as a torn tail: data after it would be dropped silently", flip)
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flip at %d: %v", flip, err)
		}
	}
}

func TestCorruptLastRecordIsTreatedAsTorn(t *testing.T) {
	recs := sampleRecords()
	b := encodeAll(recs, true)
	b[len(b)-1] ^= 0xff // last payload byte
	got, err := readAll(b, true)
	if len(got) != len(recs)-1 || !errors.Is(err, errTorn) {
		t.Fatalf("%d records, err %v", len(got), err)
	}
}

func TestImplausibleLengthIsCorruption(t *testing.T) {
	b := encodeAll(sampleRecords()[:1], true)
	// A length that does not match its header checksum is corruption.
	copy(b, []byte{0xff, 0xff, 0xff, 0xff})
	if _, err := readAll(b, true); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v", err)
	}
	// A length with a valid header checksum but an absurd value is corruption too.
	for _, bad := range []uint32{3, 1 << 30} {
		var hdr [8]byte
		binary.BigEndian.PutUint32(hdr[:4], bad)
		binary.BigEndian.PutUint32(hdr[4:], crc32.Checksum(hdr[:4], castagnoli))
		c := append(append([]byte(nil), hdr[:]...), b[8:]...)
		if _, err := readAll(c, true); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("length %d: %v", bad, err)
		}
	}
}

func FuzzRecordReader(f *testing.F) {
	f.Add(encodeAll(sampleRecords(), true), true)
	f.Add(encodeAll(sampleRecords(), false), false)
	f.Add([]byte{}, true)
	f.Add(make([]byte, 64), false)
	f.Fuzz(func(t *testing.T, b []byte, withTopic bool) {
		rr := newRecordReader("fuzz", bytes.NewReader(b), 0, int64(len(b)), withTopic, 1<<16)
		var re []byte
		for {
			r, _, err := rr.next()
			if err != nil {
				break
			}
			re = appendRecord(re, &r, withTopic)
		}
		// Everything accepted must re-encode to exactly the bytes consumed.
		if !bytes.HasPrefix(b, re) {
			t.Fatalf("accepted records do not re-encode to the input prefix")
		}
	})
}
