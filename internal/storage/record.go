package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// Record is one stored message.
type Record struct {
	Topic       string // encoded in the journal only; topic segments live in a per-topic directory
	Gseq        uint64 // store-wide sequence number (becomes the Raft index in M3)
	Offset      uint64 // position within the topic, starting at 0
	Timestamp   int64  // ingest time, unix ns, non-decreasing across the store
	SourceTime  int64  // time at the source, unix ns; 0 = unset
	ContentType string
	Payload     []byte
}

// On-disk layout, big endian:
//
//	u32 length     bytes that follow the 12-byte prefix (gseq .. payload)
//	u32 length crc crc32c of the length field alone
//	u32 body crc   crc32c of everything after the prefix
//	u64 gseq
//	u64 offset
//	i64 timestamp
//	i64 source time
//	u16 content-type length, content type
//	[journal only] u16 topic length, topic
//	payload      rest of the record
//
// The separate length checksum is what tells a torn write from corruption: a
// torn tail has an intact header and a short body, while a damaged length
// field fails its own checksum instead of being mistaken for "the file ends
// here", which would silently discard every record after it.
const (
	recPrefix  = 12                // length + length crc + body crc
	recMinBody = 8 + 8 + 8 + 8 + 2 // fixed fields + content-type length
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrCorrupt means stored data is damaged in a way that is not a torn
	// tail from a crash. The store refuses to open rather than silently
	// dropping records.
	ErrCorrupt = errors.New("storage: corrupt data")
	// errTorn marks an incomplete final record (crash during a write). It is
	// handled by truncating the file and never surfaces to callers.
	errTorn = errors.New("storage: torn tail")
)

// CorruptError describes where corruption was found.
type CorruptError struct {
	Path   string
	Pos    int64
	Reason string
}

func (e *CorruptError) Error() string {
	return fmt.Sprintf("storage: corrupt data in %s at byte %d: %s", e.Path, e.Pos, e.Reason)
}
func (e *CorruptError) Is(target error) bool { return target == ErrCorrupt }

func (r *Record) encodedSize(withTopic bool) int {
	size := recPrefix + 8 + 8 + 8 + 8 + 2 + len(r.ContentType) + len(r.Payload)
	if withTopic {
		size += 2 + len(r.Topic)
	}
	return size
}

// appendRecord appends the encoding of r to dst.
func appendRecord(dst []byte, r *Record, withTopic bool) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, recPrefix)...) // filled in below
	dst = binary.BigEndian.AppendUint64(dst, r.Gseq)
	dst = binary.BigEndian.AppendUint64(dst, r.Offset)
	dst = binary.BigEndian.AppendUint64(dst, uint64(r.Timestamp))
	dst = binary.BigEndian.AppendUint64(dst, uint64(r.SourceTime))
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(r.ContentType)))
	dst = append(dst, r.ContentType...)
	if withTopic {
		dst = binary.BigEndian.AppendUint16(dst, uint16(len(r.Topic)))
		dst = append(dst, r.Topic...)
	}
	dst = append(dst, r.Payload...)
	binary.BigEndian.PutUint32(dst[start:], uint32(len(dst)-start-recPrefix))
	binary.BigEndian.PutUint32(dst[start+4:], crc32.Checksum(dst[start:start+4], castagnoli))
	binary.BigEndian.PutUint32(dst[start+8:], crc32.Checksum(dst[start+recPrefix:], castagnoli))
	return dst
}

// recordReader decodes consecutive records from a stream of known size.
type recordReader struct {
	path      string
	r         *bufio.Reader
	pos       int64 // offset of the next record in the file
	size      int64 // file size, used to tell torn tails from corruption
	withTopic bool
	maxRec    uint32
	buf       []byte
}

func newRecordReader(path string, r io.Reader, pos, size int64, withTopic bool, maxRec uint32) *recordReader {
	return &recordReader{path: path, r: bufio.NewReaderSize(r, 256<<10), pos: pos, size: size, withTopic: withTopic, maxRec: maxRec}
}

func (rr *recordReader) corrupt(reason string) error {
	return &CorruptError{Path: rr.path, Pos: rr.pos, Reason: reason}
}

// next returns the next record and the file position it started at.
// It returns io.EOF at a clean end, errTorn for an incomplete or zero-filled
// tail, and a *CorruptError for damage followed by more data.
func (rr *recordReader) next() (Record, int64, error) {
	var hdr [recPrefix]byte
	n, err := io.ReadFull(rr.r, hdr[:])
	if err == io.EOF && n == 0 {
		return Record{}, 0, io.EOF
	}
	if err != nil {
		return Record{}, 0, errTorn // header cut short by the end of the file
	}
	if hdr == [recPrefix]byte{} {
		return Record{}, 0, errTorn // zero-filled tail left by some filesystems after a crash
	}
	if crc32.Checksum(hdr[:4], castagnoli) != binary.BigEndian.Uint32(hdr[4:8]) {
		return Record{}, 0, rr.corrupt("record header checksum mismatch")
	}
	length := binary.BigEndian.Uint32(hdr[:4])
	bodyCRC := binary.BigEndian.Uint32(hdr[8:])
	if length < recMinBody || length > rr.maxRec {
		return Record{}, 0, rr.corrupt(fmt.Sprintf("implausible record length %d", length))
	}
	end := rr.pos + recPrefix + int64(length)
	if end > rr.size {
		return Record{}, 0, errTorn // intact header, body cut short
	}
	if cap(rr.buf) < int(length) {
		rr.buf = make([]byte, length)
	}
	rr.buf = rr.buf[:length]
	if _, err := io.ReadFull(rr.r, rr.buf); err != nil {
		return Record{}, 0, errTorn
	}
	if crc32.Checksum(rr.buf, castagnoli) != bodyCRC {
		if end == rr.size {
			return Record{}, 0, errTorn // partially flushed final record
		}
		return Record{}, 0, rr.corrupt("record checksum mismatch")
	}
	rec, ok := decodeBody(rr.buf, rr.withTopic)
	if !ok {
		return Record{}, 0, rr.corrupt("malformed record body")
	}
	start := rr.pos
	rr.pos = end
	return rec, start, nil
}

// decodeBody parses a checksummed record body. Strings and the payload are
// copied, so the result does not alias b.
func decodeBody(b []byte, withTopic bool) (Record, bool) {
	var r Record
	if len(b) < 8+8+8+8+2 {
		return r, false
	}
	r.Gseq = binary.BigEndian.Uint64(b)
	r.Offset = binary.BigEndian.Uint64(b[8:])
	r.Timestamp = int64(binary.BigEndian.Uint64(b[16:]))
	r.SourceTime = int64(binary.BigEndian.Uint64(b[24:]))
	ctLen := int(binary.BigEndian.Uint16(b[32:]))
	b = b[34:]
	if len(b) < ctLen {
		return r, false
	}
	r.ContentType = string(b[:ctLen])
	b = b[ctLen:]
	if withTopic {
		if len(b) < 2 {
			return r, false
		}
		tl := int(binary.BigEndian.Uint16(b))
		b = b[2:]
		if len(b) < tl {
			return r, false
		}
		r.Topic = string(b[:tl])
		b = b[tl:]
	}
	r.Payload = append([]byte(nil), b...)
	return r, true
}
