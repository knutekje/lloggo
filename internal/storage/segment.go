package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
)

// idxEntry is one sparse index point: the record at Offset starts at byte
// Pos in the segment and was ingested at Ts.
type idxEntry struct {
	Offset uint64
	Ts     int64
	Pos    int64
}

// segment is one file of a topic's log, named by the offset of its first
// record. All segments but the last are sealed (immutable, index persisted).
type segment struct {
	base       uint64
	path       string
	size       int64  // valid bytes
	count      uint64 // records
	firstTs    int64
	lastTs     int64
	lastGseq   uint64
	idx        []idxEntry
	lastIdxPos int64
	sealed     bool
	f          File // open for append while active
	dirty      bool // written since the last fsync
}

func (s *segment) next() uint64 { return s.base + s.count }

func (s *segment) idxPath() string { return s.path[:len(s.path)-len(".log")] + ".idx" }

func segName(base uint64) string { return fmt.Sprintf("%020d.log", base) }

// noteRecord updates in-memory metadata for a record of encoded length n
// starting at pos, adding a sparse index entry when due.
func (s *segment) noteRecord(r *Record, pos int64, n int, interval int) {
	if s.count == 0 {
		s.firstTs = r.Timestamp
	}
	if s.count == 0 || pos-s.lastIdxPos >= int64(interval) {
		s.idx = append(s.idx, idxEntry{Offset: r.Offset, Ts: r.Timestamp, Pos: pos})
		s.lastIdxPos = pos
	}
	s.lastTs = r.Timestamp
	s.lastGseq = r.Gseq
	s.count++
	s.size = pos + int64(n)
}

// scanSegment reads a segment file front to back, verifying every record.
// It returns the segment metadata for the valid prefix and whether a torn
// tail follows it. Damage that is not a torn tail is a *CorruptError.
func scanSegment(fsys FS, path string, base uint64, o *Options) (seg *segment, torn bool, fileSize int64, err error) {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, false, 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, false, 0, err
	}
	fileSize = st.Size()
	seg = &segment{path: path, base: base}
	rr := newRecordReader(path, f, 0, fileSize, false, o.MaxRecordBytes)
	for {
		rec, pos, err := rr.next()
		if err == io.EOF {
			return seg, false, fileSize, nil
		}
		if errors.Is(err, errTorn) {
			return seg, true, fileSize, nil
		}
		if err != nil {
			return nil, false, fileSize, err
		}
		if rec.Offset != seg.next() {
			return nil, false, fileSize, &CorruptError{Path: path, Pos: pos, Reason: fmt.Sprintf("offset %d where %d was expected", rec.Offset, seg.next())}
		}
		if seg.count > 0 && rec.Gseq <= seg.lastGseq {
			return nil, false, fileSize, &CorruptError{Path: path, Pos: pos, Reason: "sequence number did not increase"}
		}
		seg.noteRecord(&rec, pos, int(rr.pos-pos), o.IndexInterval)
	}
}

const idxMagic = "LLIX0001"

// writeIndex persists a sealed segment's sparse index (tmp file + rename).
func writeIndex(fsys FS, seg *segment) error {
	buf := make([]byte, 0, 64+len(seg.idx)*24)
	buf = append(buf, idxMagic...)
	buf = binary.BigEndian.AppendUint64(buf, seg.base)
	buf = binary.BigEndian.AppendUint64(buf, seg.count)
	buf = binary.BigEndian.AppendUint64(buf, uint64(seg.size))
	buf = binary.BigEndian.AppendUint64(buf, uint64(seg.firstTs))
	buf = binary.BigEndian.AppendUint64(buf, uint64(seg.lastTs))
	buf = binary.BigEndian.AppendUint64(buf, seg.lastGseq)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(seg.idx)))
	for _, e := range seg.idx {
		buf = binary.BigEndian.AppendUint64(buf, e.Offset)
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.Ts))
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.Pos))
	}
	buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, castagnoli))

	tmp := seg.idxPath() + ".tmp"
	f, err := fsys.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return fsys.Rename(tmp, seg.idxPath())
}

// loadIndex restores a sealed segment from its index file. It returns false
// if the index is missing, damaged or stale, in which case the caller scans.
func loadIndex(fsys FS, path string, base uint64, logSize int64) (*segment, bool) {
	idxPath := path[:len(path)-len(".log")] + ".idx"
	f, err := fsys.OpenFile(idxPath, os.O_RDONLY, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	const fixed = len(idxMagic) + 6*8 + 4
	if err != nil || len(b) < fixed+4 || string(b[:len(idxMagic)]) != idxMagic {
		return nil, false
	}
	body, sum := b[:len(b)-4], binary.BigEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, false
	}
	p := body[len(idxMagic):]
	seg := &segment{path: path, sealed: true}
	seg.base = binary.BigEndian.Uint64(p)
	seg.count = binary.BigEndian.Uint64(p[8:])
	seg.size = int64(binary.BigEndian.Uint64(p[16:]))
	seg.firstTs = int64(binary.BigEndian.Uint64(p[24:]))
	seg.lastTs = int64(binary.BigEndian.Uint64(p[32:]))
	seg.lastGseq = binary.BigEndian.Uint64(p[40:])
	n := int(binary.BigEndian.Uint32(p[48:]))
	p = p[52:]
	if seg.base != base || seg.size != logSize || seg.count == 0 || len(p) != n*24 {
		return nil, false
	}
	seg.idx = make([]idxEntry, n)
	for i := range seg.idx {
		seg.idx[i] = idxEntry{
			Offset: binary.BigEndian.Uint64(p),
			Ts:     int64(binary.BigEndian.Uint64(p[8:])),
			Pos:    int64(binary.BigEndian.Uint64(p[16:])),
		}
		p = p[24:]
	}
	return seg, true
}

// seekPos returns the byte position of the nearest indexed record at or
// before the given offset.
func (s *segment) seekPos(offset uint64) int64 {
	i := sort.Search(len(s.idx), func(i int) bool { return s.idx[i].Offset > offset }) - 1
	if i < 0 {
		return 0
	}
	return s.idx[i].Pos
}

// seekPosForTime returns the position of the last indexed record whose
// timestamp is strictly below ts (or 0), from where a forward scan finds the
// first record at or after ts.
func (s *segment) seekPosForTime(ts int64) int64 {
	i := sort.Search(len(s.idx), func(i int) bool { return s.idx[i].Ts >= ts }) - 1
	if i < 0 {
		return 0
	}
	return s.idx[i].Pos
}

// withFile runs fn with a readable handle, using the open append handle when
// there is one and a temporary descriptor otherwise.
func (s *segment) withFile(fsys FS, fn func(File) error) error {
	if s.f != nil {
		return fn(s.f)
	}
	f, err := fsys.OpenFile(s.path, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	return fn(f)
}

// readFrom returns up to maxRecs records starting at offset, stopping once
// maxBytes of payload have been collected (at least one record is returned).
func (s *segment) readFrom(fsys FS, offset uint64, maxRecs, maxBytes int, o *Options) ([]Record, error) {
	var out []Record
	err := s.withFile(fsys, func(f File) error {
		pos := s.seekPos(offset)
		rr := newRecordReader(s.path, io.NewSectionReader(f, pos, s.size-pos), pos, s.size, false, o.MaxRecordBytes)
		bytes := 0
		for len(out) < maxRecs {
			rec, _, err := rr.next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				if errors.Is(err, errTorn) {
					return &CorruptError{Path: s.path, Pos: rr.pos, Reason: "unexpected end of data in a committed region"}
				}
				return err
			}
			if rec.Offset < offset {
				continue
			}
			if len(out) > 0 && bytes+len(rec.Payload) > maxBytes {
				return nil
			}
			bytes += len(rec.Payload)
			out = append(out, rec)
		}
		return nil
	})
	return out, err
}

// firstOffsetAtOrAfter finds the first record in the segment with a
// timestamp >= ts. ok is false if every record is older.
func (s *segment) firstOffsetAtOrAfter(fsys FS, ts int64, o *Options) (offset uint64, ok bool, err error) {
	err = s.withFile(fsys, func(f File) error {
		pos := s.seekPosForTime(ts)
		rr := newRecordReader(s.path, bufio.NewReader(io.NewSectionReader(f, pos, s.size-pos)), pos, s.size, false, o.MaxRecordBytes)
		for {
			rec, _, err := rr.next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if rec.Timestamp >= ts {
				offset, ok = rec.Offset, true
				return nil
			}
		}
	})
	return
}

func listSegments(fsys FS, dir string) (bases []uint64, err error) {
	ents, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		var base uint64
		if filepath.Ext(e.Name()) == ".log" {
			if _, err := fmt.Sscanf(e.Name(), "%020d.log", &base); err == nil && e.Name() == segName(base) {
				bases = append(bases, base)
			}
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}
