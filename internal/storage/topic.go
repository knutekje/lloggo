package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

var (
	// ErrOutOfRange means the requested offset is older than the oldest
	// retained record or beyond the end of the topic.
	ErrOutOfRange = errors.New("storage: offset out of range")
)

// fatalError wraps failures after which the store cannot know what is on
// disk (a failed fsync or an unrecoverable partial write). The store stops
// accepting writes and must be restarted so recovery can re-verify the files.
type fatalError struct{ err error }

func (e *fatalError) Error() string { return "storage: fatal: " + e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// topicLog is one topic: sealed segments, one active segment, and the
// committed-but-not-yet-written tail (pending).
type topicLog struct {
	s    *Store
	name string
	dir  string

	mu       sync.RWMutex
	segs     []*segment
	pending  []Record // committed (durable in the journal), offsets contiguous from written
	written  uint64   // offset after the last record written to a segment file
	next     uint64   // offset after the last committed record
	lastGseq uint64
	bytes    int64 // sum of segment sizes
	created  bool  // directory and name file exist on disk
	dirDirty bool  // directory entries changed since the last directory fsync
	changed  chan struct{}

	assigned uint64 // owned by the committer goroutine: next offset to hand out
}

func (tl *topicLog) first() uint64 {
	if len(tl.segs) > 0 {
		return tl.segs[0].base
	}
	return tl.written
}

// commit makes a journaled record visible to readers and wakes waiters.
func (tl *topicLog) commit(rec Record) {
	tl.mu.Lock()
	tl.pending = append(tl.pending, rec)
	tl.next = rec.Offset + 1
	tl.lastGseq = rec.Gseq
	ch := tl.changed
	tl.changed = nil
	tl.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

// waitChan returns a channel that is closed once the topic holds data at or
// beyond offset next (i.e. a read from next would return something).
func (tl *topicLog) waitChan(next uint64) <-chan struct{} {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	if tl.next > next {
		return closedChan
	}
	if tl.changed == nil {
		tl.changed = make(chan struct{})
	}
	return tl.changed
}

var closedChan = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

func fileSize(fsys FS, path string) (int64, error) {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

// openTopic recovers a topic from its directory.
func (s *Store) openTopic(dir string) (*topicLog, error) {
	nameFile := filepath.Join(dir, "name")
	f, err := s.fs.OpenFile(nameFile, os.O_RDONLY, 0)
	if err != nil {
		return nil, nil // directory without a durable name: nothing was ever acknowledged from it
	}
	nameBytes, err := io.ReadAll(f)
	f.Close()
	if err != nil || len(nameBytes) == 0 {
		return nil, nil
	}
	name := string(nameBytes)
	if want := s.topicDir(name); want != dir {
		return nil, &CorruptError{Path: nameFile, Reason: fmt.Sprintf("topic %q does not belong in this directory (expected %s)", name, want)}
	}
	tl := &topicLog{s: s, name: name, dir: dir, created: true}

	bases, err := listSegments(s.fs, dir)
	if err != nil {
		return nil, err
	}
	for i, base := range bases {
		path := filepath.Join(dir, segName(base))
		last := i == len(bases)-1
		size, err := fileSize(s.fs, path)
		if err != nil {
			return nil, err
		}
		var seg *segment
		if !last {
			var ok bool
			if seg, ok = loadIndex(s.fs, path, base, size); !ok {
				var torn bool
				seg, torn, _, err = scanSegment(s.fs, path, base, &s.opts)
				if err != nil {
					return nil, err
				}
				if torn || seg.size != size {
					return nil, &CorruptError{Path: path, Pos: seg.size, Reason: "damaged data in a sealed segment"}
				}
				seg.sealed = true
				if writeIndex(s.fs, seg) == nil {
					tl.dirDirty = true
				}
			}
		} else {
			var torn bool
			seg, torn, _, err = scanSegment(s.fs, path, base, &s.opts)
			if err != nil {
				return nil, err
			}
			if torn || seg.size != size {
				if err := truncateFile(s.fs, path, seg.size); err != nil {
					return nil, err
				}
			}
			if seg.count == 0 { // nothing valid: drop the empty file, it is recreated on demand
				if err := s.fs.Remove(path); err != nil {
					return nil, err
				}
				tl.dirDirty = true
				break
			}
		}
		if n := len(tl.segs); n > 0 && tl.segs[n-1].next() != seg.base {
			return nil, &CorruptError{Path: path, Reason: fmt.Sprintf("segment starts at offset %d but the previous one ends at %d", seg.base, tl.segs[n-1].next())}
		}
		tl.segs = append(tl.segs, seg)
		tl.bytes += seg.size
		tl.lastGseq = seg.lastGseq
	}
	if n := len(tl.segs); n > 0 {
		tl.written = tl.segs[n-1].next()
	}
	tl.next, tl.assigned = tl.written, tl.written
	return tl, nil
}

func truncateFile(fsys FS, path string, size int64) error {
	f, err := fsys.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Sync()
}

// create makes the topic's directory and name file durable.
func (tl *topicLog) create() error {
	fsys := tl.s.fs
	if err := fsys.MkdirAll(tl.dir, 0o755); err != nil {
		return err
	}
	f, err := fsys.OpenFile(filepath.Join(tl.dir, "name"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write([]byte(tl.name)); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return &fatalError{err}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsys.SyncDir(tl.dir); err != nil {
		return &fatalError{err}
	}
	if err := fsys.SyncDir(filepath.Dir(tl.dir)); err != nil {
		return &fatalError{err}
	}
	tl.created = true
	return nil
}

func (tl *topicLog) activeSeg() *segment {
	if n := len(tl.segs); n > 0 {
		return tl.segs[n-1]
	}
	return nil
}

// seal makes the active segment immutable: fsync, persist its index, close.
func (tl *topicLog) seal(seg *segment) error {
	if seg.f != nil {
		if seg.dirty {
			if err := seg.f.Sync(); err != nil {
				return &fatalError{err}
			}
			seg.dirty = false
		}
		seg.f.Close()
		seg.f = nil
	}
	seg.sealed = true
	if err := writeIndex(tl.s.fs, seg); err != nil {
		tl.s.stats.indexErrors.Add(1) // not fatal: the index is rebuilt by scanning
	} else {
		tl.dirDirty = true
	}
	return nil
}

// flushPending writes committed records to segment files (no fsync; the
// journal already holds them durably until the next checkpoint).
func (tl *topicLog) flushPending() error {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	if len(tl.pending) == 0 {
		return nil
	}
	s := tl.s
	if !tl.created {
		if err := tl.create(); err != nil {
			return err
		}
	}
	var buf []byte
	var sizes []int
	for len(tl.pending) > 0 {
		seg := tl.activeSeg()
		if seg == nil || seg.sealed || seg.size >= s.opts.SegmentSize {
			if seg != nil && !seg.sealed {
				if err := tl.seal(seg); err != nil {
					return err
				}
			}
			seg = &segment{base: tl.written, path: filepath.Join(tl.dir, segName(tl.written))}
			tl.segs = append(tl.segs, seg)
			tl.dirDirty = true
		}
		if seg.f == nil {
			f, err := s.fs.OpenFile(seg.path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
			if err != nil {
				if seg.count == 0 {
					tl.segs = tl.segs[:len(tl.segs)-1]
				}
				return err
			}
			seg.f = f
		}

		buf, sizes = buf[:0], sizes[:0]
		k := 0
		for k < len(tl.pending) && (k == 0 || seg.size+int64(len(buf)) < s.opts.SegmentSize) {
			before := len(buf)
			buf = appendRecord(buf, &tl.pending[k], false)
			sizes = append(sizes, len(buf)-before)
			k++
		}
		if _, err := seg.f.Write(buf); err != nil {
			if terr := seg.f.Truncate(seg.size); terr != nil {
				return &fatalError{fmt.Errorf("write failed (%v) and rollback failed: %w", err, terr)}
			}
			return err
		}
		pos := seg.size
		var freed int64
		for i := 0; i < k; i++ {
			freed += int64(tl.pending[i].encodedSize(false))
			seg.noteRecord(&tl.pending[i], pos, sizes[i], s.opts.IndexInterval)
			pos += int64(sizes[i])
		}
		seg.dirty = true
		tl.written += uint64(k)
		tl.bytes += int64(len(buf))
		tl.pending = tl.pending[k:]
		s.pendingBytes.Add(-freed)
		s.diskBytes.Add(int64(len(buf)))
		s.stats.flushedRecords.Add(uint64(k))
	}
	tl.pending = nil
	return nil
}

// syncDirty fsyncs the active segment and directory if they changed. Only the
// flusher goroutine calls it, so the file cannot be closed underneath it; the
// topic lock is released during the fsync so commits are not stalled.
func (tl *topicLog) syncDirty() error {
	tl.mu.Lock()
	var f File
	if seg := tl.activeSeg(); seg != nil && seg.dirty && seg.f != nil {
		f = seg.f
		seg.dirty = false
	}
	syncDir := tl.dirDirty
	tl.dirDirty = false
	tl.mu.Unlock()
	if f != nil {
		if err := f.Sync(); err != nil {
			return &fatalError{err}
		}
		tl.s.stats.topicFsyncs.Add(1)
	}
	if syncDir {
		if err := tl.s.fs.SyncDir(tl.dir); err != nil {
			return &fatalError{err}
		}
	}
	return nil
}

// oldestPendingGseq returns the gseq of the oldest unwritten record, if any.
func (tl *topicLog) oldestPendingGseq() (uint64, bool) {
	tl.mu.RLock()
	defer tl.mu.RUnlock()
	if len(tl.pending) == 0 {
		return 0, false
	}
	return tl.pending[0].Gseq, true
}

// read returns up to maxRecs records from offset from.
func (tl *topicLog) read(from uint64, maxRecs, maxBytes int) ([]Record, error) {
	tl.mu.RLock()
	defer tl.mu.RUnlock()
	if from < tl.first() || from > tl.next {
		return nil, ErrOutOfRange
	}
	var out []Record
	bytes := 0
	for from < tl.written && len(out) < maxRecs && (len(out) == 0 || bytes < maxBytes) {
		i := sort.Search(len(tl.segs), func(i int) bool { return tl.segs[i].base > from }) - 1
		recs, err := tl.segs[i].readFrom(tl.s.fs, from, maxRecs-len(out), maxBytes-bytes, &tl.s.opts)
		if err != nil {
			return out, err
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			bytes += len(r.Payload)
		}
		out = append(out, recs...)
		from = recs[len(recs)-1].Offset + 1
	}
	if from >= tl.written && from < tl.next {
		for _, r := range tl.pending[from-tl.written:] {
			if len(out) >= maxRecs || (len(out) > 0 && bytes+len(r.Payload) > maxBytes) {
				break
			}
			bytes += len(r.Payload)
			out = append(out, r)
		}
	}
	return out, nil
}

// offsetForTime returns the offset of the first record ingested at or after
// ts, or the topic's end if there is none.
func (tl *topicLog) offsetForTime(ts int64) (uint64, error) {
	tl.mu.RLock()
	defer tl.mu.RUnlock()
	for _, seg := range tl.segs {
		if seg.count == 0 || seg.lastTs < ts {
			continue
		}
		off, ok, err := seg.firstOffsetAtOrAfter(tl.s.fs, ts, &tl.s.opts)
		if err != nil {
			return 0, err
		}
		if ok {
			return off, nil
		}
	}
	for _, r := range tl.pending {
		if r.Timestamp >= ts {
			return r.Offset, nil
		}
	}
	return tl.next, nil
}

// applyRetention deletes whole old segments (never the active one).
func (tl *topicLog) applyRetention(cutoffTs int64, maxBytes int64) int {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	removed := 0
	for len(tl.segs) > 1 {
		seg := tl.segs[0]
		tooOld := cutoffTs > 0 && seg.lastTs < cutoffTs
		tooBig := maxBytes > 0 && tl.bytes > maxBytes
		if !tooOld && !tooBig {
			break
		}
		if err := tl.s.fs.Remove(seg.path); err != nil {
			break
		}
		tl.s.fs.Remove(seg.idxPath()) // may not exist
		tl.segs = tl.segs[1:]
		tl.bytes -= seg.size
		tl.s.diskBytes.Add(-seg.size)
		tl.dirDirty = true
		removed++
	}
	return removed
}
