// Package storage is lloggo's durable log engine.
//
// Architecture (see also the plan, "M2 architecture"):
//
//   - A shared journal (write-ahead log) receives every record of every topic.
//     The committer goroutine batches concurrent appends (group commit),
//     writes them with one Write and makes them durable with one fsync, then
//     acknowledges all of them. A record is acknowledged only after that fsync.
//   - Each topic keeps its own segment files, which hold the same records laid
//     out for reading by offset or time. A background flusher moves committed
//     records from memory into those files; a periodic checkpoint fsyncs them
//     and lets the journal be trimmed.
//   - Recovery verifies every file, truncates torn tails, and replays journal
//     records that are newer than what a topic holds. Corruption that is not a
//     torn tail makes Open fail loudly instead of dropping data.
//   - A failed fsync or an unrecoverable write error is fatal: the store stops
//     accepting writes and must be restarted so recovery re-verifies the disk.
//
// The journal's global sequence number (gseq) is designed to become the Raft
// log index in a replicated deployment.
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrClosed         = errors.New("storage: closed")
	ErrStoreFailed    = errors.New("storage: store failed, restart required")
	ErrBackpressure   = errors.New("storage: too much unflushed data, try again later")
	ErrInvalidTopic   = errors.New("storage: invalid topic name")
	ErrRecordTooLarge = errors.New("storage: record too large")
)

// MaxTopicLen bounds topic names.
const MaxTopicLen = 255

// Options configure a Store. Zero values select the documented defaults.
type Options struct {
	FS  FS     // default OSFS
	Dir string // required

	SegmentSize   int64 // roll topic segments at this size (default 8 MiB)
	IndexInterval int   // bytes between sparse index entries (default 4096)

	JournalSegmentSize int64 // roll journal files at this size (default 32 MiB)
	MaxJournalBytes    int64 // force a checkpoint above this journal size (default 256 MiB)

	CommitWindow       time.Duration // how long the committer waits to gather a batch (default 5ms; negative = none)
	MaxBatch           int           // records per batch (default 4096)
	FlushInterval      time.Duration // move committed records into segment files (default 5s)
	CheckpointInterval time.Duration // fsync segment files and trim the journal (default 30s)

	RetentionAge   time.Duration // delete segments older than this; 0 keeps forever
	RetentionBytes int64         // per-topic size cap; 0 = unlimited

	MaxPendingBytes int64  // refuse appends beyond this much unflushed data (default 64 MiB)
	MaxRecordBytes  uint32 // largest accepted record (default 16 MiB)

	Clock  func() time.Time // default time.Now
	Logger *slog.Logger     // default: discard
}

func (o Options) withDefaults() Options {
	if o.FS == nil {
		o.FS = OSFS{}
	}
	if o.SegmentSize <= 0 {
		o.SegmentSize = 8 << 20
	}
	if o.IndexInterval <= 0 {
		o.IndexInterval = 4096
	}
	if o.JournalSegmentSize <= 0 {
		o.JournalSegmentSize = 32 << 20
	}
	if o.MaxJournalBytes <= 0 {
		o.MaxJournalBytes = 256 << 20
	}
	if o.CommitWindow < 0 {
		o.CommitWindow = 0
	} else if o.CommitWindow == 0 {
		o.CommitWindow = 5 * time.Millisecond
	}
	if o.MaxBatch <= 0 {
		o.MaxBatch = 4096
	}
	if o.FlushInterval <= 0 {
		o.FlushInterval = 5 * time.Second
	}
	if o.CheckpointInterval <= 0 {
		o.CheckpointInterval = 30 * time.Second
	}
	if o.MaxPendingBytes <= 0 {
		o.MaxPendingBytes = 64 << 20
	}
	if o.MaxRecordBytes == 0 {
		o.MaxRecordBytes = 16 << 20
	}
	if o.Clock == nil {
		o.Clock = time.Now
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	return o
}

// FsyncBounds are the upper bounds (seconds) of the journal fsync histogram.
var FsyncBounds = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5}

type counters struct {
	appends, appendBytes, batches         atomic.Uint64
	journalFsyncs, journalFsyncNanos      atomic.Uint64
	fsyncBuckets                          [13]atomic.Uint64 // len(FsyncBounds)+1, non-cumulative
	topicFsyncs, flushedRecords           atomic.Uint64
	flushErrors, checkpoints, indexErrors atomic.Uint64
}

// Stats is a point-in-time snapshot for metrics.
type Stats struct {
	Topics                                int
	Appends, AppendBytes, Batches         uint64
	JournalFsyncs                         uint64
	FsyncSeconds                          float64
	FsyncBuckets                          []uint64 // cumulative, aligned with FsyncBounds
	TopicFsyncs, FlushedRecords           uint64
	FlushErrors, Checkpoints, IndexErrors uint64
	PendingBytes, DiskBytes, JournalBytes int64
	Failed                                bool
}

type appendReq struct {
	topic string
	rec   Record
	done  chan appendRes
}

type appendRes struct {
	res AppendResult
	err error
}

// AppendResult describes a durably stored record.
type AppendResult struct {
	Offset    uint64
	Timestamp int64
	Gseq      uint64
}

// Store is safe for concurrent use.
type Store struct {
	opts      Options
	fs        FS
	topicsDir string
	jdir      string

	mu     sync.RWMutex
	topics map[string]*topicLog

	reqCh         chan *appendReq
	quit          chan struct{}
	committerDone chan struct{}
	flusherDone   chan struct{}
	closeOnce     sync.Once
	closeErr      error
	flushMu       sync.Mutex // serialises flush/checkpoint/retention/close

	// owned by the committer goroutine
	nextGseq uint64
	lastTs   int64
	jw       *journal

	committed    atomic.Uint64
	failure      atomic.Pointer[error]
	pendingBytes atomic.Int64
	diskBytes    atomic.Int64
	stats        counters
}

// Open recovers the store in o.Dir (creating it if needed) and starts its
// background goroutines.
func Open(o Options) (*Store, error) {
	if o.Dir == "" {
		return nil, errors.New("storage: Dir is required")
	}
	o = o.withDefaults()
	s := &Store{
		opts: o, fs: o.FS,
		topicsDir: filepath.Join(o.Dir, "topics"),
		jdir:      filepath.Join(o.Dir, "journal"),
		topics:    map[string]*topicLog{},
		reqCh:     make(chan *appendReq, 4096),
		quit:      make(chan struct{}), committerDone: make(chan struct{}), flusherDone: make(chan struct{}),
	}
	for _, d := range []string{o.Dir, s.topicsDir, s.jdir} {
		if err := s.fs.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}

	ents, err := s.fs.ReadDir(s.topicsDir)
	if err != nil {
		return nil, err
	}
	var maxGseq uint64
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		tl, err := s.openTopic(filepath.Join(s.topicsDir, e.Name()))
		if err != nil {
			return nil, fmt.Errorf("topic dir %s: %w", e.Name(), err)
		}
		if tl == nil {
			continue
		}
		s.topics[tl.name] = tl
		s.diskBytes.Add(tl.bytes)
		if tl.lastGseq > maxGseq {
			maxGseq = tl.lastGseq
		}
		if n := len(tl.segs); n > 0 && tl.segs[n-1].lastTs > s.lastTs {
			s.lastTs = tl.segs[n-1].lastTs
		}
	}

	jfiles, lastJ, err := replayJournal(s.fs, s.jdir, &s.opts, func(rec Record) error {
		tl := s.getOrCreate(rec.Topic)
		if rec.Gseq <= tl.lastGseq {
			return nil // already in the topic's segments
		}
		if rec.Offset != tl.next {
			return &CorruptError{Path: s.jdir, Reason: fmt.Sprintf("journal record for %q has offset %d but the topic ends at %d", rec.Topic, rec.Offset, tl.next)}
		}
		tl.commit(rec)
		s.pendingBytes.Add(int64(rec.encodedSize(false)))
		if rec.Timestamp > s.lastTs {
			s.lastTs = rec.Timestamp
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("journal recovery: %w", err)
	}
	if lastJ > maxGseq {
		maxGseq = lastJ
	}
	for _, tl := range s.topics {
		tl.assigned = tl.next
	}
	s.nextGseq = maxGseq + 1
	s.committed.Store(maxGseq)

	// Make the recovered state durable in topic files, then the old journal
	// can go; the new journal starts empty.
	old := &journal{fs: s.fs, dir: s.jdir, files: jfiles}
	if err := s.syncEverything(); err != nil {
		return nil, fmt.Errorf("post-recovery sync: %w", err)
	}
	old.dropAll()
	s.jw = &journal{fs: s.fs, dir: s.jdir, segSize: o.JournalSegmentSize}

	go s.committer()
	go s.flusher()
	return s, nil
}

func (s *Store) topicDir(name string) string {
	sum := sha256.Sum256([]byte(name))
	return filepath.Join(s.topicsDir, hex.EncodeToString(sum[:16]))
}

func (s *Store) lookup(name string) *topicLog {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.topics[name]
}

func (s *Store) getOrCreate(name string) *topicLog {
	if tl := s.lookup(name); tl != nil {
		return tl
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if tl, ok := s.topics[name]; ok {
		return tl
	}
	tl := &topicLog{s: s, name: name, dir: s.topicDir(name)}
	s.topics[name] = tl
	return tl
}

func (s *Store) snapshotTopics() []*topicLog {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*topicLog, 0, len(s.topics))
	for _, tl := range s.topics {
		out = append(out, tl)
	}
	return out
}

func (s *Store) fail(err error) {
	var fe *fatalError
	if !errors.As(err, &fe) {
		err = &fatalError{err}
	}
	if s.failure.CompareAndSwap(nil, &err) {
		s.opts.Logger.Error("storage failed; refusing writes until restart", "err", err)
	}
}

func (s *Store) failed() error {
	if p := s.failure.Load(); p != nil {
		return fmt.Errorf("%w: %v", ErrStoreFailed, *p)
	}
	return nil
}

// Append durably stores one record and returns where it landed. It returns
// only after the record's journal batch has been fsynced. rec.ContentType,
// SourceTime and Payload are used; the store takes ownership of Payload.
func (s *Store) Append(ctx context.Context, topic string, rec Record) (AppendResult, error) {
	if topic == "" || len(topic) > MaxTopicLen {
		return AppendResult{}, ErrInvalidTopic
	}
	if len(rec.ContentType) > 1<<16-1 || uint32(rec.encodedSize(true)-recPrefix) > s.opts.MaxRecordBytes {
		return AppendResult{}, ErrRecordTooLarge
	}
	if err := s.failed(); err != nil {
		return AppendResult{}, err
	}
	rq := &appendReq{topic: topic, rec: rec, done: make(chan appendRes, 1)}
	select {
	case s.reqCh <- rq:
	case <-s.quit:
		return AppendResult{}, ErrClosed
	case <-ctx.Done():
		return AppendResult{}, ctx.Err()
	}
	select {
	case r := <-rq.done:
		return r.res, r.err
	case <-s.committerDone:
		select {
		case r := <-rq.done:
			return r.res, r.err
		default:
			return AppendResult{}, ErrClosed
		}
	}
}

func (s *Store) committer() {
	defer close(s.committerDone)
	batch := make([]*appendReq, 0, 256)
	for {
		select {
		case rq := <-s.reqCh:
			batch = append(batch[:0], rq)
		case <-s.quit:
			s.drain()
			return
		}
		if w := s.opts.CommitWindow; w > 0 {
			timer := time.NewTimer(w)
		collect:
			for len(batch) < s.opts.MaxBatch {
				select {
				case rq := <-s.reqCh:
					batch = append(batch, rq)
				case <-timer.C:
					break collect
				case <-s.quit:
					break collect
				}
			}
			timer.Stop()
		} else {
		grab:
			for len(batch) < s.opts.MaxBatch {
				select {
				case rq := <-s.reqCh:
					batch = append(batch, rq)
				default:
					break grab
				}
			}
		}
		s.commitBatch(batch)
	}
}

func (s *Store) drain() {
	for {
		select {
		case rq := <-s.reqCh:
			rq.done <- appendRes{err: ErrClosed}
		default:
			return
		}
	}
}

func failAll(batch []*appendReq, err error) {
	for _, rq := range batch {
		rq.done <- appendRes{err: err}
	}
}

func (s *Store) commitBatch(batch []*appendReq) {
	if err := s.failed(); err != nil {
		failAll(batch, err)
		return
	}
	var est int64
	for _, rq := range batch {
		est += int64(rq.rec.encodedSize(false))
	}
	if s.pendingBytes.Load()+est > s.opts.MaxPendingBytes {
		failAll(batch, ErrBackpressure)
		return
	}

	now := s.opts.Clock().UnixNano()
	if now < s.lastTs {
		now = s.lastTs // never let timestamps go backwards
	}
	firstGseq := s.nextGseq
	buf := make([]byte, 0, int(est)+len(batch)*64)
	recs := make([]Record, len(batch))
	tls := make([]*topicLog, len(batch))
	for i, rq := range batch {
		tl := s.getOrCreate(rq.topic)
		r := rq.rec
		r.Topic, r.Gseq, r.Offset, r.Timestamp = rq.topic, s.nextGseq, tl.assigned, now
		s.nextGseq++
		tl.assigned++
		buf = appendRecord(buf, &r, true)
		recs[i], tls[i] = r, tl
	}

	if err := s.jw.append(buf, firstGseq); err != nil {
		s.fail(err)
		failAll(batch, s.failed())
		return
	}
	t0 := time.Now()
	if err := s.jw.sync(); err != nil {
		s.fail(err)
		failAll(batch, s.failed())
		return
	}
	s.observeFsync(time.Since(t0))

	// Durable: now make the records visible and tell the callers.
	for i := range recs {
		tls[i].commit(recs[i])
		s.pendingBytes.Add(int64(recs[i].encodedSize(false)))
	}
	s.committed.Store(recs[len(recs)-1].Gseq)
	s.lastTs = now
	s.stats.appends.Add(uint64(len(recs)))
	s.stats.appendBytes.Add(uint64(len(buf)))
	s.stats.batches.Add(1)
	for i, rq := range batch {
		rq.done <- appendRes{res: AppendResult{Offset: recs[i].Offset, Timestamp: now, Gseq: recs[i].Gseq}}
	}
}

func (s *Store) observeFsync(d time.Duration) {
	s.stats.journalFsyncs.Add(1)
	s.stats.journalFsyncNanos.Add(uint64(d))
	sec := d.Seconds()
	i := 0
	for i < len(FsyncBounds) && sec > FsyncBounds[i] {
		i++
	}
	s.stats.fsyncBuckets[i].Add(1)
}

// ---- background flushing ---------------------------------------------------

func (s *Store) flusher() {
	defer close(s.flusherDone)
	tick := time.NewTicker(s.opts.FlushInterval)
	defer tick.Stop()
	lastCP := time.Now()
	for {
		select {
		case <-tick.C:
			s.flushMu.Lock()
			s.flushAll()
			if time.Since(lastCP) >= s.opts.CheckpointInterval || s.jw.totalBytes() > s.opts.MaxJournalBytes {
				s.checkpoint()
				s.applyRetention()
				lastCP = time.Now()
			}
			s.flushMu.Unlock()
		case <-s.quit:
			return
		}
	}
}

// flushAll writes every topic's committed records to its segment files.
// Callers hold flushMu.
func (s *Store) flushAll() {
	if s.failed() != nil {
		return
	}
	for _, tl := range s.snapshotTopics() {
		if err := tl.flushPending(); err != nil {
			var fe *fatalError
			if errors.As(err, &fe) {
				s.fail(err)
				return
			}
			s.stats.flushErrors.Add(1)
			s.opts.Logger.Warn("flush failed, will retry", "topic", tl.name, "err", err)
		}
	}
}

// checkpoint makes everything written so far durable in topic files and
// trims the journal accordingly. Callers hold flushMu.
func (s *Store) checkpoint() {
	if s.failed() != nil {
		return
	}
	snap := s.committed.Load()
	s.flushAll()
	safe := snap
	for _, tl := range s.snapshotTopics() {
		if g, ok := tl.oldestPendingGseq(); ok && g-1 < safe {
			safe = g - 1
		}
		if err := tl.syncDirty(); err != nil {
			s.fail(err)
			return
		}
	}
	if s.failed() != nil {
		return
	}
	s.jw.trim(safe)
	s.stats.checkpoints.Add(1)
}

// syncEverything flushes, fsyncs all topic files and reports failure; used
// during recovery and shutdown when no commits are in flight.
func (s *Store) syncEverything() error {
	s.flushAll()
	for _, tl := range s.snapshotTopics() {
		if _, pending := tl.oldestPendingGseq(); pending {
			if err := s.failed(); err != nil {
				return err
			}
			return errors.New("records could not be written to topic files")
		}
		if err := tl.syncDirty(); err != nil {
			s.fail(err)
			return err
		}
	}
	return s.failed()
}

// Sync flushes and checkpoints immediately (tests and graceful maintenance).
func (s *Store) Sync() {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.checkpoint()
}

// ApplyRetention enforces age and size limits now.
func (s *Store) ApplyRetention() int {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.applyRetention()
}

func (s *Store) applyRetention() int {
	var cutoff int64
	if s.opts.RetentionAge > 0 {
		cutoff = s.opts.Clock().Add(-s.opts.RetentionAge).UnixNano()
	}
	if cutoff == 0 && s.opts.RetentionBytes <= 0 {
		return 0
	}
	removed := 0
	for _, tl := range s.snapshotTopics() {
		removed += tl.applyRetention(cutoff, s.opts.RetentionBytes)
	}
	return removed
}

// Close stops the store gracefully: in-flight appends finish or fail, all
// data is flushed and fsynced, and the journal is cleared.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		close(s.quit)
		<-s.committerDone
		<-s.flusherDone
		s.flushMu.Lock()
		defer s.flushMu.Unlock()
		if s.failed() == nil {
			if err := s.syncEverything(); err != nil {
				s.closeErr = err
			} else {
				s.jw.dropAll()
			}
		} else {
			s.closeErr = s.failed()
		}
		s.jw.close()
		for _, tl := range s.snapshotTopics() {
			tl.mu.Lock()
			for _, seg := range tl.segs {
				if seg.f != nil {
					seg.f.Close()
					seg.f = nil
				}
			}
			tl.mu.Unlock()
		}
	})
	return s.closeErr
}

// ---- reading ---------------------------------------------------------------

// Read returns up to maxRecords records from offset from, stopping once
// maxBytes of payload were collected (at least one record is returned if
// available). It returns ErrOutOfRange if from is older than the oldest
// retained record or beyond the end of the topic. Reading an unknown topic at
// offset 0 yields no records.
func (s *Store) Read(topic string, from uint64, maxRecords, maxBytes int) ([]Record, error) {
	tl := s.lookup(topic)
	if tl == nil {
		if from == 0 {
			return nil, nil
		}
		return nil, ErrOutOfRange
	}
	return tl.read(from, maxRecords, maxBytes)
}

// Range returns the oldest retained offset and the offset the next record
// will get. ok is false for a topic that does not exist.
func (s *Store) Range(topic string) (first, next uint64, ok bool) {
	tl := s.lookup(topic)
	if tl == nil {
		return 0, 0, false
	}
	tl.mu.RLock()
	defer tl.mu.RUnlock()
	return tl.first(), tl.next, true
}

// OffsetForTime returns the offset of the first record ingested at or after
// ts (unix ns), or the topic's end if all records are older.
func (s *Store) OffsetForTime(topic string, ts int64) (uint64, error) {
	tl := s.lookup(topic)
	if tl == nil {
		return 0, nil
	}
	return tl.offsetForTime(ts)
}

// Wait returns a channel that closes once the topic has a record at or beyond
// offset next. It also creates the topic in memory if needed.
func (s *Store) Wait(topic string, next uint64) <-chan struct{} {
	return s.getOrCreate(topic).waitChan(next)
}

// Closing is closed when the store starts shutting down.
func (s *Store) Closing() <-chan struct{} { return s.quit }

// TopicInfo describes one topic.
type TopicInfo struct {
	Name  string
	First uint64
	Next  uint64
	Bytes int64
}

// Topics lists topics, sorted by name.
func (s *Store) Topics() []TopicInfo {
	var out []TopicInfo
	for _, tl := range s.snapshotTopics() {
		tl.mu.RLock()
		out = append(out, TopicInfo{Name: tl.name, First: tl.first(), Next: tl.next, Bytes: tl.bytes})
		tl.mu.RUnlock()
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Stats returns a snapshot of counters and gauges.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	topics := len(s.topics)
	s.mu.RUnlock()
	st := Stats{
		Topics:         topics,
		Appends:        s.stats.appends.Load(),
		AppendBytes:    s.stats.appendBytes.Load(),
		Batches:        s.stats.batches.Load(),
		JournalFsyncs:  s.stats.journalFsyncs.Load(),
		FsyncSeconds:   float64(s.stats.journalFsyncNanos.Load()) / 1e9,
		TopicFsyncs:    s.stats.topicFsyncs.Load(),
		FlushedRecords: s.stats.flushedRecords.Load(),
		FlushErrors:    s.stats.flushErrors.Load(),
		Checkpoints:    s.stats.checkpoints.Load(),
		IndexErrors:    s.stats.indexErrors.Load(),
		PendingBytes:   s.pendingBytes.Load(),
		DiskBytes:      s.diskBytes.Load(),
		Failed:         s.failure.Load() != nil,
	}
	if s.jw != nil {
		st.JournalBytes = s.jw.totalBytes()
	}
	var cum uint64
	st.FsyncBuckets = make([]uint64, len(FsyncBounds))
	for i := range FsyncBounds {
		cum += s.stats.fsyncBuckets[i].Load()
		st.FsyncBuckets[i] = cum
	}
	return st
}
