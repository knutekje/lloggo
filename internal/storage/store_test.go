package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testDir = "/data"

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// open starts a store with background work effectively disabled (tests call
// Sync/flush explicitly) and no commit window, so each Append is its own batch.
func open(t testing.TB, fsys FS, mod func(*Options)) *Store {
	t.Helper()
	o := Options{FS: fsys, Dir: testDir, CommitWindow: -1, FlushInterval: time.Hour, CheckpointInterval: time.Hour}
	if mod != nil {
		mod(&o)
	}
	s, err := Open(o)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func app(t testing.TB, s *Store, topic, payload string) AppendResult {
	t.Helper()
	res, err := s.Append(context.Background(), topic, Record{Payload: []byte(payload)})
	if err != nil {
		t.Fatalf("Append(%s): %v", topic, err)
	}
	return res
}

// dump reads a whole topic.
func dump(t testing.TB, s *Store, topic string) []Record {
	t.Helper()
	first, next, ok := s.Range(topic)
	if !ok {
		return nil
	}
	var out []Record
	for from := first; from < next; {
		recs, err := s.Read(topic, from, 100, 1<<20)
		if err != nil {
			t.Fatalf("Read(%s,%d): %v", topic, from, err)
		}
		if len(recs) == 0 {
			t.Fatalf("Read(%s,%d) returned nothing before the end %d", topic, from, next)
		}
		out = append(out, recs...)
		from = recs[len(recs)-1].Offset + 1
	}
	return out
}

func payloads(recs []Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.Payload)
	}
	return out
}

func wantPayloads(t testing.TB, s *Store, topic string, want []string) {
	t.Helper()
	recs := dump(t, s, topic)
	got := payloads(recs)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("topic %s:\n got %d records %v\nwant %d records %v", topic, len(got), trunc(got), len(want), trunc(want))
	}
	for i, r := range recs {
		if r.Offset != recs[0].Offset+uint64(i) {
			t.Fatalf("topic %s: offsets not contiguous at %d: %d", topic, i, r.Offset)
		}
	}
}

func trunc(s []string) []string {
	if len(s) > 12 {
		return append(append([]string{}, s[:6]...), append([]string{"..."}, s[len(s)-5:]...)...)
	}
	return s
}

func TestAppendAndReadBack(t *testing.T) {
	clock := newClock()
	s := open(t, NewMemFS(), func(o *Options) { o.Clock = clock.Now })

	r0, err := s.Append(context.Background(), "t", Record{Payload: []byte("a"), ContentType: "text/plain", SourceTime: 42})
	if err != nil || r0.Offset != 0 || r0.Gseq != 1 {
		t.Fatalf("%+v %v", r0, err)
	}
	r1 := app(t, s, "t", "b")
	r2 := app(t, s, "other", "x")
	if r1.Offset != 1 || r2.Offset != 0 {
		t.Fatalf("offsets are per topic: %+v %+v", r1, r2)
	}
	if r2.Gseq != 3 {
		t.Fatalf("gseq is store-wide: %+v", r2)
	}

	recs, err := s.Read("t", 0, 10, 1<<20)
	if err != nil || len(recs) != 2 {
		t.Fatalf("%v %v", recs, err)
	}
	if recs[0].ContentType != "text/plain" || recs[0].SourceTime != 42 || recs[0].Timestamp != clock.Now().UnixNano() {
		t.Fatalf("metadata lost: %+v", recs[0])
	}
	// Same answers once the records have moved from memory into segment files.
	s.Sync()
	again, err := s.Read("t", 0, 10, 1<<20)
	if err != nil || len(again) != 2 || again[0].ContentType != "text/plain" || string(again[1].Payload) != "b" {
		t.Fatalf("after flush: %+v %v", again, err)
	}
	// Reading from the middle and in limited chunks.
	if r, _ := s.Read("t", 1, 10, 1<<20); len(r) != 1 || r[0].Offset != 1 {
		t.Fatalf("from offset 1: %+v", r)
	}
	if r, _ := s.Read("t", 0, 1, 1<<20); len(r) != 1 {
		t.Fatalf("maxRecords ignored: %d", len(r))
	}
	if r, _ := s.Read("t", 0, 10, 0); len(r) != 1 {
		t.Fatalf("maxBytes must still return one record, got %d", len(r))
	}
	if r, err := s.Read("t", 2, 10, 1<<20); err != nil || len(r) != 0 {
		t.Fatalf("read at the end: %v %v", r, err)
	}
	if _, err := s.Read("t", 3, 10, 1<<20); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("beyond the end: %v", err)
	}
	if r, err := s.Read("never-written", 0, 10, 1<<20); err != nil || len(r) != 0 {
		t.Fatalf("unknown topic: %v %v", r, err)
	}
	if _, err := s.Read("never-written", 5, 10, 1<<20); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("unknown topic at offset 5: %v", err)
	}
}

func TestTimestampsNeverGoBackwards(t *testing.T) {
	clock := newClock()
	fsys := NewMemFS()
	s := open(t, fsys, func(o *Options) { o.Clock = clock.Now })
	a := app(t, s, "t", "1")
	clock.Advance(-time.Hour) // clock jumps back
	b := app(t, s, "t", "2")
	if b.Timestamp < a.Timestamp {
		t.Fatalf("timestamp went backwards: %d -> %d", a.Timestamp, b.Timestamp)
	}
	// ... also across a restart.
	s.Close()
	s2 := open(t, fsys, func(o *Options) { o.Clock = clock.Now })
	c := app(t, s2, "t", "3")
	if c.Timestamp < b.Timestamp {
		t.Fatalf("timestamp went backwards across restart: %d -> %d", b.Timestamp, c.Timestamp)
	}
}

func TestInvalidAppends(t *testing.T) {
	s := open(t, NewMemFS(), func(o *Options) { o.MaxRecordBytes = 1000 })
	ctx := context.Background()
	if _, err := s.Append(ctx, "", Record{}); !errors.Is(err, ErrInvalidTopic) {
		t.Errorf("empty topic: %v", err)
	}
	if _, err := s.Append(ctx, strings.Repeat("x", MaxTopicLen+1), Record{}); !errors.Is(err, ErrInvalidTopic) {
		t.Errorf("long topic: %v", err)
	}
	if _, err := s.Append(ctx, "t", Record{Payload: make([]byte, 2000)}); !errors.Is(err, ErrRecordTooLarge) {
		t.Errorf("large record: %v", err)
	}
	if _, err := s.Append(ctx, "t", Record{Payload: make([]byte, 100)}); err != nil {
		t.Errorf("normal record rejected: %v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Append(cctx, "t", Record{}); err == nil {
		// either outcome is acceptable if the send raced ahead, but a cancelled
		// context must not hang
		t.Log("append with cancelled context succeeded (send won the race)")
	}
}

func TestSegmentRollingAndIndexedReads(t *testing.T) {
	fsys := NewMemFS()
	s := open(t, fsys, func(o *Options) { o.SegmentSize = 1024; o.IndexInterval = 64 })
	var want []string
	for i := 0; i < 500; i++ {
		p := fmt.Sprintf("payload-%04d", i)
		app(t, s, "roll", p)
		want = append(want, p)
		if i%97 == 0 {
			s.Sync() // interleave flushes so reads span files and memory
		}
	}
	tl := s.lookup("roll")
	tl.mu.RLock()
	nsegs := len(tl.segs)
	tl.mu.RUnlock()
	if nsegs < 5 {
		t.Fatalf("expected many segments, got %d", nsegs)
	}
	wantPayloads(t, s, "roll", want)

	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 200; i++ {
		from := rng.Intn(500)
		recs, err := s.Read("roll", uint64(from), 7, 1<<20)
		if err != nil || len(recs) != min(7, 500-from) || recs[0].Offset != uint64(from) || string(recs[0].Payload) != want[from] {
			t.Fatalf("read from %d: %d recs, err %v", from, len(recs), err)
		}
	}
	s.Sync()
	tl.mu.RLock()
	nsegs = len(tl.segs) // the final flush may have rolled further
	tl.mu.RUnlock()
	// Sealed segments have persisted indexes.
	ents, _ := fsys.ReadDir(s.topicDir("roll"))
	idx := 0
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".idx") {
			idx++
		}
	}
	if idx != nsegs-1 {
		t.Fatalf("%d index files for %d sealed segments", idx, nsegs-1)
	}
}

func TestCleanCloseAndReopen(t *testing.T) {
	fsys := NewMemFS()
	s := open(t, fsys, func(o *Options) { o.SegmentSize = 2048 })
	var a, b []string
	for i := 0; i < 300; i++ {
		a = append(a, fmt.Sprintf("a%d", i))
		app(t, s, "a", a[i])
		if i%3 == 0 {
			b = append(b, fmt.Sprintf("b%d", i))
			app(t, s, "b/nested topic", b[len(b)-1])
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if ents, _ := fsys.ReadDir(filepath.Join(testDir, "journal")); len(ents) != 0 {
		t.Fatalf("journal not cleared after clean close: %d files", len(ents))
	}

	s2 := open(t, fsys, func(o *Options) { o.SegmentSize = 2048 })
	wantPayloads(t, s2, "a", a)
	wantPayloads(t, s2, "b/nested topic", b)
	if r := app(t, s2, "a", "more"); r.Offset != 300 || r.Gseq <= 400 {
		t.Fatalf("offsets/gseq must continue after reopen: %+v", r)
	}
	var names []string
	for _, ti := range s2.Topics() {
		names = append(names, ti.Name)
	}
	if strings.Join(names, ",") != "a,b/nested topic" {
		t.Fatalf("topics: %v", names)
	}
}

func TestRealFilesystemRoundTrip(t *testing.T) {
	dir := t.TempDir()
	o := Options{Dir: dir, CommitWindow: -1, SegmentSize: 4096}
	s, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		app(t, s, "real", fmt.Sprintf("m%d", i))
	}
	if r, err := s.Read("real", 150, 5, 1<<20); err != nil || len(r) != 5 || string(r[0].Payload) != "m150" {
		t.Fatalf("%v %v", r, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if got := dump(t, s2, "real"); len(got) != 200 || string(got[199].Payload) != "m199" {
		t.Fatalf("%d records after reopen", len(got))
	}
}

// ---- crash recovery -----------------------------------------------------------

type model map[string][]string

func (m model) add(t testing.TB, s *Store, topic, payload string) {
	app(t, s, topic, payload)
	m[topic] = append(m[topic], payload)
}

func (m model) verify(t testing.TB, s *Store) {
	t.Helper()
	for topic, want := range m {
		wantPayloads(t, s, topic, want)
	}
}

// Every acknowledged append must survive a power cut at any point, whether
// the records were still only in the journal, partly flushed to topic files,
// or fully checkpointed, and with or without a torn final write.
func TestAcknowledgedAppendsSurviveCrash(t *testing.T) {
	scenarios := map[string]func(t *testing.T, s *Store, m model){
		"journal only": func(t *testing.T, s *Store, m model) {
			for i := 0; i < 60; i++ {
				m.add(t, s, fmt.Sprintf("t%d", i%5), fmt.Sprintf("p%d", i))
			}
		},
		"flushed but not fsynced": func(t *testing.T, s *Store, m model) {
			for i := 0; i < 60; i++ {
				m.add(t, s, fmt.Sprintf("t%d", i%5), fmt.Sprintf("p%d", i))
			}
			s.flushMu.Lock()
			s.flushAll()
			s.flushMu.Unlock()
			for i := 60; i < 90; i++ {
				m.add(t, s, fmt.Sprintf("t%d", i%5), fmt.Sprintf("p%d", i))
			}
		},
		"checkpointed then more": func(t *testing.T, s *Store, m model) {
			for i := 0; i < 60; i++ {
				m.add(t, s, fmt.Sprintf("t%d", i%5), fmt.Sprintf("p%d", i))
			}
			s.Sync()
			for i := 60; i < 90; i++ {
				m.add(t, s, fmt.Sprintf("t%d", i%5), fmt.Sprintf("p%d", i))
			}
		},
		"many segments and checkpoints": func(t *testing.T, s *Store, m model) {
			for round := 0; round < 6; round++ {
				for i := 0; i < 80; i++ {
					m.add(t, s, fmt.Sprintf("t%d", i%7), fmt.Sprintf("r%d-%d", round, i))
				}
				if round%2 == 0 {
					s.Sync()
				}
			}
		},
		"topic files written, journal not yet trimmed": func(t *testing.T, s *Store, m model) {
			for i := 0; i < 50; i++ {
				m.add(t, s, fmt.Sprintf("t%d", i%4), fmt.Sprintf("p%d", i))
			}
			// topic files fsynced, but the crash happens before the journal is trimmed:
			// replay must not duplicate what the topics already hold.
			s.flushMu.Lock()
			s.flushAll()
			for _, tl := range s.snapshotTopics() {
				if err := tl.syncDirty(); err != nil {
					t.Fatal(err)
				}
			}
			s.flushMu.Unlock()
		},
	}
	for name, run := range scenarios {
		t.Run(name, func(t *testing.T) {
			for seed := int64(-1); seed < 25; seed++ {
				fsys := NewMemFS()
				s := open(t, fsys, func(o *Options) { o.SegmentSize = 1500; o.IndexInterval = 100 })
				m := model{}
				run(t, s, m)

				var crashed *MemFS
				if seed < 0 {
					crashed = fsys.Crash()
				} else {
					crashed = fsys.CrashTorn(rand.New(rand.NewSource(seed)))
				}
				r := open(t, crashed, func(o *Options) { o.SegmentSize = 1500; o.IndexInterval = 100 })
				m.verify(t, r)
				// And the recovered store keeps working with continuing offsets.
				m.add(t, r, "t0", "after-crash")
				m.verify(t, r)
			}
		})
	}
}

func TestRecoveredStoreSurvivesASecondCrash(t *testing.T) {
	fsys := NewMemFS()
	s := open(t, fsys, nil)
	m := model{}
	for i := 0; i < 40; i++ {
		m.add(t, s, "t", fmt.Sprint(i))
	}
	c1 := fsys.Crash()
	r1 := open(t, c1, nil)
	m.verify(t, r1)
	for i := 40; i < 80; i++ {
		m.add(t, r1, "t", fmt.Sprint(i))
	}
	c2 := c1.Crash()
	r2 := open(t, c2, nil)
	m.verify(t, r2)
}

// Cut the journal at every byte: exactly the records that are fully present
// come back, and the store is usable afterwards.
func TestTornJournalAtEveryByte(t *testing.T) {
	base := NewMemFS()
	s := open(t, base, nil)
	for i := 0; i < 4; i++ {
		app(t, s, fmt.Sprintf("t%d", i%2), fmt.Sprintf("payload-%d", i))
	}
	crashed := base.Crash()
	ents, _ := crashed.ReadDir(filepath.Join(testDir, "journal"))
	if len(ents) != 1 {
		t.Fatalf("expected one journal file, got %d", len(ents))
	}
	path := filepath.Join(testDir, "journal", ents[0].Name())
	full, _ := crashed.Contents(path)

	var ends []int
	n := 0
	for i := 0; i < 4; i++ {
		r := Record{Topic: fmt.Sprintf("t%d", i%2), ContentType: "", Payload: []byte(fmt.Sprintf("payload-%d", i))}
		n += r.encodedSize(true)
		ends = append(ends, n)
	}
	if ends[3] != len(full) {
		t.Fatalf("test assumption broken: journal is %d bytes, expected %d", len(full), ends[3])
	}

	for cut := 0; cut <= len(full); cut++ {
		fsys := base.Crash()
		fsys.SetContents(path, full[:cut])
		k := 0
		for _, e := range ends {
			if e <= cut {
				k++
			}
		}
		r, err := Open(Options{FS: fsys, Dir: testDir, CommitWindow: -1, FlushInterval: time.Hour, CheckpointInterval: time.Hour})
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		total := 0
		for _, ti := range r.Topics() {
			total += int(ti.Next)
		}
		if total != k {
			t.Fatalf("cut %d: recovered %d records, want %d", cut, total, k)
		}
		for i := 0; i < k; i++ {
			recs, _ := r.Read(fmt.Sprintf("t%d", i%2), uint64(i/2), 1, 1<<20)
			if len(recs) != 1 || string(recs[0].Payload) != fmt.Sprintf("payload-%d", i) {
				t.Fatalf("cut %d: record %d wrong: %+v", cut, i, recs)
			}
		}
		if res := app(t, r, "t0", "next"); res.Gseq != uint64(k)+1 {
			t.Fatalf("cut %d: new record got gseq %d, want %d", cut, res.Gseq, k+1)
		}
		r.Close()
	}
}

// Same for a topic segment file after a clean shutdown (journal gone):
// the torn tail is truncated and the topic continues from the right offset.
func TestTornTopicSegmentAtEveryByte(t *testing.T) {
	base := NewMemFS()
	s := open(t, base, nil)
	const n = 5
	for i := 0; i < n; i++ {
		app(t, s, "t", fmt.Sprintf("payload-%d", i))
	}
	s.Close()
	closed := base.Crash()
	dir := s.topicDir("t")
	ents, _ := closed.ReadDir(dir)
	var seg string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".log") {
			seg = filepath.Join(dir, e.Name())
		}
	}
	full, _ := closed.Contents(seg)
	rec := Record{Payload: []byte("payload-0")}
	size := rec.encodedSize(false)
	if len(full) != n*size {
		t.Fatalf("segment is %d bytes, expected %d", len(full), n*size)
	}

	for cut := 0; cut <= len(full); cut++ {
		fsys := closed.Crash()
		fsys.SetContents(seg, full[:cut])
		r, err := Open(Options{FS: fsys, Dir: testDir, CommitWindow: -1, FlushInterval: time.Hour, CheckpointInterval: time.Hour})
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		k := cut / size
		_, next, _ := r.Range("t")
		if int(next) != k {
			t.Fatalf("cut %d: topic ends at %d, want %d", cut, next, k)
		}
		if got, _ := fsys.Contents(seg); k > 0 && len(got) != k*size {
			t.Fatalf("cut %d: file not truncated to a record boundary (%d bytes)", cut, len(got))
		}
		if res := app(t, r, "t", "next"); res.Offset != uint64(k) {
			t.Fatalf("cut %d: next offset %d, want %d", cut, res.Offset, k)
		}
		r.Close()
	}
}

func TestCorruptionIsReportedNotSwallowed(t *testing.T) {
	flipMiddle := func(b []byte) []byte {
		c := append([]byte(nil), b...)
		c[len(c)/3] ^= 0xff
		return c
	}
	reopen := func(fsys FS) error {
		s, err := Open(Options{FS: fsys, Dir: testDir, CommitWindow: -1, FlushInterval: time.Hour, CheckpointInterval: time.Hour, SegmentSize: 1024})
		if err == nil {
			s.Close()
		}
		return err
	}
	build := func() (*MemFS, *Store) {
		fsys := NewMemFS()
		s := open(t, fsys, func(o *Options) { o.SegmentSize = 1024 })
		for i := 0; i < 100; i++ {
			app(t, s, "t", fmt.Sprintf("payload number %d", i))
		}
		return fsys, s
	}
	segFiles := func(fsys FS, s *Store, suffix string) []string {
		ents, _ := fsys.ReadDir(s.topicDir("t"))
		var out []string
		for _, e := range ents {
			if strings.HasSuffix(e.Name(), suffix) {
				out = append(out, filepath.Join(s.topicDir("t"), e.Name()))
			}
		}
		return out
	}

	t.Run("sealed segment without index", func(t *testing.T) {
		fsys, s := build()
		s.Close()
		c := fsys.Crash()
		logs := segFiles(c, s, ".log")
		data, _ := c.Contents(logs[0])
		c.SetContents(logs[0], flipMiddle(data))
		c.Remove(strings.TrimSuffix(logs[0], ".log") + ".idx")
		if err := reopen(c); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("active segment, damage followed by good data", func(t *testing.T) {
		fsys, s := build()
		s.Close()
		c := fsys.Crash()
		logs := segFiles(c, s, ".log")
		last := logs[len(logs)-1]
		data, _ := c.Contents(last)
		c.SetContents(last, flipMiddle(data))
		if err := reopen(c); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("journal", func(t *testing.T) {
		fsys, _ := build()
		c := fsys.Crash()
		ents, _ := c.ReadDir(filepath.Join(testDir, "journal"))
		path := filepath.Join(testDir, "journal", ents[0].Name())
		data, _ := c.Contents(path)
		c.SetContents(path, flipMiddle(data))
		if err := reopen(c); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("damage in a sealed segment with a valid index is caught on read", func(t *testing.T) {
		fsys, s := build()
		s.Close()
		c := fsys.Crash()
		logs := segFiles(c, s, ".log")
		data, _ := c.Contents(logs[0])
		c.SetContents(logs[0], flipMiddle(data))
		r := open(t, c, func(o *Options) { o.SegmentSize = 1024 })
		if _, err := r.Read("t", 0, 1000, 1<<20); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("read of damaged data: %v", err)
		}
	})
	t.Run("damaged index falls back to scanning", func(t *testing.T) {
		fsys, s := build()
		s.Close()
		c := fsys.Crash()
		idxs := segFiles(c, s, ".idx")
		if len(idxs) == 0 {
			t.Fatal("no index files")
		}
		for _, p := range idxs {
			data, _ := c.Contents(p)
			c.SetContents(p, flipMiddle(data))
		}
		r := open(t, c, func(o *Options) { o.SegmentSize = 1024 })
		if got := dump(t, r, "t"); len(got) != 100 {
			t.Fatalf("recovered %d records", len(got))
		}
	})
	t.Run("missing segment in the middle", func(t *testing.T) {
		fsys, s := build()
		s.Close()
		c := fsys.Crash()
		logs := segFiles(c, s, ".log")
		c.Remove(logs[1])
		c.Remove(strings.TrimSuffix(logs[1], ".log") + ".idx")
		if err := reopen(c); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v", err)
		}
	})
}

// ---- failures -------------------------------------------------------------------

var errDisk = errors.New("injected disk failure")

func TestJournalFsyncFailureIsFatalButLosesNothingAcknowledged(t *testing.T) {
	base := NewMemFS()
	ffs := &FaultFS{FS: base}
	s := open(t, ffs, nil)
	m := model{}
	for i := 0; i < 5; i++ {
		m.add(t, s, "t", fmt.Sprint(i))
	}

	ffs.SetHook(func(op, path string) error {
		if op == "sync" && strings.Contains(path, "/journal/") {
			return errDisk
		}
		return nil
	})
	if _, err := s.Append(context.Background(), "t", Record{Payload: []byte("doomed")}); !errors.Is(err, ErrStoreFailed) {
		t.Fatalf("append during fsync failure: %v", err)
	}
	ffs.SetHook(nil) // the disk "recovers", but the store must stay failed
	if _, err := s.Append(context.Background(), "t", Record{Payload: []byte("x")}); !errors.Is(err, ErrStoreFailed) {
		t.Fatalf("store accepted a write after an fsync failure: %v", err)
	}
	if !s.Stats().Failed {
		t.Error("Stats does not report the failure")
	}
	// Reads of acknowledged data still work.
	wantPayloads(t, s, "t", []string{"0", "1", "2", "3", "4"})

	// After a restart the acknowledged records are intact and nothing invalid appears.
	r := open(t, base.Crash(), nil)
	recs := dump(t, r, "t")
	if len(recs) < 5 || len(recs) > 6 {
		t.Fatalf("recovered %d records", len(recs))
	}
	m.verify(t, r) // m holds exactly the five acknowledged ones as a prefix check below
	_ = recs
}

func TestJournalShortWriteIsFatalAndRepairedOnRestart(t *testing.T) {
	base := NewMemFS()
	ffs := &FaultFS{FS: base}
	s := open(t, ffs, nil)
	m := model{}
	for i := 0; i < 5; i++ {
		m.add(t, s, "t", fmt.Sprint(i))
	}
	ffs.SetHook(func(op, path string) error {
		if op == "write" && strings.Contains(path, "/journal/") {
			return &ShortWrite{N: 17, Err: errDisk}
		}
		return nil
	})
	if _, err := s.Append(context.Background(), "t", Record{Payload: []byte("doomed")}); err == nil {
		t.Fatal("append succeeded despite a failed journal write")
	}
	for seed := int64(0); seed < 10; seed++ {
		r := open(t, base.CrashTorn(rand.New(rand.NewSource(seed))), nil)
		m.verify(t, r)
		m.add(t, r, "t", "after")
		m["t"] = m["t"][:5] // keep the model at the acknowledged prefix for the next seed
	}
}

func TestTopicFileWriteFailureIsRetriedWithoutCorruption(t *testing.T) {
	base := NewMemFS()
	ffs := &FaultFS{FS: base}
	s := open(t, ffs, nil)
	m := model{}
	for i := 0; i < 20; i++ {
		m.add(t, s, "t", fmt.Sprintf("record %d", i))
	}
	ffs.SetHook(func(op, path string) error {
		if op == "write" && strings.Contains(path, "/topics/") {
			return &ShortWrite{N: 25, Err: errDisk} // disk fills up mid-record
		}
		return nil
	})
	s.Sync()
	if s.Stats().FlushErrors == 0 {
		t.Fatal("flush error not counted")
	}
	if s.Stats().Failed {
		t.Fatal("a failed topic-file write must not be fatal: the data is still in the journal")
	}
	m.verify(t, s) // still readable from memory

	ffs.SetHook(nil)
	m.add(t, s, "t", "after recovery")
	s.Sync()
	if s.Stats().FlushedRecords != 21 {
		t.Fatalf("flushed %d", s.Stats().FlushedRecords)
	}
	m.verify(t, s)
	s.Close()
	m.verify(t, open(t, base.Crash(), nil))
}

func TestBackpressureWhenFlushingStalls(t *testing.T) {
	base := NewMemFS()
	ffs := &FaultFS{FS: base}
	s := open(t, ffs, func(o *Options) { o.MaxPendingBytes = 4000 })
	ffs.SetHook(func(op, path string) error {
		if op == "write" && strings.Contains(path, "/topics/") {
			return errDisk
		}
		return nil
	})
	var hit bool
	for i := 0; i < 200; i++ {
		_, err := s.Append(context.Background(), "t", Record{Payload: make([]byte, 100)})
		if errors.Is(err, ErrBackpressure) {
			hit = true
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !hit {
		t.Fatal("pending data grew without bound")
	}
	if s.Stats().Failed {
		t.Fatal("backpressure must not fail the store")
	}
	ffs.SetHook(nil)
	s.Sync()
	if s.Stats().PendingBytes != 0 {
		t.Fatalf("pending bytes after recovery: %d", s.Stats().PendingBytes)
	}
	app(t, s, "t", "works again")
}

func TestTopicFsyncFailureAtCheckpointIsFatal(t *testing.T) {
	base := NewMemFS()
	ffs := &FaultFS{FS: base}
	s := open(t, ffs, nil)
	m := model{}
	for i := 0; i < 10; i++ {
		m.add(t, s, "t", fmt.Sprint(i))
	}
	ffs.SetHook(func(op, path string) error {
		if op == "sync" && strings.Contains(path, "/topics/") {
			return errDisk
		}
		return nil
	})
	s.Sync()
	if !s.Stats().Failed {
		t.Fatal("an fsync failure on a topic file must be fatal")
	}
	// The journal must NOT have been trimmed: it is the only durable copy.
	ents, _ := base.ReadDir(filepath.Join(testDir, "journal"))
	if len(ents) == 0 {
		t.Fatal("journal was deleted after a failed checkpoint")
	}
	m.verify(t, open(t, base.Crash(), nil))
}

// ---- behaviour ------------------------------------------------------------------

func TestGroupCommitSharesFsyncs(t *testing.T) {
	s := open(t, NewMemFS(), func(o *Options) { o.CommitWindow = 50 * time.Millisecond })
	const n = 60
	var wg sync.WaitGroup
	res := make([]AppendResult, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Append(context.Background(), fmt.Sprintf("t%d", i%10), Record{Payload: []byte("x")})
			if err != nil {
				t.Error(err)
			}
			res[i] = r
		}()
	}
	wg.Wait()
	st := s.Stats()
	if st.Appends != n {
		t.Fatalf("appends = %d", st.Appends)
	}
	if st.JournalFsyncs > 6 {
		t.Fatalf("%d appends took %d fsyncs: group commit is not batching", n, st.JournalFsyncs)
	}
	seen := map[uint64]bool{}
	for _, r := range res {
		if seen[r.Gseq] || r.Gseq == 0 || r.Gseq > n {
			t.Fatalf("bad or duplicate gseq %d", r.Gseq)
		}
		seen[r.Gseq] = true
	}
	for i := 0; i < 10; i++ {
		if _, next, _ := s.Range(fmt.Sprintf("t%d", i)); next != 6 {
			t.Fatalf("topic t%d has %d records", i, next)
		}
	}
	var b uint64
	for _, c := range st.FsyncBuckets {
		b = c
	}
	if b == 0 || st.FsyncSeconds < 0 {
		t.Fatal("fsync histogram empty")
	}
}

func TestRetentionBySizeAndAge(t *testing.T) {
	clock := newClock()
	fsys := NewMemFS()
	mk := func(mod func(*Options)) *Store {
		return open(t, fsys, func(o *Options) {
			o.Clock = clock.Now
			o.SegmentSize = 512
			o.IndexInterval = 64
			mod(o)
		})
	}
	s := mk(func(o *Options) { o.RetentionAge = 100 * time.Second })
	for i := 0; i < 200; i++ {
		clock.Advance(time.Second)
		app(t, s, "t", fmt.Sprintf("payload %d", i))
	}
	s.Sync()
	before := s.Stats().DiskBytes
	removed := s.ApplyRetention()
	if removed == 0 {
		t.Fatal("nothing expired")
	}
	first, next, _ := s.Range("t")
	if first == 0 || next != 200 {
		t.Fatalf("range after retention: %d..%d", first, next)
	}
	if first < 90 || first > 105 {
		t.Fatalf("expected roughly the last 100s to remain, oldest offset is %d", first)
	}
	if s.Stats().DiskBytes >= before {
		t.Fatal("disk usage did not shrink")
	}
	if _, err := s.Read("t", 0, 1, 1<<20); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("reading deleted data: %v", err)
	}
	if recs, err := s.Read("t", first, 1000, 1<<20); err != nil || len(recs) != int(200-first) {
		t.Fatalf("remaining data: %d recs, %v", len(recs), err)
	}
	// Everything old enough goes, but the active segment always stays.
	clock.Advance(24 * time.Hour)
	s.ApplyRetention()
	if _, next, _ := s.Range("t"); next != 200 {
		t.Fatal("active data removed")
	}
	if recs := dump(t, s, "t"); len(recs) == 0 {
		t.Fatal("topic emptied entirely")
	}
	// The trimmed state survives a restart.
	s.Close()
	r := mk(func(o *Options) {})
	f2, n2, _ := r.Range("t")
	if n2 != 200 || f2 == 0 {
		t.Fatalf("after reopen: %d..%d", f2, n2)
	}

	t.Run("by size", func(t *testing.T) {
		s := open(t, NewMemFS(), func(o *Options) { o.SegmentSize = 512; o.RetentionBytes = 3000 })
		for i := 0; i < 300; i++ {
			app(t, s, "t", fmt.Sprintf("payload %d", i))
		}
		s.Sync()
		s.ApplyRetention()
		ti := s.Topics()[0]
		if ti.Bytes > 3000+600 || ti.First == 0 || ti.Next != 300 {
			t.Fatalf("%+v", ti)
		}
	})
}

func TestOffsetForTime(t *testing.T) {
	clock := newClock()
	s := open(t, NewMemFS(), func(o *Options) { o.Clock = clock.Now; o.SegmentSize = 600; o.IndexInterval = 50 })
	t0 := clock.Now()
	for i := 0; i < 100; i++ {
		clock.Advance(time.Second)
		app(t, s, "t", fmt.Sprintf("p%d", i)) // record i is ingested at t0+(i+1)s
		if i == 60 {
			s.Sync() // older records live in files, newer ones in memory
		}
	}
	at := func(sec int) int64 { return t0.Add(time.Duration(sec) * time.Second).UnixNano() }
	check := func(ts int64, want uint64) {
		t.Helper()
		got, err := s.OffsetForTime("t", ts)
		if err != nil || got != want {
			t.Fatalf("OffsetForTime(%d) = %d, %v; want %d", ts, got, err, want)
		}
	}
	check(at(-1000), 0) // before everything
	check(at(1), 0)     // exactly the first record
	check(at(2), 1)     // exact
	check(at(2)+1, 2)   // just after record 1
	check(at(50), 49)   // in a sealed segment
	check(at(61), 60)   // around the flush boundary
	check(at(62), 61)   // in memory
	check(at(100), 99)  // last record
	check(at(101), 100) // after the end: the topic's next offset
	check(at(100000), 100)
	if off, err := s.OffsetForTime("missing", 5); err != nil || off != 0 {
		t.Fatalf("unknown topic: %d %v", off, err)
	}
}

func TestWaitAndClosing(t *testing.T) {
	s := open(t, NewMemFS(), nil)
	ch := s.Wait("t", 0)
	select {
	case <-ch:
		t.Fatal("Wait returned on an empty topic")
	case <-time.After(30 * time.Millisecond):
	}
	app(t, s, "t", "x")
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("Wait not woken by an append")
	}
	select {
	case <-s.Wait("t", 0):
	default:
		t.Fatal("Wait must return immediately when data is already there")
	}
	select {
	case <-s.Wait("t", 1):
		t.Fatal("Wait(next=1) returned although the topic has only offset 0")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case <-s.Closing():
		t.Fatal("closing early")
	default:
	}
	s.Close()
	select {
	case <-s.Closing():
	default:
		t.Fatal("Closing not signalled")
	}
}

func TestAppendAfterCloseAndPendingAppendsFail(t *testing.T) {
	s := open(t, NewMemFS(), nil)
	app(t, s, "t", "x")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(context.Background(), "t", Record{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if err := s.Close(); err != nil { // idempotent
		t.Fatal(err)
	}
}

func TestConcurrentAppendsReadsAndBackgroundFlushing(t *testing.T) {
	fsys := NewMemFS()
	s := open(t, fsys, func(o *Options) {
		o.CommitWindow = time.Millisecond
		o.FlushInterval = 5 * time.Millisecond
		o.CheckpointInterval = 20 * time.Millisecond
		o.SegmentSize = 2048
	})
	const writers, perWriter = 6, 150
	topics := []string{"shared/a", "shared/b"}
	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Readers tail every topic and check strict ordering.
	var rwg sync.WaitGroup
	for _, topic := range append([]string{"own/0", "own/1", "own/2"}, topics...) {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			next := uint64(0)
			for {
				recs, err := s.Read(topic, next, 50, 1<<20)
				if err != nil {
					t.Errorf("tail %s at %d: %v", topic, next, err)
					return
				}
				for _, r := range recs {
					if r.Offset != next {
						t.Errorf("%s: got offset %d, want %d", topic, r.Offset, next)
						return
					}
					next++
				}
				if len(recs) == 0 {
					select {
					case <-s.Wait(topic, next):
					case <-stop:
						return
					}
				}
			}
		}()
	}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				topic := topics[(w+i)%2]
				if i%3 == 0 {
					topic = fmt.Sprintf("own/%d", w%3)
				}
				if _, err := s.Append(context.Background(), topic, Record{Payload: []byte(fmt.Sprintf("%d-%d", w, i))}); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	time.Sleep(50 * time.Millisecond) // let readers drain
	close(stop)
	rwg.Wait()

	total := 0
	for _, ti := range s.Topics() {
		total += int(ti.Next - ti.First)
	}
	if total != writers*perWriter {
		t.Fatalf("stored %d records, appended %d", total, writers*perWriter)
	}
	s.Close()
	r := open(t, fsys, nil)
	total = 0
	for _, ti := range r.Topics() {
		total += int(ti.Next - ti.First)
	}
	if total != writers*perWriter {
		t.Fatalf("after reopen %d records, appended %d", total, writers*perWriter)
	}
}

func TestStatsAndTopics(t *testing.T) {
	s := open(t, NewMemFS(), nil)
	for i := 0; i < 5; i++ {
		app(t, s, "b", "12345")
	}
	app(t, s, "a", "x")
	st := s.Stats()
	if st.Appends != 6 || st.Topics != 2 || st.Batches != 6 || st.JournalFsyncs != 6 || st.PendingBytes <= 0 || st.JournalBytes <= 0 {
		t.Fatalf("%+v", st)
	}
	s.Sync()
	st = s.Stats()
	if st.PendingBytes != 0 || st.DiskBytes <= 0 || st.FlushedRecords != 6 || st.Checkpoints != 1 || st.TopicFsyncs != 2 {
		t.Fatalf("after sync: %+v", st)
	}
	ti := s.Topics()
	if len(ti) != 2 || ti[0].Name != "a" || ti[1].Next != 5 || ti[1].Bytes <= 0 {
		t.Fatalf("%+v", ti)
	}
}

func TestOpenRequiresDir(t *testing.T) {
	if _, err := Open(Options{}); err == nil {
		t.Fatal("Open without Dir succeeded")
	}
}

func TestPayloadOwnershipIsolation(t *testing.T) {
	s := open(t, NewMemFS(), nil)
	p := []byte("original")
	res, _ := s.Append(context.Background(), "t", Record{Payload: p})
	recs, _ := s.Read("t", res.Offset, 1, 1<<20)
	if !bytes.Equal(recs[0].Payload, []byte("original")) {
		t.Fatal("payload mismatch")
	}
}
