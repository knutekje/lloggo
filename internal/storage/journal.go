package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// journal is the shared write-ahead log: every record of every topic goes
// here first, and a batch is acknowledged once its single fsync completes.
type journal struct {
	fs      FS
	dir     string
	segSize int64

	mu    sync.Mutex
	files []jfile
	f     File
	size  int64 // size of the current (last) file
	total int64
}

type jfile struct {
	first uint64 // gseq of the first record, also the file name
	path  string
	size  int64
}

func jName(first uint64) string { return fmt.Sprintf("%020d.wal", first) }

// append writes one encoded batch. The batch always lands in a single file
// (rotation happens only between batches).
func (j *journal) append(buf []byte, firstGseq uint64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil || j.size >= j.segSize {
		if err := j.rotate(firstGseq); err != nil {
			return err
		}
	}
	n, err := j.f.Write(buf)
	j.size += int64(n)
	j.total += int64(n)
	j.files[len(j.files)-1].size = j.size
	return err
}

func (j *journal) rotate(firstGseq uint64) error {
	if j.f != nil {
		j.f.Close() // every batch is synced before the next one starts
		j.f = nil
	}
	path := filepath.Join(j.dir, jName(firstGseq))
	f, err := j.fs.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	// The new file's directory entry must be durable before any record in it
	// is acknowledged.
	if err := j.fs.SyncDir(j.dir); err != nil {
		f.Close()
		return err
	}
	j.f, j.size = f, 0
	j.files = append(j.files, jfile{first: firstGseq, path: path})
	return nil
}

func (j *journal) sync() error {
	j.mu.Lock()
	f := j.f
	j.mu.Unlock()
	if f == nil {
		return nil
	}
	return f.Sync()
}

func (j *journal) totalBytes() int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.total
}

// trim deletes journal files whose records all have gseq <= safe. The last
// file is kept.
func (j *journal) trim(safe uint64) int {
	j.mu.Lock()
	defer j.mu.Unlock()
	removed := 0
	for len(j.files) > 1 && j.files[1].first-1 <= safe {
		if err := j.fs.Remove(j.files[0].path); err != nil {
			break
		}
		j.total -= j.files[0].size
		j.files = j.files[1:]
		removed++
	}
	if removed > 0 {
		j.fs.SyncDir(j.dir) // best effort: a resurrected file is replayed idempotently
	}
	return removed
}

// dropAll removes every journal file; used after a clean shutdown or recovery
// once all records are durable in topic files.
func (j *journal) dropAll() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f != nil {
		j.f.Close()
		j.f = nil
	}
	for _, jf := range j.files {
		j.fs.Remove(jf.path)
	}
	j.files, j.total, j.size = nil, 0, 0
	j.fs.SyncDir(j.dir)
}

func (j *journal) close() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f != nil {
		j.f.Close()
		j.f = nil
	}
}

// replayJournal feeds every journaled record, in order, to fn, repairing a
// torn tail in the last file. It returns the highest gseq seen.
func replayJournal(fsys FS, dir string, o *Options, fn func(Record) error) (files []jfile, last uint64, err error) {
	ents, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, 0, err
	}
	var firsts []uint64
	for _, e := range ents {
		var first uint64
		if strings.HasSuffix(e.Name(), ".wal") {
			if _, err := fmt.Sscanf(e.Name(), "%020d.wal", &first); err == nil && e.Name() == jName(first) {
				firsts = append(firsts, first)
			}
		}
	}
	sort.Slice(firsts, func(i, k int) bool { return firsts[i] < firsts[k] })

	for i, first := range firsts {
		path := filepath.Join(dir, jName(first))
		isLast := i == len(firsts)-1
		size, err := fileSize(fsys, path)
		if err != nil {
			return nil, 0, err
		}
		f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
		if err != nil {
			return nil, 0, err
		}
		rr := newRecordReader(path, f, 0, size, true, o.MaxRecordBytes)
		expect := first
		count := 0
		var readErr error
		for {
			rec, pos, err := rr.next()
			if err == io.EOF {
				break
			}
			if err != nil {
				readErr = err
				break
			}
			if rec.Gseq != expect {
				f.Close()
				return nil, 0, &CorruptError{Path: path, Pos: pos, Reason: fmt.Sprintf("sequence %d where %d was expected", rec.Gseq, expect)}
			}
			expect++
			count++
			if err := fn(rec); err != nil {
				f.Close()
				return nil, 0, err
			}
		}
		f.Close()
		valid := rr.pos
		if readErr != nil {
			if !errors.Is(readErr, errTorn) {
				return nil, 0, readErr
			}
			if !isLast {
				return nil, 0, &CorruptError{Path: path, Pos: valid, Reason: "damaged data in a journal file that is not the newest"}
			}
			if err := truncateFile(fsys, path, valid); err != nil {
				return nil, 0, err
			}
		}
		if count > 0 {
			last = expect - 1
			files = append(files, jfile{first: first, path: path, size: valid})
		} else if err := fsys.Remove(path); err != nil {
			return nil, 0, err
		}
	}
	return files, last, nil
}
