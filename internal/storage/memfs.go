package storage

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"path"
	"sort"
	"sync"
	"time"
)

// MemFS is an in-memory filesystem that models what survives a power loss.
// It exists for tests (it lives in this package so internal tests can use it).
//
//   - File contents are durable only up to the last Sync of that file.
//   - Directory entries (creation, rename, removal) are durable only after
//     SyncDir on the containing directory.
//
// Crash returns a new MemFS holding exactly the durable state, so a test can
// "pull the plug" at any point and reopen the store on the result.
type MemFS struct {
	mu      sync.Mutex
	live    map[string]*memFile // namespace as the running process sees it
	durable map[string]*memFile // namespace that survives a crash
	dirs    map[string]bool
}

type memFile struct {
	mu      sync.Mutex
	data    []byte // what the running process sees
	durable []byte // content as of the last Sync
}

func NewMemFS() *MemFS {
	return &MemFS{live: map[string]*memFile{}, durable: map[string]*memFile{}, dirs: map[string]bool{".": true, "/": true}}
}

func clean(p string) string { return path.Clean(p) }

func (m *MemFS) MkdirAll(p string, _ os.FileMode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for p = clean(p); p != "." && p != "/"; p = path.Dir(p) {
		m.dirs[p] = true
	}
	return nil
}

func (m *MemFS) OpenFile(name string, flag int, _ os.FileMode) (File, error) {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.live[name]
	if !ok {
		if flag&os.O_CREATE == 0 {
			return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		}
		if !m.dirs[path.Dir(name)] {
			return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		}
		f = &memFile{}
		m.live[name] = f
	} else if flag&os.O_EXCL != 0 && flag&os.O_CREATE != 0 {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrExist}
	}
	if flag&os.O_TRUNC != 0 {
		f.mu.Lock()
		f.data = nil
		f.mu.Unlock()
	}
	return &memHandle{f: f, name: name, appendOnly: flag&os.O_APPEND != 0}, nil
}

func (m *MemFS) ReadDir(name string) ([]os.DirEntry, error) {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.dirs[name] {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrNotExist}
	}
	seen := map[string]os.DirEntry{}
	for p := range m.live {
		if path.Dir(p) == name {
			seen[path.Base(p)] = memEntry{name: path.Base(p)}
		}
	}
	for d := range m.dirs {
		if d != name && path.Dir(d) == name {
			seen[path.Base(d)] = memEntry{name: path.Base(d), dir: true}
		}
	}
	out := make([]os.DirEntry, 0, len(seen))
	for _, e := range seen {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name() < out[j].Name() })
	return out, nil
}

func (m *MemFS) Remove(name string) error {
	name = clean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.live[name]; ok {
		delete(m.live, name)
		return nil
	}
	if m.dirs[name] {
		delete(m.dirs, name)
		return nil
	}
	return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
}

func (m *MemFS) Rename(oldpath, newpath string) error {
	oldpath, newpath = clean(oldpath), clean(newpath)
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.live[oldpath]
	if !ok {
		return &fs.PathError{Op: "rename", Path: oldpath, Err: fs.ErrNotExist}
	}
	delete(m.live, oldpath)
	m.live[newpath] = f
	return nil
}

func (m *MemFS) SyncDir(p string) error {
	p = clean(p)
	m.mu.Lock()
	defer m.mu.Unlock()
	for name := range m.durable {
		if path.Dir(name) == p {
			if _, ok := m.live[name]; !ok {
				delete(m.durable, name)
			}
		}
	}
	for name, f := range m.live {
		if path.Dir(name) == p {
			m.durable[name] = f
		}
	}
	return nil
}

// Crash returns the filesystem as it would look after a power loss: only
// synced file contents and only directory entries that were synced.
func (m *MemFS) Crash() *MemFS { return m.crash(nil) }

// CrashTorn is like Crash but, for files that were being appended to, keeps a
// random-length prefix of the unsynced tail, modelling a partially written
// final record.
func (m *MemFS) CrashTorn(rng *rand.Rand) *MemFS { return m.crash(rng) }

func (m *MemFS) crash(rng *rand.Rand) *MemFS {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := NewMemFS()
	for d := range m.dirs {
		n.dirs[d] = true
	}
	for name, f := range m.durable {
		f.mu.Lock()
		content := append([]byte(nil), f.durable...)
		if rng != nil && len(f.data) > len(f.durable) && bytes.HasPrefix(f.data, f.durable) {
			content = append(content, f.data[len(f.durable):len(f.durable)+rng.Intn(len(f.data)-len(f.durable)+1)]...)
		}
		f.mu.Unlock()
		nf := &memFile{data: content, durable: append([]byte(nil), content...)}
		n.live[name] = nf
		n.durable[name] = nf
	}
	return n
}

// Contents returns a copy of a live file's bytes (test helper).
func (m *MemFS) Contents(name string) ([]byte, bool) {
	m.mu.Lock()
	f, ok := m.live[clean(name)]
	m.mu.Unlock()
	if !ok {
		return nil, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.data...), true
}

// SetContents replaces a live file's bytes and marks them durable (test helper
// for planting corruption).
func (m *MemFS) SetContents(name string, data []byte) {
	m.mu.Lock()
	f, ok := m.live[clean(name)]
	m.mu.Unlock()
	if !ok {
		panic("SetContents: no such file " + name)
	}
	f.mu.Lock()
	f.data = append([]byte(nil), data...)
	f.durable = append([]byte(nil), data...)
	f.mu.Unlock()
}

type memEntry struct {
	name string
	dir  bool
}

func (e memEntry) Name() string { return e.name }
func (e memEntry) IsDir() bool  { return e.dir }
func (e memEntry) Type() fs.FileMode {
	if e.dir {
		return fs.ModeDir
	}
	return 0
}
func (e memEntry) Info() (fs.FileInfo, error) { return memInfo{name: e.name, dir: e.dir}, nil }

type memInfo struct {
	name string
	size int64
	dir  bool
}

func (i memInfo) Name() string { return i.name }
func (i memInfo) Size() int64  { return i.size }
func (i memInfo) Mode() fs.FileMode {
	if i.dir {
		return fs.ModeDir
	}
	return 0o644
}
func (i memInfo) ModTime() time.Time { return time.Time{} }
func (i memInfo) IsDir() bool        { return i.dir }
func (i memInfo) Sys() any           { return nil }

type memHandle struct {
	f          *memFile
	name       string
	pos        int64
	appendOnly bool
	closed     bool
}

var errClosed = errors.New("file closed")

func (h *memHandle) Read(p []byte) (int, error) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if h.pos >= int64(len(h.f.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.f.data[h.pos:])
	h.pos += int64(n)
	return n, nil
}

func (h *memHandle) ReadAt(p []byte, off int64) (int, error) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if off >= int64(len(h.f.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *memHandle) Write(p []byte) (int, error) {
	if h.closed {
		return 0, errClosed
	}
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if h.appendOnly {
		h.pos = int64(len(h.f.data))
	}
	if end := h.pos + int64(len(p)); end > int64(len(h.f.data)) {
		h.f.data = append(h.f.data, make([]byte, end-int64(len(h.f.data)))...)
	}
	copy(h.f.data[h.pos:], p)
	h.pos += int64(len(p))
	return len(p), nil
}

func (h *memHandle) Seek(offset int64, whence int) (int64, error) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	switch whence {
	case io.SeekStart:
		h.pos = offset
	case io.SeekCurrent:
		h.pos += offset
	case io.SeekEnd:
		h.pos = int64(len(h.f.data)) + offset
	}
	return h.pos, nil
}

func (h *memHandle) Sync() error {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	h.f.durable = append(h.f.durable[:0], h.f.data...)
	return nil
}

func (h *memHandle) Truncate(size int64) error {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if size <= int64(len(h.f.data)) {
		h.f.data = h.f.data[:size]
	} else {
		h.f.data = append(h.f.data, make([]byte, size-int64(len(h.f.data)))...)
	}
	return nil
}

func (h *memHandle) Stat() (os.FileInfo, error) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	return memInfo{name: path.Base(h.name), size: int64(len(h.f.data))}, nil
}

func (h *memHandle) Close() error { h.closed = true; return nil }
