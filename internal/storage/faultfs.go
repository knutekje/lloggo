package storage

import (
	"os"
	"sync"
)

// FaultFS wraps an FS and lets tests fail individual operations. Hook is
// called before every operation with its name and path; a non-nil error is
// returned to the caller instead of performing the operation.
//
// Operation names: "open", "mkdir", "readdir", "remove", "rename", "syncdir",
// and for files: "write", "sync", "truncate", "readat".
//
// A *ShortWrite error makes a "write" persist only the first N bytes before
// failing, modelling a disk that fills up mid-record.
type FaultFS struct {
	FS
	mu   sync.Mutex
	Hook func(op, path string) error
}

// ShortWrite is returned by a Hook to simulate a partial write.
type ShortWrite struct {
	N   int
	Err error
}

func (e *ShortWrite) Error() string { return "short write: " + e.Err.Error() }

func (f *FaultFS) hook(op, path string) error {
	f.mu.Lock()
	h := f.Hook
	f.mu.Unlock()
	if h == nil {
		return nil
	}
	return h(op, path)
}

// SetHook replaces the hook safely while the store is running.
func (f *FaultFS) SetHook(h func(op, path string) error) {
	f.mu.Lock()
	f.Hook = h
	f.mu.Unlock()
}

func (f *FaultFS) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	if err := f.hook("open", name); err != nil {
		return nil, err
	}
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: file, fs: f, name: name}, nil
}

func (f *FaultFS) MkdirAll(p string, perm os.FileMode) error {
	if err := f.hook("mkdir", p); err != nil {
		return err
	}
	return f.FS.MkdirAll(p, perm)
}

func (f *FaultFS) ReadDir(name string) ([]os.DirEntry, error) {
	if err := f.hook("readdir", name); err != nil {
		return nil, err
	}
	return f.FS.ReadDir(name)
}

func (f *FaultFS) Remove(name string) error {
	if err := f.hook("remove", name); err != nil {
		return err
	}
	return f.FS.Remove(name)
}

func (f *FaultFS) Rename(a, b string) error {
	if err := f.hook("rename", a); err != nil {
		return err
	}
	return f.FS.Rename(a, b)
}

func (f *FaultFS) SyncDir(p string) error {
	if err := f.hook("syncdir", p); err != nil {
		return err
	}
	return f.FS.SyncDir(p)
}

type faultFile struct {
	File
	fs   *FaultFS
	name string
}

func (f *faultFile) Write(p []byte) (int, error) {
	if err := f.fs.hook("write", f.name); err != nil {
		if sw, ok := err.(*ShortWrite); ok {
			n := sw.N
			if n > len(p) {
				n = len(p)
			}
			n, _ = f.File.Write(p[:n])
			return n, sw.Err
		}
		return 0, err
	}
	return f.File.Write(p)
}

func (f *faultFile) Sync() error {
	if err := f.fs.hook("sync", f.name); err != nil {
		return err
	}
	return f.File.Sync()
}

func (f *faultFile) Truncate(size int64) error {
	if err := f.fs.hook("truncate", f.name); err != nil {
		return err
	}
	return f.File.Truncate(size)
}

func (f *faultFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.fs.hook("readat", f.name); err != nil {
		return 0, err
	}
	return f.File.ReadAt(p, off)
}
