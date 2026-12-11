//go:build unix

package main

import "syscall"

// raiseFileLimit lifts the soft open-file limit to the hard limit. Thousands
// of device connections need one descriptor each; the common default soft
// limit (256 on macOS, 1024 on many Linux hosts) is too low.
func raiseFileLimit() (uint64, error) {
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return 0, err
	}
	want := lim.Max
	if want > 1<<20 { // macOS reports RLIM_INFINITY; setrlimit rejects it
		want = 1 << 20
	}
	if lim.Cur < want {
		lim.Cur = want
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
			// macOS caps at kern.maxfilesperproc; fall back to a safe value.
			lim.Cur = 10240
			if err2 := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim); err2 != nil {
				return uint64(lim.Cur), err
			}
		}
	}
	return uint64(lim.Cur), nil
}
