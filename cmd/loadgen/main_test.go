package main

import (
	"math"
	"testing"
)

func TestParseCPUTime(t *testing.T) {
	for in, want := range map[string]float64{
		"0:01.50":    1.5,    // macOS
		"12:34.56":   754.56, // macOS
		"00:00:07":   7,      // Linux
		"01:02:03":   3723,   // Linux
		"2-00:00:01": 172801, // Linux with days
	} {
		got, err := parseCPUTime(in)
		if err != nil || math.Abs(got-want) > 1e-9 {
			t.Errorf("%q: got %v, %v want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "abc", "1:xx", "x-1:00"} {
		if _, err := parseCPUTime(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestParseProc(t *testing.T) {
	// comm contains spaces and a ')' to prove parsing resumes after the LAST ')'.
	stat := "42 (my (weird) proc) S 1 42 42 0 -1 4194560 100 0 0 0 150 50 0 0 20 0 8 0 1000 1000 1000 18446744073709551615"
	status := "Name:\tx\nVmRSS:\t  20480 kB\nThreads:\t8\n"
	s, err := parseProc(stat, status)
	if err != nil {
		t.Fatal(err)
	}
	if s.cpuSec != 2.0 || s.rssMB != 20 { // (150+50)/100 ticks, 20480kB = 20MB
		t.Fatalf("%+v", s)
	}
	for _, c := range [][2]string{{"", status}, {"1 (x) S 1", status}, {stat, "no rss here"}, {"1 (x) S 1 1 1 0 -1 0 0 0 0 0 a b 0 0", status}} {
		if _, err := parseProc(c[0], c[1]); err == nil {
			t.Errorf("accepted bad input %q", c[0])
		}
	}
}
