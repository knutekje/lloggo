// Command loadgen simulates IoT devices against a running lloggo server and,
// given the server's pid, checks that it stays inside a resource budget.
//
// Each simulated device keeps one connection, subscribes to its own topic and
// publishes one message per interval, so N devices produce N topics each
// receiving 1 message per interval, every message delivered to one
// subscriber. The reference budget is 2000 topics at 1 msg/s within 2 GB RAM
// and about 1 GHz of CPU.
package main

import (
	"bufio"
	"encoding/binary"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/knutekje/lloggo/internal/protocol"
)

type stats struct {
	mu        sync.Mutex
	latencies []time.Duration

	sent, acked, received, errs atomic.Int64
}

func main() {
	addr := flag.String("addr", "127.0.0.1:6020", "server address")
	topics := flag.Int("topics", 2000, "number of simulated devices / topics")
	interval := flag.Duration("interval", time.Second, "publish interval per topic")
	payloadSize := flag.Int("payload", 256, "payload size in bytes (min 8)")
	duration := flag.Duration("duration", 60*time.Second, "measured run time")
	warmup := flag.Duration("warmup", 5*time.Second, "time after connect before measuring starts")
	pid := flag.Int("pid", 0, "server pid to sample RSS/CPU from (0 = skip resource checks)")
	maxRSS := flag.Float64("max-rss-mb", 2048, "fail if server peak RSS exceeds this")
	maxCPU := flag.Float64("max-cpu", 0.33, "fail if server average CPU exceeds this many cores (0.33 core on a ~3GHz CPU is about 1GHz)")
	flag.Parse()
	if *payloadSize < 8 {
		*payloadSize = 8
	}
	raiseFileLimit()

	st := &stats{}
	var measuring atomic.Bool
	stop := make(chan struct{})
	var wg sync.WaitGroup

	fmt.Printf("connecting %d devices to %s ...\n", *topics, *addr)
	conns := make([]net.Conn, 0, *topics)
	for i := 0; i < *topics; i++ {
		nc, err := dialWithRetry(*addr)
		if err != nil {
			fatalf("device %d: %v", i, err)
		}
		conns = append(conns, nc)
		br := bufio.NewReaderSize(nc, 2048)
		topic := fmt.Sprintf("loadtest/dev/%d", i)
		if err := subscribe(nc, br, topic); err != nil {
			fatalf("device %d subscribe: %v", i, err)
		}
		wg.Add(2)
		go func() { defer wg.Done(); readLoop(br, st, &measuring) }()
		go func(i int) {
			defer wg.Done()
			publishLoop(nc, topic, *interval, *payloadSize, rand.New(rand.NewSource(int64(i))), st, &measuring, stop)
		}(i)
	}
	fmt.Printf("connected; warming up %s\n", *warmup)
	time.Sleep(*warmup)

	var s0 sample
	if *pid != 0 {
		s0 = mustSample(*pid)
	}
	measuring.Store(true)
	start := time.Now()
	peakRSS := s0.rssMB
	tick := time.NewTicker(time.Second)
	for time.Since(start) < *duration {
		<-tick.C
		if *pid != 0 {
			if s := mustSample(*pid); s.rssMB > peakRSS {
				peakRSS = s.rssMB
			}
		}
	}
	tick.Stop()
	elapsed := time.Since(start)
	var s1 sample
	if *pid != 0 {
		s1 = mustSample(*pid)
	}
	close(stop)
	time.Sleep(500 * time.Millisecond) // let the last deliveries land
	measuring.Store(false)
	for _, c := range conns {
		c.Close()
	}
	wg.Wait()

	report(st, elapsed, *topics, *interval)
	failed := false
	if st.errs.Load() > 0 || st.received.Load() < st.acked.Load() {
		fmt.Printf("FAIL: errors=%d, delivered %d of %d acked messages\n", st.errs.Load(), st.received.Load(), st.acked.Load())
		failed = true
	}
	if *pid != 0 {
		cpu := (s1.cpuSec - s0.cpuSec) / elapsed.Seconds()
		fmt.Printf("server peak RSS: %.1f MB (budget %.0f)\n", peakRSS, *maxRSS)
		fmt.Printf("server avg CPU:  %.3f cores (budget %.2f)\n", cpu, *maxCPU)
		if peakRSS > *maxRSS {
			fmt.Println("FAIL: memory budget exceeded")
			failed = true
		}
		if cpu > *maxCPU {
			fmt.Println("FAIL: CPU budget exceeded")
			failed = true
		}
	}
	if failed {
		os.Exit(1)
	}
	fmt.Println("PASS")
}

func fatalf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "loadgen: "+format+"\n", a...)
	os.Exit(2)
}

func dialWithRetry(addr string) (net.Conn, error) {
	var err error
	for i := 0; i < 50; i++ {
		var c net.Conn
		if c, err = net.Dial("tcp", addr); err == nil {
			return c, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return nil, err
}

func subscribe(nc net.Conn, br *bufio.Reader, topic string) error {
	body, _ := protocol.SubscribeBody{Topic: topic}.Marshal()
	if err := protocol.WriteFrame(nc, protocol.Frame{Cmd: protocol.CmdSubscribe, ID: 1, Body: body}); err != nil {
		return err
	}
	f, err := protocol.ReadFrame(br, protocol.DefaultMaxFrame)
	if err != nil {
		return err
	}
	if f.Cmd != protocol.CmdOK {
		return fmt.Errorf("unexpected reply %v", f.Cmd)
	}
	return nil
}

func publishLoop(nc net.Conn, topic string, interval time.Duration, size int, rng *rand.Rand, st *stats, measuring *atomic.Bool, stop <-chan struct{}) {
	// Random phase so devices do not all fire in the same instant.
	select {
	case <-time.After(time.Duration(rng.Int63n(int64(interval)))):
	case <-stop:
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	payload := make([]byte, size)
	rng.Read(payload)
	id := uint32(1)
	for {
		id++
		binary.BigEndian.PutUint64(payload, uint64(time.Now().UnixNano()))
		body, _ := protocol.PublishBody{Topic: topic, Payload: payload}.Marshal()
		if err := protocol.WriteFrame(nc, protocol.Frame{Cmd: protocol.CmdPublish, ID: id, Body: body}); err != nil {
			return
		}
		if measuring.Load() {
			st.sent.Add(1)
		}
		select {
		case <-t.C:
		case <-stop:
			return
		}
	}
}

func readLoop(br *bufio.Reader, st *stats, measuring *atomic.Bool) {
	for {
		f, err := protocol.ReadFrame(br, protocol.DefaultMaxFrame)
		if err != nil {
			return
		}
		if !measuring.Load() {
			continue
		}
		switch f.Cmd {
		case protocol.CmdOK:
			st.acked.Add(1)
		case protocol.CmdMessage:
			var m protocol.MessageBody
			if m.Unmarshal(f.Body) != nil || len(m.Payload) < 8 {
				st.errs.Add(1)
				continue
			}
			lat := time.Since(time.Unix(0, int64(binary.BigEndian.Uint64(m.Payload))))
			st.received.Add(1)
			st.mu.Lock()
			st.latencies = append(st.latencies, lat)
			st.mu.Unlock()
		case protocol.CmdErr:
			st.errs.Add(1)
		}
	}
}

func report(st *stats, elapsed time.Duration, topics int, interval time.Duration) {
	st.mu.Lock()
	l := append([]time.Duration(nil), st.latencies...)
	st.mu.Unlock()
	sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
	pct := func(p float64) time.Duration {
		if len(l) == 0 {
			return 0
		}
		return l[int(float64(len(l)-1)*p)]
	}
	fmt.Printf("\n%d topics @ 1 msg/%s for %s\n", topics, interval, elapsed.Round(time.Second))
	fmt.Printf("sent=%d acked=%d delivered=%d errors=%d (%.0f msg/s)\n",
		st.sent.Load(), st.acked.Load(), st.received.Load(), st.errs.Load(), float64(st.received.Load())/elapsed.Seconds())
	fmt.Printf("publish->deliver latency: p50=%s p99=%s max=%s\n", pct(0.5), pct(0.99), pct(1))
}

type sample struct {
	rssMB  float64
	cpuSec float64
}

func mustSample(pid int) sample {
	if s, err := procSample(pid); err == nil {
		return s
	}
	out, err := exec.Command("ps", "-o", "rss=", "-o", "time=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		fatalf("sampling pid %d: %v", pid, err)
	}
	fields := strings.Fields(string(out))
	if len(fields) != 2 {
		fatalf("unexpected ps output %q", out)
	}
	kb, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		fatalf("parse rss %q: %v", fields[0], err)
	}
	cpu, err := parseCPUTime(fields[1])
	if err != nil {
		fatalf("parse cpu time %q: %v", fields[1], err)
	}
	return sample{rssMB: kb / 1024, cpuSec: cpu}
}

// procSample reads RSS and CPU time from /proc (Linux). It has 10ms CPU
// resolution, unlike ps, and needs no external tools in a minimal container.
func procSample(pid int) (sample, error) {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return sample{}, err
	}
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return sample{}, err
	}
	return parseProc(string(stat), string(status))
}

func parseProc(stat, status string) (sample, error) {
	// The command name (field 2) may contain spaces; fields resume after the
	// last ')'. After it, field 3 is state, so utime (14) and stime (15) are
	// at indexes 11 and 12.
	i := strings.LastIndexByte(stat, ')')
	if i < 0 {
		return sample{}, fmt.Errorf("malformed stat")
	}
	f := strings.Fields(stat[i+1:])
	if len(f) < 13 {
		return sample{}, fmt.Errorf("short stat")
	}
	ut, err1 := strconv.ParseFloat(f[11], 64)
	st, err2 := strconv.ParseFloat(f[12], 64)
	if err1 != nil || err2 != nil {
		return sample{}, fmt.Errorf("bad cpu ticks")
	}
	const userHZ = 100
	for _, line := range strings.Split(status, "\n") {
		if v, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			kb, err := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 64)
			if err != nil {
				return sample{}, err
			}
			return sample{rssMB: kb / 1024, cpuSec: (ut + st) / userHZ}, nil
		}
	}
	return sample{}, fmt.Errorf("no VmRSS")
}

// parseCPUTime handles ps formats: "M:SS.ss" (macOS), "HH:MM:SS" and
// "D-HH:MM:SS" (Linux).
func parseCPUTime(s string) (float64, error) {
	days := 0.0
	if i := strings.IndexByte(s, '-'); i >= 0 {
		d, err := strconv.ParseFloat(s[:i], 64)
		if err != nil {
			return 0, err
		}
		days, s = d, s[i+1:]
	}
	total := 0.0
	for _, part := range strings.Split(s, ":") {
		v, err := strconv.ParseFloat(part, 64)
		if err != nil {
			return 0, err
		}
		total = total*60 + v
	}
	return days*86400 + total, nil
}

func raiseFileLimit() {
	var lim syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim) != nil {
		return
	}
	for _, want := range []uint64{1 << 20, 65536, 10240} {
		l := lim
		l.Cur = want
		if l.Cur > l.Max && l.Max != 0 {
			l.Cur = l.Max
		}
		if syscall.Setrlimit(syscall.RLIMIT_NOFILE, &l) == nil {
			return
		}
	}
}
