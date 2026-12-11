package config

import (
	"flag"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestDefaultsWhenEnvironmentEmpty(t *testing.T) {
	got, unknown, err := FromEnviron(Default(), nil)
	if err != nil || len(unknown) != 0 {
		t.Fatalf("%v %v", err, unknown)
	}
	if got != Default() {
		t.Fatalf("got %+v", got)
	}
}

func TestFromEnvironAppliesEverySetting(t *testing.T) {
	got, unknown, err := FromEnviron(Default(), []string{
		"PATH=/bin",
		"LLOGGO_ADDR=0.0.0.0:7000",
		"LLOGGO_MAX_FRAME=65536",
		"LLOGGO_READ_BUFFER=2048",
		"LLOGGO_IDLE_TIMEOUT=5m",
		"LLOGGO_WRITE_TIMEOUT=2s",
		"LLOGGO_SHUTDOWN_GRACE=25s",
		"LLOGGO_LOG_LEVEL=debug",
		"LLOGGO_ADMIN_ADDR=127.0.0.1:9191",
		"LLOGGO_PPROF=true",
		"LLOGGO_DATA_DIR=/var/lib/lloggo",
		"LLOGGO_SEGMENT_SIZE=16Mi",
		"LLOGGO_JOURNAL_SEGMENT_SIZE=64MiB",
		"LLOGGO_COMMIT_WINDOW=5ms",
		"LLOGGO_FLUSH_INTERVAL=2s",
		"LLOGGO_CHECKPOINT_INTERVAL=1m",
		"LLOGGO_RETENTION_AGE=168h",
		"LLOGGO_RETENTION_BYTES=2Gi",
		"LLOGGO_MAX_PENDING_BYTES=128Mi",
	})
	if err != nil || len(unknown) != 0 {
		t.Fatalf("%v %v", err, unknown)
	}
	want := Config{
		Addr: "0.0.0.0:7000", MaxFrame: 65536, ReadBuffer: 2048,
		IdleTimeout: 5 * time.Minute, WriteTimeout: 2 * time.Second, ShutdownGrace: 25 * time.Second,
		LogLevel: slog.LevelDebug, AdminAddr: "127.0.0.1:9191", Pprof: true,
		DataDir: "/var/lib/lloggo", SegmentSize: 16 << 20, JournalSegmentSize: 64 << 20,
		CommitWindow: 5 * time.Millisecond, FlushInterval: 2 * time.Second, CheckpointInterval: time.Minute,
		RetentionAge: 168 * time.Hour, RetentionBytes: 2 << 30, MaxPendingBytes: 128 << 20,
	}
	if got != want {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

func TestInvalidValuesAreErrorsNotSilentDefaults(t *testing.T) {
	bad := []string{
		"LLOGGO_ADDR=not-an-address",
		"LLOGGO_ADDR=",
		"LLOGGO_MAX_FRAME=abc",
		"LLOGGO_MAX_FRAME=10",
		"LLOGGO_MAX_FRAME=-1",
		"LLOGGO_MAX_FRAME=99999999999",
		"LLOGGO_READ_BUFFER=1",
		"LLOGGO_IDLE_TIMEOUT=soon",
		"LLOGGO_IDLE_TIMEOUT=-1s",
		"LLOGGO_WRITE_TIMEOUT=0s",
		"LLOGGO_SHUTDOWN_GRACE=ten",
		"LLOGGO_LOG_LEVEL=loud",
		"LLOGGO_ADMIN_ADDR=nope",
		"LLOGGO_PPROF=maybe",
		"LLOGGO_DATA_DIR=",
		"LLOGGO_SEGMENT_SIZE=1Ki",
		"LLOGGO_SEGMENT_SIZE=lots",
		"LLOGGO_SEGMENT_SIZE=-5Mi",
		"LLOGGO_JOURNAL_SEGMENT_SIZE=10",
		"LLOGGO_COMMIT_WINDOW=5s",
		"LLOGGO_COMMIT_WINDOW=-1ms",
		"LLOGGO_FLUSH_INTERVAL=1ms",
		"LLOGGO_CHECKPOINT_INTERVAL=48h",
		"LLOGGO_RETENTION_AGE=-1h",
		"LLOGGO_RETENTION_BYTES=x",
		"LLOGGO_MAX_PENDING_BYTES=1",
	}
	for _, kv := range bad {
		_, _, err := FromEnviron(Default(), []string{kv})
		if err == nil {
			t.Errorf("%s accepted", kv)
			continue
		}
		if name, _, _ := strings.Cut(kv, "="); !strings.Contains(err.Error(), name) {
			t.Errorf("error for %s does not name the variable: %v", kv, err)
		}
	}
}

func TestAdminCanBeDisabledWithEmptyAddress(t *testing.T) {
	got, _, err := FromEnviron(Default(), []string{"LLOGGO_ADMIN_ADDR="})
	if err != nil || got.AdminAddr != "" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestZeroAllowedWhereDocumented(t *testing.T) {
	for _, kv := range []string{"LLOGGO_IDLE_TIMEOUT=0s", "LLOGGO_SHUTDOWN_GRACE=0s"} {
		if _, _, err := FromEnviron(Default(), []string{kv}); err != nil {
			t.Errorf("%s: %v", kv, err)
		}
	}
}

func TestUnknownVariablesReportedButServiceLinksIgnored(t *testing.T) {
	_, unknown, err := FromEnviron(Default(), []string{
		"LLOGGO_ADRR=:1",    // typo: must be reported
		"LLOGGO_LOGLEVEL=x", // typo: must be reported
		"LLOGGO_URL=lloggo://h",
		// Injected by Kubernetes for a Service called "lloggo":
		"LLOGGO_SERVICE_HOST=10.0.0.1",
		"LLOGGO_SERVICE_PORT=6020",
		"LLOGGO_PORT=tcp://10.0.0.1:6020",
		"LLOGGO_PORT_6020_TCP=tcp://10.0.0.1:6020",
		"LLOGGO_PORT_6020_TCP_ADDR=10.0.0.1",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"LLOGGO_ADRR", "LLOGGO_LOGLEVEL", "LLOGGO_URL"}
	if strings.Join(unknown, ",") != strings.Join(want, ",") {
		t.Fatalf("unknown = %v, want %v", unknown, want)
	}
}

func TestFlagsOverrideEnvironment(t *testing.T) {
	cfg, _, err := FromEnviron(Default(), []string{"LLOGGO_ADDR=:7000", "LLOGGO_LOG_LEVEL=warn"})
	if err != nil {
		t.Fatal(err)
	}
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	BindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-addr", ":8000", "-idle-timeout", "1m"}); err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8000" || cfg.IdleTimeout != time.Minute || cfg.LogLevel != slog.LevelWarn {
		t.Fatalf("%+v", cfg)
	}
	if err := fs.Parse([]string{"-max-frame", "5"}); err == nil {
		t.Fatal("invalid flag value accepted")
	}
}

func TestOptionsTableIsConsistent(t *testing.T) {
	envs, flags := map[string]bool{}, map[string]bool{}
	for _, o := range Options {
		if !strings.HasPrefix(o.Env, EnvPrefix) || o.Flag == "" || o.Help == "" || o.set == nil || o.get == nil {
			t.Errorf("incomplete option %+v", o)
		}
		if envs[o.Env] || flags[o.Flag] {
			t.Errorf("duplicate option %s / %s", o.Env, o.Flag)
		}
		envs[o.Env], flags[o.Flag] = true, true
	}
}

// Every option must survive Config -> Env() -> FromEnviron unchanged, which
// proves that get and set agree and that rendered manifests are loadable.
func TestEnvRoundTrip(t *testing.T) {
	cfgs := []Config{Default(), {
		Addr: "127.0.0.1:1", MaxFrame: 2048, ReadBuffer: 600,
		IdleTimeout: 90 * time.Second, WriteTimeout: 1500 * time.Millisecond,
		ShutdownGrace: 0, LogLevel: slog.LevelError, AdminAddr: "", Pprof: true,
		DataDir: "/d", SegmentSize: 65536, JournalSegmentSize: 1 << 20, CommitWindow: 0,
		FlushInterval: 10 * time.Millisecond, CheckpointInterval: 100 * time.Millisecond,
		RetentionAge: time.Hour, RetentionBytes: 0, MaxPendingBytes: 1 << 20,
	}}
	for _, in := range cfgs {
		var environ []string
		for k, v := range in.Env() {
			environ = append(environ, k+"="+v)
		}
		out, unknown, err := FromEnviron(Default(), environ)
		if err != nil || len(unknown) != 0 {
			t.Fatalf("%v %v", err, unknown)
		}
		if out != in {
			t.Fatalf("round trip\n got %+v\nwant %+v", out, in)
		}
	}
	if len(Default().Env()) != len(Options) {
		t.Fatal("Env() does not cover every option")
	}
}

func TestLogValueListsEveryOption(t *testing.T) {
	v := Default().LogValue().Group()
	if len(v) != len(Options) {
		t.Fatalf("%d attrs for %d options", len(v), len(Options))
	}
}

func TestParseBytes(t *testing.T) {
	for in, want := range map[string]int64{
		"0": 0, "1048576": 1 << 20, "8Mi": 8 << 20, "8MiB": 8 << 20, "8MB": 8 << 20, "8M": 8 << 20,
		"512Ki": 512 << 10, "512KiB": 512 << 10, "1Gi": 1 << 30, "1G": 1 << 30, "100B": 100, " 2 Mi ": 2 << 20,
	} {
		if got, err := parseBytes(in); err != nil || got != want {
			t.Errorf("%q: got %d, %v want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "Mi", "-1", "-1Mi", "1.5Gi", "ten", "9999999999999Gi", "1Ti"} {
		if got, err := parseBytes(in); err == nil {
			t.Errorf("%q accepted as %d", in, got)
		}
	}
}

func TestStorageOptionsMapping(t *testing.T) {
	c := Default()
	c.CommitWindow = 0
	o := c.StorageOptions(nil)
	if o.CommitWindow >= 0 || o.Dir != c.DataDir || o.MaxRecordBytes < c.MaxFrame {
		t.Fatalf("unexpected options: %+v", o)
	}
	c.CommitWindow = 7 * time.Millisecond
	if got := c.StorageOptions(nil).CommitWindow; got != 7*time.Millisecond {
		t.Fatalf("window = %v", got)
	}
}
