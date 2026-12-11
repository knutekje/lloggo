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
		"LLOGGO_SUBSCRIBER_BUFFER=64",
		"LLOGGO_READ_BUFFER=2048",
		"LLOGGO_IDLE_TIMEOUT=5m",
		"LLOGGO_WRITE_TIMEOUT=2s",
		"LLOGGO_SHUTDOWN_GRACE=25s",
		"LLOGGO_LOG_LEVEL=debug",
		"LLOGGO_ADMIN_ADDR=127.0.0.1:9191",
		"LLOGGO_PPROF=true",
	})
	if err != nil || len(unknown) != 0 {
		t.Fatalf("%v %v", err, unknown)
	}
	want := Config{
		Addr: "0.0.0.0:7000", MaxFrame: 65536, SubscriberBuffer: 64, ReadBuffer: 2048,
		IdleTimeout: 5 * time.Minute, WriteTimeout: 2 * time.Second, ShutdownGrace: 25 * time.Second,
		LogLevel: slog.LevelDebug, AdminAddr: "127.0.0.1:9191", Pprof: true,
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
		"LLOGGO_SUBSCRIBER_BUFFER=0",
		"LLOGGO_READ_BUFFER=1",
		"LLOGGO_IDLE_TIMEOUT=soon",
		"LLOGGO_IDLE_TIMEOUT=-1s",
		"LLOGGO_WRITE_TIMEOUT=0s",
		"LLOGGO_SHUTDOWN_GRACE=ten",
		"LLOGGO_LOG_LEVEL=loud",
		"LLOGGO_ADMIN_ADDR=nope",
		"LLOGGO_PPROF=maybe",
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
		Addr: "127.0.0.1:1", MaxFrame: 2048, SubscriberBuffer: 3, ReadBuffer: 600,
		IdleTimeout: 90 * time.Second, WriteTimeout: 1500 * time.Millisecond,
		ShutdownGrace: 0, LogLevel: slog.LevelError, AdminAddr: "", Pprof: true,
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
