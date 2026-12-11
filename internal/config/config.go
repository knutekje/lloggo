// Package config defines the server's configuration.
//
// There is deliberately no config file. Everything is set through LLOGGO_*
// environment variables, which map directly onto Kubernetes env/envFrom
// (ConfigMap, Secret), Helm values and Terraform; command-line flags exist
// only as local-development overrides. Precedence: flag > environment >
// built-in default.
//
// Every setting is declared once in the options table below, which drives
// environment parsing, flag registration, the generated documentation and the
// tests that keep all of them consistent.
package config

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/knutekje/lloggo/internal/protocol"
	"github.com/knutekje/lloggo/internal/storage"
)

const EnvPrefix = "LLOGGO_"

// Config is the complete server configuration.
type Config struct {
	Addr          string        // TCP listen address
	MaxFrame      uint32        // largest accepted frame, bytes
	ReadBuffer    int           // per-connection read buffer, bytes
	IdleTimeout   time.Duration // disconnect silent clients; 0 disables
	WriteTimeout  time.Duration // per-write timeout towards a client
	ShutdownGrace time.Duration // time allowed for graceful shutdown
	LogLevel      slog.Level
	AdminAddr     string // HTTP listen address for /metrics and probes; empty disables
	Pprof         bool   // serve /debug/pprof on the admin address

	DataDir            string        // where the journal and topic logs live
	SegmentSize        int64         // roll topic segment files at this size
	JournalSegmentSize int64         // roll journal files at this size
	CommitWindow       time.Duration // group-commit batching window; 0 commits immediately
	FlushInterval      time.Duration // move committed records into topic files
	CheckpointInterval time.Duration // fsync topic files and trim the journal
	RetentionAge       time.Duration // delete data older than this; 0 keeps forever
	RetentionBytes     int64         // per-topic size cap; 0 = unlimited
	MaxPendingBytes    int64         // refuse writes beyond this much unflushed data
}

// Default returns the built-in defaults.
func Default() Config {
	return Config{
		Addr:          ":6020",
		MaxFrame:      protocol.DefaultMaxFrame,
		ReadBuffer:    4096,
		IdleTimeout:   0,
		WriteTimeout:  10 * time.Second,
		ShutdownGrace: 10 * time.Second,
		LogLevel:      slog.LevelInfo,
		AdminAddr:     ":9090",
		Pprof:         false,

		DataDir:            "data",
		SegmentSize:        8 << 20,
		JournalSegmentSize: 32 << 20,
		CommitWindow:       5 * time.Millisecond,
		FlushInterval:      5 * time.Second,
		CheckpointInterval: 30 * time.Second,
		RetentionAge:       0,
		RetentionBytes:     0,
		MaxPendingBytes:    64 << 20,
	}
}

// Option describes one setting.
type Option struct {
	Env  string // environment variable, e.g. LLOGGO_ADDR
	Flag string // flag name, e.g. addr
	Help string
	set  func(*Config, string) error
	get  func(Config) string
}

func uintOpt(name string, min, max uint64, field func(*Config) *uint64) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return fmt.Errorf("%s: %q is not a non-negative integer", name, v)
		}
		if n < min || n > max {
			return fmt.Errorf("%s: %d out of range [%d, %d]", name, n, min, max)
		}
		*field(c) = n
		return nil
	}
}

func durOpt(name string, allowZero bool, field func(*Config) *time.Duration) func(*Config, string) error {
	return func(c *Config, v string) error {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%s: %q is not a duration like 500ms or 30s", name, v)
		}
		if d < 0 || (d == 0 && !allowZero) {
			return fmt.Errorf("%s: %s must be %s", name, d, map[bool]string{true: ">= 0", false: "> 0"}[allowZero])
		}
		*field(c) = d
		return nil
	}
}

// parseBytes accepts a plain byte count or a count with a unit. Both the
// Kubernetes spellings (Ki, Mi, Gi) and the common ones (KiB, MiB, GiB, KB,
// MB, GB, B) are understood; K/M/G are binary multiples like Ki/Mi/Gi, to
// match what people write in resource manifests.
func parseBytes(v string) (int64, error) {
	v = strings.TrimSpace(v)
	units := []struct {
		suffix string
		mult   int64
	}{
		{"KiB", 1 << 10}, {"MiB", 1 << 20}, {"GiB", 1 << 30},
		{"KB", 1 << 10}, {"MB", 1 << 20}, {"GB", 1 << 30},
		{"Ki", 1 << 10}, {"Mi", 1 << 20}, {"Gi", 1 << 30},
		{"K", 1 << 10}, {"M", 1 << 20}, {"G", 1 << 30},
		{"B", 1},
	}
	mult := int64(1)
	for _, u := range units {
		if strings.HasSuffix(v, u.suffix) {
			v, mult = strings.TrimSpace(strings.TrimSuffix(v, u.suffix)), u.mult
			break
		}
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 || n > (1<<62)/mult {
		return 0, fmt.Errorf("%q is not a size like 8Mi, 512KiB or 1048576", v)
	}
	return n * mult, nil
}

func sizeOpt(name string, min, max int64, field func(*Config) *int64) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := parseBytes(v)
		if err != nil {
			return fmt.Errorf("%s: %v", name, err)
		}
		if n < min || n > max {
			return fmt.Errorf("%s: %d out of range [%d, %d]", name, n, min, max)
		}
		*field(c) = n
		return nil
	}
}

func rangedDur(name string, min, max time.Duration, field func(*Config) *time.Duration) func(*Config, string) error {
	return func(c *Config, v string) error {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%s: %q is not a duration like 500ms or 30s", name, v)
		}
		if d < min || d > max {
			return fmt.Errorf("%s: %s out of range [%s, %s]", name, d, min, max)
		}
		*field(c) = d
		return nil
	}
}

// Options is the single source of truth for every setting.
var Options = []Option{
	{
		Env: EnvPrefix + "ADDR", Flag: "addr",
		Help: "TCP listen address, host:port",
		set: func(c *Config, v string) error {
			if _, _, err := net.SplitHostPort(v); err != nil {
				return fmt.Errorf("addr: %q is not host:port: %v", v, err)
			}
			c.Addr = v
			return nil
		},
		get: func(c Config) string { return c.Addr },
	},
	{
		Env: EnvPrefix + "MAX_FRAME", Flag: "max-frame",
		Help: "largest accepted frame in bytes (1024..268435456)",
		set: func(c *Config, v string) error {
			var n uint64
			if err := uintOpt("max-frame", 1024, 256<<20, func(*Config) *uint64 { return &n })(c, v); err != nil {
				return err
			}
			c.MaxFrame = uint32(n)
			return nil
		},
		get: func(c Config) string { return strconv.FormatUint(uint64(c.MaxFrame), 10) },
	},
	{
		Env: EnvPrefix + "READ_BUFFER", Flag: "read-buffer",
		Help: "per-connection read buffer in bytes (512..1048576)",
		set: func(c *Config, v string) error {
			var n uint64
			if err := uintOpt("read-buffer", 512, 1<<20, func(*Config) *uint64 { return &n })(c, v); err != nil {
				return err
			}
			c.ReadBuffer = int(n)
			return nil
		},
		get: func(c Config) string { return strconv.Itoa(c.ReadBuffer) },
	},
	{
		Env: EnvPrefix + "IDLE_TIMEOUT", Flag: "idle-timeout",
		Help: "disconnect clients silent for this long; 0 disables",
		set:  durOpt("idle-timeout", true, func(c *Config) *time.Duration { return &c.IdleTimeout }),
		get:  func(c Config) string { return c.IdleTimeout.String() },
	},
	{
		Env: EnvPrefix + "WRITE_TIMEOUT", Flag: "write-timeout",
		Help: "per-write timeout towards a client",
		set:  durOpt("write-timeout", false, func(c *Config) *time.Duration { return &c.WriteTimeout }),
		get:  func(c Config) string { return c.WriteTimeout.String() },
	},
	{
		Env: EnvPrefix + "SHUTDOWN_GRACE", Flag: "shutdown-grace",
		Help: "time allowed for graceful shutdown (keep below the pod's terminationGracePeriodSeconds)",
		set:  durOpt("shutdown-grace", true, func(c *Config) *time.Duration { return &c.ShutdownGrace }),
		get:  func(c Config) string { return c.ShutdownGrace.String() },
	},
	{
		Env: EnvPrefix + "LOG_LEVEL", Flag: "log-level",
		Help: "debug, info, warn or error",
		set: func(c *Config, v string) error {
			var l slog.Level
			if err := l.UnmarshalText([]byte(strings.TrimSpace(v))); err != nil {
				return fmt.Errorf("log-level: %q is not debug, info, warn or error", v)
			}
			c.LogLevel = l
			return nil
		},
		get: func(c Config) string { return strings.ToLower(c.LogLevel.String()) },
	},
	{
		Env: EnvPrefix + "ADMIN_ADDR", Flag: "admin-addr",
		Help: "HTTP address serving /metrics, /livez and /readyz; empty disables",
		set: func(c *Config, v string) error {
			if v != "" {
				if _, _, err := net.SplitHostPort(v); err != nil {
					return fmt.Errorf("admin-addr: %q is not host:port: %v", v, err)
				}
			}
			c.AdminAddr = v
			return nil
		},
		get: func(c Config) string { return c.AdminAddr },
	},
	{
		Env: EnvPrefix + "PPROF", Flag: "pprof",
		Help: "serve /debug/pprof on the admin address (true or false)",
		set: func(c *Config, v string) error {
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				return fmt.Errorf("pprof: %q is not true or false", v)
			}
			c.Pprof = b
			return nil
		},
		get: func(c Config) string { return strconv.FormatBool(c.Pprof) },
	},
	{
		Env: EnvPrefix + "DATA_DIR", Flag: "data-dir",
		Help: "directory for the journal and topic logs; mount a persistent volume here",
		set: func(c *Config, v string) error {
			if strings.TrimSpace(v) == "" {
				return errors.New("data-dir must not be empty")
			}
			c.DataDir = v
			return nil
		},
		get: func(c Config) string { return c.DataDir },
	},
	{
		Env: EnvPrefix + "SEGMENT_SIZE", Flag: "segment-size",
		Help: "roll topic segment files at this size, e.g. 8Mi (64Ki..1Gi)",
		set:  sizeOpt("segment-size", 64<<10, 1<<30, func(c *Config) *int64 { return &c.SegmentSize }),
		get:  func(c Config) string { return strconv.FormatInt(c.SegmentSize, 10) },
	},
	{
		Env: EnvPrefix + "JOURNAL_SEGMENT_SIZE", Flag: "journal-segment-size",
		Help: "roll journal files at this size, e.g. 32Mi (1Mi..1Gi)",
		set:  sizeOpt("journal-segment-size", 1<<20, 1<<30, func(c *Config) *int64 { return &c.JournalSegmentSize }),
		get:  func(c Config) string { return strconv.FormatInt(c.JournalSegmentSize, 10) },
	},
	{
		Env: EnvPrefix + "COMMIT_WINDOW", Flag: "commit-window",
		Help: "group-commit window: how long to gather concurrent publishes into one fsync (0s..1s); 0s commits immediately",
		set:  rangedDur("commit-window", 0, time.Second, func(c *Config) *time.Duration { return &c.CommitWindow }),
		get:  func(c Config) string { return c.CommitWindow.String() },
	},
	{
		Env: EnvPrefix + "FLUSH_INTERVAL", Flag: "flush-interval",
		Help: "how often committed records are written to topic files (10ms..1h)",
		set:  rangedDur("flush-interval", 10*time.Millisecond, time.Hour, func(c *Config) *time.Duration { return &c.FlushInterval }),
		get:  func(c Config) string { return c.FlushInterval.String() },
	},
	{
		Env: EnvPrefix + "CHECKPOINT_INTERVAL", Flag: "checkpoint-interval",
		Help: "how often topic files are fsynced and the journal trimmed (100ms..24h)",
		set:  rangedDur("checkpoint-interval", 100*time.Millisecond, 24*time.Hour, func(c *Config) *time.Duration { return &c.CheckpointInterval }),
		get:  func(c Config) string { return c.CheckpointInterval.String() },
	},
	{
		Env: EnvPrefix + "RETENTION_AGE", Flag: "retention-age",
		Help: "delete data older than this, e.g. 168h; 0 keeps forever",
		set:  durOpt("retention-age", true, func(c *Config) *time.Duration { return &c.RetentionAge }),
		get:  func(c Config) string { return c.RetentionAge.String() },
	},
	{
		Env: EnvPrefix + "RETENTION_BYTES", Flag: "retention-bytes",
		Help: "per-topic size cap, e.g. 1Gi; 0 = unlimited",
		set:  sizeOpt("retention-bytes", 0, 1<<50, func(c *Config) *int64 { return &c.RetentionBytes }),
		get:  func(c Config) string { return strconv.FormatInt(c.RetentionBytes, 10) },
	},
	{
		Env: EnvPrefix + "MAX_PENDING_BYTES", Flag: "max-pending-bytes",
		Help: "refuse publishes (retryable) when this much committed data is waiting to be written to topic files, e.g. 64Mi",
		set:  sizeOpt("max-pending-bytes", 1<<20, 1<<34, func(c *Config) *int64 { return &c.MaxPendingBytes }),
		get:  func(c Config) string { return strconv.FormatInt(c.MaxPendingBytes, 10) },
	},
}

// FromEnviron applies LLOGGO_* variables from environ (os.Environ() format,
// "KEY=value") on top of defaults. Invalid values are an error: a typo in a
// manifest must fail the pod loudly, not silently fall back to a default.
//
// It also returns the names of unrecognised LLOGGO_* variables so the caller
// can warn about typos. Variables that Kubernetes injects for a Service named
// "lloggo" (LLOGGO_SERVICE_HOST, LLOGGO_PORT, LLOGGO_PORT_6020_TCP_ADDR, ...)
// are not reported; disable them with enableServiceLinks: false.
func FromEnviron(base Config, environ []string) (Config, []string, error) {
	vals := map[string]string{}
	for _, kv := range environ {
		if k, v, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(k, EnvPrefix) {
			vals[k] = v
		}
	}
	cfg := base
	known := map[string]bool{}
	for _, o := range Options {
		known[o.Env] = true
		if v, ok := vals[o.Env]; ok {
			if err := o.set(&cfg, v); err != nil {
				return base, nil, fmt.Errorf("%s: %w", o.Env, err)
			}
		}
	}
	var unknown []string
	for k := range vals {
		if !known[k] && !isServiceLinkVar(k) {
			unknown = append(unknown, k)
		}
	}
	sortStrings(unknown)
	return cfg, unknown, nil
}

func isServiceLinkVar(k string) bool {
	rest := strings.TrimPrefix(k, EnvPrefix)
	return rest == "PORT" || strings.HasPrefix(rest, "PORT_") ||
		rest == "SERVICE_HOST" || strings.HasPrefix(rest, "SERVICE_PORT")
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// BindFlags registers every option as a flag on fs that, when given,
// overrides cfg. Call fs.Parse afterwards.
func BindFlags(fs *flag.FlagSet, cfg *Config) {
	for _, o := range Options {
		o := o
		fs.Func(o.Flag, fmt.Sprintf("%s (env %s, current %q)", o.Help, o.Env, o.get(*cfg)), func(v string) error {
			return o.set(cfg, v)
		})
	}
}

// Env returns the configuration as LLOGGO_* assignments, suitable for pasting
// into a Kubernetes manifest or a .env file.
func (c Config) Env() map[string]string {
	m := make(map[string]string, len(Options))
	for _, o := range Options {
		m[o.Env] = o.get(c)
	}
	return m
}

// LogValue implements slog.LogValuer so the effective config is logged at
// startup. There are no secrets in the server config; credentials live in
// the connection string and its Secret, never here.
func (c Config) LogValue() slog.Value {
	attrs := make([]slog.Attr, 0, len(Options))
	for _, o := range Options {
		attrs = append(attrs, slog.String(o.Flag, o.get(c)))
	}
	return slog.GroupValue(attrs...)
}

// StorageOptions maps the configuration onto the storage engine.
func (c Config) StorageOptions(log *slog.Logger) storage.Options {
	window := c.CommitWindow
	if window == 0 {
		window = -1 // storage: 0 means "default", negative means "no window"
	}
	return storage.Options{
		Dir:                c.DataDir,
		SegmentSize:        c.SegmentSize,
		JournalSegmentSize: c.JournalSegmentSize,
		CommitWindow:       window,
		FlushInterval:      c.FlushInterval,
		CheckpointInterval: c.CheckpointInterval,
		RetentionAge:       c.RetentionAge,
		RetentionBytes:     c.RetentionBytes,
		MaxPendingBytes:    c.MaxPendingBytes,
		MaxRecordBytes:     c.MaxFrame + 64<<10, // frame limit plus headroom for topic and headers
		Logger:             log,
	}
}
