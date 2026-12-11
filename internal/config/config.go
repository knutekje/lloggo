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
	"flag"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/knutekje/lloggo/internal/broker"
	"github.com/knutekje/lloggo/internal/protocol"
)

const EnvPrefix = "LLOGGO_"

// Config is the complete server configuration.
type Config struct {
	Addr             string        // TCP listen address
	MaxFrame         uint32        // largest accepted frame, bytes
	SubscriberBuffer int           // per-subscription queue length
	ReadBuffer       int           // per-connection read buffer, bytes
	IdleTimeout      time.Duration // disconnect silent clients; 0 disables
	WriteTimeout     time.Duration // per-write timeout towards a client
	ShutdownGrace    time.Duration // time allowed for graceful shutdown
	LogLevel         slog.Level
	AdminAddr        string // HTTP listen address for /metrics and probes; empty disables
	Pprof            bool   // serve /debug/pprof on the admin address
}

// Default returns the built-in defaults.
func Default() Config {
	return Config{
		Addr:             ":6020",
		MaxFrame:         protocol.DefaultMaxFrame,
		SubscriberBuffer: broker.DefaultSubscriberBuffer,
		ReadBuffer:       4096,
		IdleTimeout:      0,
		WriteTimeout:     10 * time.Second,
		ShutdownGrace:    10 * time.Second,
		LogLevel:         slog.LevelInfo,
		AdminAddr:        ":9090",
		Pprof:            false,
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
		Env: EnvPrefix + "SUBSCRIBER_BUFFER", Flag: "subscriber-buffer",
		Help: "per-subscription queue length in messages (1..1048576)",
		set: func(c *Config, v string) error {
			var n uint64
			if err := uintOpt("subscriber-buffer", 1, 1<<20, func(*Config) *uint64 { return &n })(c, v); err != nil {
				return err
			}
			c.SubscriberBuffer = int(n)
			return nil
		},
		get: func(c Config) string { return strconv.Itoa(c.SubscriberBuffer) },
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
