// Package client holds what a service needs to talk to lloggo. For now that is
// the connection string; the full client (reconnect, leader follow, idempotent
// publish, local buffering) arrives with the replication milestone.
//
// A connection string packs everything needed to reach a cluster into one
// value, so it can live in a single Kubernetes Secret or env var and be handed
// to any service unchanged:
//
//	lloggo://host1:6020,host2:6020,host3:6020
//	lloggos://s3cr3t-token@lloggo-0.lloggo-headless:6020?client_id=pump-7&keepalive=30s
//
// Scheme lloggo is plain TCP, lloggos is TLS. The optional userinfo is the
// auth token. Several comma-separated hosts list the cluster's nodes so a
// client can fail over. Query options: client_id, keepalive, dial_timeout.
package client

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	SchemePlain = "lloggo"
	SchemeTLS   = "lloggos"
	// DefaultPort is used for hosts written without a port.
	DefaultPort = "6020"
	// EnvURL is the conventional environment variable carrying a connection
	// string. It is not LLOGGO_ADDR or LLOGGO_HOST: those clash with server
	// settings and with the variables Kubernetes injects for a Service.
	EnvURL = "LLOGGO_URL"
)

// ConnConfig is a parsed connection string.
type ConnConfig struct {
	Hosts       []string      // host:port, at least one
	TLS         bool          // lloggos://
	Token       string        // secret; never printed by String
	ClientID    string        // stable device/service identity (used for dedupe later)
	KeepAlive   time.Duration // 0 = client default
	DialTimeout time.Duration // 0 = client default
}

// Parse parses a connection string. It is strict: unknown options, bad ports
// and empty hosts are errors, so a typo in a manifest fails fast.
func Parse(s string) (ConnConfig, error) {
	var c ConnConfig
	s = strings.TrimSpace(s)

	scheme, rest, ok := strings.Cut(s, "://")
	if !ok {
		return c, errors.New("connection string must look like lloggo://host[:port]")
	}
	switch strings.ToLower(scheme) {
	case SchemePlain:
	case SchemeTLS:
		c.TLS = true
	default:
		return c, fmt.Errorf("unknown scheme %q (want %s or %s)", scheme, SchemePlain, SchemeTLS)
	}

	rest, rawQuery, _ := strings.Cut(rest, "?")
	rest = strings.TrimSuffix(rest, "/")

	if i := strings.LastIndexByte(rest, '@'); i >= 0 {
		tok, err := url.PathUnescape(rest[:i])
		if err != nil {
			return c, fmt.Errorf("invalid token encoding: %w", err)
		}
		if tok == "" {
			return c, errors.New("empty token before '@'")
		}
		c.Token, rest = tok, rest[i+1:]
	}

	if rest == "" {
		return c, errors.New("no host given")
	}
	for _, h := range strings.Split(rest, ",") {
		host, err := normalizeHost(h)
		if err != nil {
			return c, err
		}
		c.Hosts = append(c.Hosts, host)
	}

	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return c, fmt.Errorf("invalid options: %w", err)
	}
	for k, v := range q {
		if len(v) != 1 {
			return c, fmt.Errorf("option %q given %d times", k, len(v))
		}
		switch k {
		case "client_id":
			c.ClientID = v[0]
		case "keepalive":
			if c.KeepAlive, err = parseNonNegDuration(k, v[0]); err != nil {
				return c, err
			}
		case "dial_timeout":
			if c.DialTimeout, err = parseNonNegDuration(k, v[0]); err != nil {
				return c, err
			}
		default:
			return c, fmt.Errorf("unknown option %q", k)
		}
	}
	return c, nil
}

func parseNonNegDuration(key, v string) (time.Duration, error) {
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("option %s: %q is not a duration like 30s", key, v)
	}
	return d, nil
}

// normalizeHost validates one host[:port] and returns it as host:port.
func normalizeHost(h string) (string, error) {
	h = strings.TrimSpace(h)
	if h == "" {
		return "", errors.New("empty host in host list")
	}
	host, port, err := net.SplitHostPort(h)
	if err != nil {
		// No port (or a bare IPv6 literal): apply the default.
		host, port = h, DefaultPort
		if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
			host = h[1 : len(h)-1]
		}
		if strings.Contains(host, ":") && net.ParseIP(host) == nil {
			return "", fmt.Errorf("invalid host %q", h)
		}
	}
	if host == "" {
		return "", fmt.Errorf("empty host in %q", h)
	}
	if strings.ContainsAny(host, "[]/@?# ,") {
		return "", fmt.Errorf("invalid host %q", h)
	}
	if p, err := strconv.ParseUint(port, 10, 16); err != nil || p == 0 {
		return "", fmt.Errorf("invalid port in %q", h)
	}
	return net.JoinHostPort(host, port), nil
}

// Validate reports whether c can be encoded and dialled.
func (c ConnConfig) Validate() error {
	if len(c.Hosts) == 0 {
		return errors.New("no hosts")
	}
	for _, h := range c.Hosts {
		if _, err := normalizeHost(h); err != nil {
			return err
		}
	}
	if c.KeepAlive < 0 || c.DialTimeout < 0 {
		return errors.New("negative duration")
	}
	return nil
}

func (c ConnConfig) encode(token string) string {
	var b strings.Builder
	if c.TLS {
		b.WriteString(SchemeTLS)
	} else {
		b.WriteString(SchemePlain)
	}
	b.WriteString("://")
	if token != "" {
		b.WriteString(url.PathEscape(token))
		b.WriteByte('@')
	}
	b.WriteString(strings.Join(c.Hosts, ","))

	var opts []string
	if c.ClientID != "" {
		opts = append(opts, "client_id="+url.QueryEscape(c.ClientID))
	}
	if c.DialTimeout != 0 {
		opts = append(opts, "dial_timeout="+c.DialTimeout.String())
	}
	if c.KeepAlive != 0 {
		opts = append(opts, "keepalive="+c.KeepAlive.String())
	}
	sort.Strings(opts)
	if len(opts) > 0 {
		b.WriteByte('?')
		b.WriteString(strings.Join(opts, "&"))
	}
	return b.String()
}

// Encode returns the full connection string including the token. Use it to
// hand the configuration to another service; never log it.
func (c ConnConfig) Encode() string { return c.encode(c.Token) }

// String returns the connection string with the token masked, so a config
// printed with %v, %s or a logger cannot leak the credential.
func (c ConnConfig) String() string {
	if c.Token == "" {
		return c.encode("")
	}
	return c.encode("xxxxx")
}

// FromEnviron reads the connection string from EnvURL in environ
// (os.Environ() format).
func FromEnviron(environ []string) (ConnConfig, error) {
	prefix := EnvURL + "="
	for _, kv := range environ {
		if v, ok := strings.CutPrefix(kv, prefix); ok {
			c, err := Parse(v)
			if err != nil {
				return c, fmt.Errorf("%s: %w", EnvURL, err)
			}
			return c, nil
		}
	}
	return ConnConfig{}, fmt.Errorf("%s is not set", EnvURL)
}
