package client

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseValid(t *testing.T) {
	tests := []struct {
		in   string
		want ConnConfig
	}{
		{"lloggo://localhost", ConnConfig{Hosts: []string{"localhost:6020"}}},
		{"lloggo://localhost:7000", ConnConfig{Hosts: []string{"localhost:7000"}}},
		{"lloggo://localhost/", ConnConfig{Hosts: []string{"localhost:6020"}}},
		{"LLOGGOS://h", ConnConfig{Hosts: []string{"h:6020"}, TLS: true}},
		{"  lloggo://h  ", ConnConfig{Hosts: []string{"h:6020"}}},
		{
			"lloggo://a:1,b,c:3",
			ConnConfig{Hosts: []string{"a:1", "b:6020", "c:3"}},
		},
		{"lloggo://[::1]:7000", ConnConfig{Hosts: []string{"[::1]:7000"}}},
		{"lloggo://[::1]", ConnConfig{Hosts: []string{"[::1]:6020"}}},
		{"lloggo://::1", ConnConfig{Hosts: []string{"[::1]:6020"}}},
		{
			"lloggos://tok@lloggo-0.lloggo-headless.ns.svc:6020,lloggo-1.lloggo-headless.ns.svc:6020?client_id=pump-7&keepalive=30s&dial_timeout=5s",
			ConnConfig{
				Hosts: []string{"lloggo-0.lloggo-headless.ns.svc:6020", "lloggo-1.lloggo-headless.ns.svc:6020"},
				TLS:   true, Token: "tok", ClientID: "pump-7", KeepAlive: 30 * time.Second, DialTimeout: 5 * time.Second,
			},
		},
		{"lloggo://p%40ss%3Aw%2Frd%2C@h", ConnConfig{Hosts: []string{"h:6020"}, Token: "p@ss:w/rd,"}},
		{"lloggo://h?client_id=a%20b%26c", ConnConfig{Hosts: []string{"h:6020"}, ClientID: "a b&c"}},
	}
	for _, tc := range tests {
		got, err := Parse(tc.in)
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%q:\n got %+v\nwant %+v", tc.in, got, tc.want)
		}
	}
}

func TestParseInvalid(t *testing.T) {
	for _, in := range []string{
		"",
		"localhost:6020",
		"http://localhost",
		"lloggo://",
		"lloggo://@host",
		"lloggo://,",
		"lloggo://a,,b",
		"lloggo://:6020",
		"lloggo://h:0",
		"lloggo://h:99999",
		"lloggo://h:abc",
		"lloggo://ho st",
		"lloggo://h/some/path",
		"lloggo://h?unknown=1",
		"lloggo://h?keepalive=forever",
		"lloggo://h?keepalive=-5s",
		"lloggo://h?dial_timeout=",
		"lloggo://h?client_id=a&client_id=b",
		"lloggo://%zz@h",
		"lloggo://h?client_id=%zz",
	} {
		if c, err := Parse(in); err == nil {
			t.Errorf("%q accepted as %+v", in, c)
		}
	}
}

func TestEncodeParseRoundTrip(t *testing.T) {
	cfgs := []ConnConfig{
		{Hosts: []string{"h:6020"}},
		{Hosts: []string{"a:1", "b:2", "[::1]:3"}, TLS: true, Token: "weird @:/,?#% token", ClientID: "id with spaces & symbols=", KeepAlive: 90 * time.Second, DialTimeout: 1500 * time.Millisecond},
		{Hosts: []string{"h:6020"}, Token: "t"},
	}
	for _, in := range cfgs {
		enc := in.Encode()
		out, err := Parse(enc)
		if err != nil {
			t.Fatalf("Parse(%q): %v", enc, err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round trip via %q\n got %+v\nwant %+v", enc, out, in)
		}
		if enc2 := out.Encode(); enc2 != enc {
			t.Fatalf("encoding not stable: %q vs %q", enc, enc2)
		}
	}
}

func TestEncodeIsDeterministic(t *testing.T) {
	c := ConnConfig{Hosts: []string{"h:1"}, ClientID: "x", KeepAlive: time.Second, DialTimeout: time.Second}
	want := c.Encode()
	for i := 0; i < 20; i++ {
		if got := c.Encode(); got != want {
			t.Fatalf("%q != %q", got, want)
		}
	}
	if want != "lloggo://h:1?client_id=x&dial_timeout=1s&keepalive=1s" {
		t.Fatalf("unexpected encoding %q", want)
	}
}

func TestStringNeverLeaksToken(t *testing.T) {
	c := ConnConfig{Hosts: []string{"h:6020"}, Token: "super-secret", TLS: true}
	for name, s := range map[string]string{
		"String": c.String(),
		"%v":     fmt.Sprintf("%v", c),
		"%s":     fmt.Sprintf("%s", c), //lint:ignore S1025 deliberately exercising the %s verb
		"%+v":    fmt.Sprintf("%+v", c),
		"ptr %v": fmt.Sprintf("%v", &c),
	} {
		if strings.Contains(s, "super-secret") {
			t.Errorf("%s leaks the token: %s", name, s)
		}
	}
	if !strings.Contains(c.Encode(), "super-secret") {
		t.Error("Encode must include the token")
	}
	if !strings.HasPrefix(c.String(), "lloggos://xxxxx@") {
		t.Errorf("redacted form: %s", c.String())
	}
	if got := (ConnConfig{Hosts: []string{"h:1"}}).String(); got != "lloggo://h:1" {
		t.Errorf("no-token form: %s", got)
	}
}

func TestValidate(t *testing.T) {
	if err := (ConnConfig{Hosts: []string{"h:1"}}).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []ConnConfig{
		{},
		{Hosts: []string{""}},
		{Hosts: []string{"h:0"}},
		{Hosts: []string{"h:1"}, KeepAlive: -1},
		{Hosts: []string{"h:1"}, DialTimeout: -1},
	} {
		if c.Validate() == nil {
			t.Errorf("%+v accepted", c)
		}
	}
}

func TestFromEnviron(t *testing.T) {
	c, err := FromEnviron([]string{"A=b", "LLOGGO_URL=lloggo://svc:6020?client_id=x", "LLOGGO_URLX=ignored"})
	if err != nil || c.ClientID != "x" || c.Hosts[0] != "svc:6020" {
		t.Fatalf("%+v %v", c, err)
	}
	if _, err := FromEnviron([]string{"OTHER=1"}); err == nil || !strings.Contains(err.Error(), EnvURL) {
		t.Fatalf("missing var: %v", err)
	}
	if _, err := FromEnviron([]string{"LLOGGO_URL=bogus"}); err == nil || !strings.Contains(err.Error(), EnvURL) {
		t.Fatalf("invalid var should name the variable: %v", err)
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{"lloggo://h", "lloggos://t@a:1,b?client_id=x&keepalive=1s", "lloggo://[::1]:5", "", "://", "lloggo://@,?"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		c, err := Parse(in)
		if err != nil {
			return
		}
		if err := c.Validate(); err != nil {
			t.Fatalf("Parse accepted %q but Validate rejects it: %v", in, err)
		}
		again, err := Parse(c.Encode())
		if err != nil || !reflect.DeepEqual(c, again) {
			t.Fatalf("round trip of %q failed: %+v vs %+v (%v)", in, c, again, err)
		}
	})
}
