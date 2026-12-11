package metrics_test

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/knutekje/lloggo/internal/metrics"
	"github.com/knutekje/lloggo/internal/protocol"
	"github.com/knutekje/lloggo/internal/server"
	"github.com/knutekje/lloggo/internal/testutil"
)

func gather(t *testing.T, reg *prometheus.Registry) map[string]*dto.MetricFamily {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]*dto.MetricFamily{}
	for _, f := range fams {
		m[f.GetName()] = f
	}
	return m
}

// value returns the sample of family name whose labels match want exactly.
func value(t *testing.T, fams map[string]*dto.MetricFamily, name string, want map[string]string) float64 {
	t.Helper()
	f := fams[name]
	if f == nil {
		t.Fatalf("metric %s not exported", name)
	}
	for _, m := range f.Metric {
		got := map[string]string{}
		for _, l := range m.Label {
			got[l.GetName()] = l.GetValue()
		}
		if len(got) != len(want) {
			continue
		}
		match := true
		for k, v := range want {
			if got[k] != v {
				match = false
			}
		}
		if !match {
			continue
		}
		if m.Counter != nil {
			return m.Counter.GetValue()
		}
		return m.Gauge.GetValue()
	}
	t.Fatalf("metric %s%v has no sample", name, want)
	return 0
}

func TestZeroStateExportsAllSeries(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	fams := gather(t, metrics.NewRegistry(env.Broker, env.Server))
	for _, name := range []string{
		"lloggo_connections", "lloggo_connections_accepted_total", "lloggo_topics", "lloggo_subscriptions",
		"lloggo_messages_published_total", "lloggo_published_bytes_total", "lloggo_messages_delivered_total",
		"lloggo_slow_consumer_drops_total",
	} {
		if v := value(t, fams, name, nil); v != 0 {
			t.Errorf("%s = %v at start", name, v)
		}
	}
	// Every request command has a series from the first scrape.
	for _, cmd := range protocol.RequestCommands() {
		if v := value(t, fams, "lloggo_frames_received_total", map[string]string{"command": cmd.String()}); v != 0 {
			t.Errorf("%v = %v at start", cmd, v)
		}
	}
}

func TestCountersReflectTraffic(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	reg := metrics.NewRegistry(env.Broker, env.Server)

	sub1, sub2, pub := testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr), testutil.Dial(t, env.Addr)
	sub1.Subscribe("a")
	sub2.Subscribe("a")
	pub.Publish("a", []byte("12345")) // 5 bytes, delivered to 2 subscribers
	pub.Publish("b", []byte("123"))   // 3 bytes, no subscribers
	pub.Call(protocol.CmdPing, nil)
	pub.Call(protocol.Command(0x55), nil)                                // -> unsupported
	pub.Call(protocol.CmdPublish, []byte{0})                             // -> malformed
	bad, _ := protocol.PublishBody{Topic: "a/#", Payload: nil}.Marshal() // -> invalid_topic
	pub.Call(protocol.CmdPublish, bad)

	f := gather(t, reg)
	check := func(name string, labels map[string]string, want float64) {
		t.Helper()
		if got := value(t, f, name, labels); got != want {
			t.Errorf("%s%v = %v, want %v", name, labels, got, want)
		}
	}
	check("lloggo_connections", nil, 3)
	check("lloggo_connections_accepted_total", nil, 3)
	check("lloggo_topics", nil, 2)
	check("lloggo_subscriptions", nil, 2)
	check("lloggo_messages_published_total", nil, 2)
	check("lloggo_published_bytes_total", nil, 8)
	check("lloggo_messages_delivered_total", nil, 2)
	check("lloggo_frames_received_total", map[string]string{"command": "PUBLISH"}, 4)
	check("lloggo_frames_received_total", map[string]string{"command": "SUBSCRIBE"}, 2)
	check("lloggo_frames_received_total", map[string]string{"command": "PING"}, 1)
	check("lloggo_frames_received_total", map[string]string{"command": "CMD(0x55)"}, 1)
	check("lloggo_errors_sent_total", map[string]string{"code": "unsupported"}, 1)
	check("lloggo_errors_sent_total", map[string]string{"code": "malformed"}, 1)
	check("lloggo_errors_sent_total", map[string]string{"code": "invalid_topic"}, 1)

	// Gauges go back down when clients leave.
	sub1.Close()
	sub2.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		f = gather(t, reg)
		if value(t, f, "lloggo_subscriptions", nil) == 0 && value(t, f, "lloggo_connections", nil) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("gauges did not fall: subs=%v conns=%v", value(t, f, "lloggo_subscriptions", nil), value(t, f, "lloggo_connections", nil))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSlowConsumerDropsAreCounted(t *testing.T) {
	env := testutil.StartServer(t, server.Config{SubscriberBuffer: 1})
	c := testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	for env.Broker.SubscriberCount("t") > 0 {
		env.Broker.Publish("t", []byte("x"))
	}
	if v := value(t, gather(t, metrics.NewRegistry(env.Broker, env.Server)), "lloggo_slow_consumer_drops_total", nil); v != 1 {
		t.Fatalf("drops = %v, want 1", v)
	}
}

func TestRuntimeCollectorsRegistered(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	fams := gather(t, metrics.NewRegistry(env.Broker, env.Server))
	for _, name := range []string{"go_goroutines", "go_memstats_heap_inuse_bytes", "go_gc_duration_seconds"} {
		if fams[name] == nil {
			t.Errorf("missing %s", name)
		}
	}
}

func TestErrorCodeLabel(t *testing.T) {
	if metrics.ErrorCodeLabel(0) != "other" || metrics.ErrorCodeLabel(protocol.ErrCodeMalformed) != "malformed" {
		t.Fatal("unexpected labels")
	}
}

func TestMetricsAreLowCardinality(t *testing.T) {
	env := testutil.StartServer(t, server.Config{})
	reg := metrics.NewRegistry(env.Broker, env.Server)
	c := testutil.Dial(t, env.Addr)
	before := seriesCount(t, reg)
	for i := 0; i < 500; i++ { // 500 distinct topics must not create 500 series
		c.Publish("device/"+strings.Repeat("x", i%7)+string(rune('a'+i%26))+time.Duration(i).String(), nil)
	}
	if after := seriesCount(t, reg); after != before {
		t.Fatalf("series grew from %d to %d with topic count", before, after)
	}
}

func seriesCount(t *testing.T, reg *prometheus.Registry) int {
	t.Helper()
	n := 0
	for name, f := range gather(t, reg) {
		if strings.HasPrefix(name, "lloggo_") {
			n += len(f.Metric)
		}
	}
	return n
}

// The shipped Grafana dashboard must only query metrics the server exports,
// otherwise a renamed metric silently breaks monitoring.
func TestDashboardOnlyUsesExportedMetrics(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/grafana/lloggo-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var dash struct {
		UID    string `json:"uid"`
		Title  string `json:"title"`
		Panels []struct {
			Type    string `json:"type"`
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatalf("dashboard is not valid JSON: %v", err)
	}
	if dash.UID == "" || dash.Title == "" || len(dash.Panels) == 0 {
		t.Fatalf("dashboard incomplete: %+v", dash)
	}

	env := testutil.StartServer(t, server.Config{})
	c := testutil.Dial(t, env.Addr)
	c.Subscribe("t")
	c.Publish("t", nil)
	c.Call(protocol.Command(0x55), nil) // make an error series exist
	fams := gather(t, metrics.NewRegistry(env.Broker, env.Server))

	tok := regexp.MustCompile(`\b(lloggo_[a-z_]+|go_[a-z_]+|process_[a-z_]+)\b`)
	queried := 0
	for _, p := range dash.Panels {
		if p.Type == "row" || p.Type == "logs" {
			continue
		}
		if len(p.Targets) == 0 {
			t.Errorf("panel %q has no queries", p.Title)
		}
		for _, tg := range p.Targets {
			names := tok.FindAllString(tg.Expr, -1)
			if len(names) == 0 {
				t.Errorf("panel %q: query %q references no known metric", p.Title, tg.Expr)
			}
			for _, name := range names {
				queried++
				if fams[name] != nil {
					continue
				}
				// process_* is not available on every OS; lloggo_* and go_* always are.
				if strings.HasPrefix(name, "process_") && fams["process_cpu_seconds_total"] == nil {
					continue
				}
				t.Errorf("panel %q queries %s, which the server does not export", p.Title, name)
			}
		}
	}
	if queried == 0 {
		t.Fatal("dashboard queries nothing")
	}
}
