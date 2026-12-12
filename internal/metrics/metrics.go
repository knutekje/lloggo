// Package metrics exposes lloggo's internals to Prometheus.
//
// The broker and server keep plain atomic counters on their hot paths; this
// package reads them at scrape time through a custom collector, so
// observability costs a few atomic adds per message and nothing per scrape
// interval when nobody is looking. The standard Go runtime and process
// collectors are registered too, which puts memory (RSS, heap) and CPU
// seconds next to the broker metrics and lets the 2 GB / 1 GHz budget be
// watched on a dashboard.
//
// Cardinality rule: no per-topic or per-connection labels. Topic counts are
// unbounded and device-controlled; labelled series would let a client blow up
// Prometheus. Per-topic detail (lag, size) comes later behind an explicit,
// bounded option.
package metrics

import (
	"sort"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/knutekje/lloggo/internal/broker"
	"github.com/knutekje/lloggo/internal/protocol"
	"github.com/knutekje/lloggo/internal/server"
)

// Namespace prefixes every metric name.
const Namespace = "lloggo"

var (
	descConnections = prometheus.NewDesc(Namespace+"_connections", "Currently open client connections.", nil, nil)
	descAccepted    = prometheus.NewDesc(Namespace+"_connections_accepted_total", "Client connections accepted since start.", nil, nil)
	descFrames      = prometheus.NewDesc(Namespace+"_frames_received_total", "Protocol frames received from clients, by command.", []string{"command"}, nil)
	descErrors      = prometheus.NewDesc(Namespace+"_errors_sent_total", "ERR frames sent to clients, by error code.", []string{"code"}, nil)
	descTopics      = prometheus.NewDesc(Namespace+"_topics", "Topics that exist.", nil, nil)
	descSubs        = prometheus.NewDesc(Namespace+"_subscriptions", "Live subscriptions.", nil, nil)
	descPublished   = prometheus.NewDesc(Namespace+"_messages_published_total", "Messages accepted from publishers.", nil, nil)
	descPubBytes    = prometheus.NewDesc(Namespace+"_published_bytes_total", "Payload bytes accepted from publishers.", nil, nil)
	descDelivered   = prometheus.NewDesc(Namespace+"_messages_delivered_total", "Messages queued to subscribers (one per subscriber per message).", nil, nil)
	descSlowDrops   = prometheus.NewDesc(Namespace+"_slow_consumer_drops_total", "Subscriptions ended because the consumer could not keep up.", nil, nil)
)

// Collector exports broker and server statistics.
type Collector struct {
	b *broker.Broker
	s *server.Server
}

func NewCollector(b *broker.Broker, s *server.Server) *Collector { return &Collector{b: b, s: s} }

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descConnections, descAccepted, descFrames, descErrors, descTopics, descSubs, descPublished, descPubBytes, descDelivered, descSlowDrops} {
		ch <- d
	}
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	bs := c.b.Stats()
	ss := c.s.Stats()

	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	counter := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v, labels...)
	}

	gauge(descConnections, float64(ss.Connections))
	counter(descAccepted, float64(ss.ConnectionsTotal))

	// Always emit the request commands (even at zero) so rate() and dashboards
	// have a series from the first scrape; add any other command seen.
	cmds := map[protocol.Command]uint64{}
	for _, cmd := range protocol.RequestCommands() {
		cmds[cmd] = 0
	}
	for cmd, n := range ss.Frames {
		cmds[cmd] = n
	}
	keys := make([]int, 0, len(cmds))
	for cmd := range cmds {
		keys = append(keys, int(cmd))
	}
	sort.Ints(keys)
	for _, k := range keys {
		cmd := protocol.Command(k)
		counter(descFrames, float64(cmds[cmd]), cmd.String())
	}

	codes := make([]int, 0, len(ss.Errors))
	for code := range ss.Errors {
		codes = append(codes, int(code))
	}
	sort.Ints(codes)
	for _, k := range codes {
		code := protocol.ErrCode(k)
		label := code.String()
		if k == 0 {
			label = "other"
		}
		counter(descErrors, float64(ss.Errors[code]), label)
	}

	gauge(descTopics, float64(bs.Topics))
	gauge(descSubs, float64(bs.Subscriptions))
	counter(descPublished, float64(bs.Published))
	counter(descPubBytes, float64(bs.PublishedBytes))
	counter(descDelivered, float64(bs.Delivered))
	counter(descSlowDrops, float64(bs.SlowDrops))
}

// NewRegistry returns a registry holding the lloggo collector plus the Go
// runtime and process collectors.
func NewRegistry(b *broker.Broker, s *server.Server) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		NewCollector(b, s),
	)
	return reg
}

// ErrorCodeLabel is exported for tests and dashboards that need the label
// value of a code.
func ErrorCodeLabel(c protocol.ErrCode) string {
	if c == 0 {
		return "other"
	}
	return c.String()
}
