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
	"github.com/knutekje/lloggo/internal/storage"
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
	descMaxLag      = prometheus.NewDesc(Namespace+"_subscription_lag_max_messages", "Messages the furthest-behind subscription still has to receive.", nil, nil)
	descTotalLag    = prometheus.NewDesc(Namespace+"_subscription_lag_messages", "Messages all subscriptions together still have to receive.", nil, nil)

	descAppends     = prometheus.NewDesc(Namespace+"_storage_appends_total", "Records made durable in the journal.", nil, nil)
	descAppendBytes = prometheus.NewDesc(Namespace+"_storage_append_bytes_total", "Encoded record bytes made durable in the journal.", nil, nil)
	descBatches     = prometheus.NewDesc(Namespace+"_storage_commit_batches_total", "Group-commit batches (one journal fsync each).", nil, nil)
	descFsync       = prometheus.NewDesc(Namespace+"_storage_journal_fsync_seconds", "Journal fsync latency.", nil, nil)
	descTopicSyncs  = prometheus.NewDesc(Namespace+"_storage_topic_fsyncs_total", "Topic file fsyncs done by checkpoints.", nil, nil)
	descFlushed     = prometheus.NewDesc(Namespace+"_storage_flushed_records_total", "Records moved from the journal into topic files.", nil, nil)
	descFlushErrs   = prometheus.NewDesc(Namespace+"_storage_flush_errors_total", "Failed background flushes.", nil, nil)
	descCheckpoints = prometheus.NewDesc(Namespace+"_storage_checkpoints_total", "Completed checkpoints.", nil, nil)
	descIndexErrs   = prometheus.NewDesc(Namespace+"_storage_index_errors_total", "Segment index files that could not be written.", nil, nil)
	descPending     = prometheus.NewDesc(Namespace+"_storage_pending_bytes", "Committed bytes not yet written to topic files.", nil, nil)
	descDisk        = prometheus.NewDesc(Namespace+"_storage_disk_bytes", "Bytes in topic segment files.", nil, nil)
	descJournal     = prometheus.NewDesc(Namespace+"_storage_journal_bytes", "Bytes in journal files.", nil, nil)
	descFailed      = prometheus.NewDesc(Namespace+"_storage_failed", "1 if storage hit an unrecoverable error and refuses writes until restart.", nil, nil)
)

// Collector exports broker and server statistics.
type Collector struct {
	b  *broker.Broker
	s  *server.Server
	st *storage.Store
}

func NewCollector(b *broker.Broker, s *server.Server, st *storage.Store) *Collector {
	return &Collector{b: b, s: s, st: st}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descConnections, descAccepted, descFrames, descErrors, descTopics, descSubs, descPublished, descPubBytes, descDelivered, descMaxLag, descTotalLag,
		descAppends, descAppendBytes, descBatches, descFsync, descTopicSyncs, descFlushed, descFlushErrs,
		descCheckpoints, descIndexErrs, descPending, descDisk, descJournal, descFailed} {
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
	gauge(descMaxLag, float64(bs.MaxLag))
	gauge(descTotalLag, float64(bs.TotalLag))

	st := c.st.Stats()
	counter(descAppends, float64(st.Appends))
	counter(descAppendBytes, float64(st.AppendBytes))
	counter(descBatches, float64(st.Batches))
	counter(descTopicSyncs, float64(st.TopicFsyncs))
	counter(descFlushed, float64(st.FlushedRecords))
	counter(descFlushErrs, float64(st.FlushErrors))
	counter(descCheckpoints, float64(st.Checkpoints))
	counter(descIndexErrs, float64(st.IndexErrors))
	gauge(descPending, float64(st.PendingBytes))
	gauge(descDisk, float64(st.DiskBytes))
	gauge(descJournal, float64(st.JournalBytes))
	failed := 0.0
	if st.Failed {
		failed = 1
	}
	gauge(descFailed, failed)

	buckets := make(map[float64]uint64, len(storage.FsyncBounds))
	for i, bound := range storage.FsyncBounds {
		if i < len(st.FsyncBuckets) {
			buckets[bound] = st.FsyncBuckets[i]
		}
	}
	ch <- prometheus.MustNewConstHistogram(descFsync, st.JournalFsyncs, st.FsyncSeconds, buckets)
}

// NewRegistry returns a registry holding the lloggo collector plus the Go
// runtime and process collectors.
func NewRegistry(b *broker.Broker, s *server.Server, st *storage.Store) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		NewCollector(b, s, st),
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
