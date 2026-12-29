package metric

import (
	"math"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/prometheus/client_golang/prometheus"
)

type Collector struct {
	bulk *bulk.Bulk

	processLatency             *prometheus.Desc
	processLatencySeconds      *prometheus.Desc
	bulkRequestProcessLatency  *prometheus.Desc
	bulkRequestDuration        *prometheus.Desc
	bulkRequestSize            *prometheus.Desc
	bulkRequestByteSize        *prometheus.Desc
	bulkRequestTotal           *prometheus.Desc
	bulkRetryTotal             *prometheus.Desc
	bulkInFlight               *prometheus.Desc
	actionCounter              *prometheus.Desc
	actionSkippedTotal         *prometheus.Desc
	actionConflictIgnoredTotal *prometheus.Desc
}

func (s *Collector) Describe(ch chan<- *prometheus.Desc) {
	if s == nil {
		return
	}
	descs := []*prometheus.Desc{
		s.processLatency,
		s.processLatencySeconds,
		s.bulkRequestProcessLatency,
		s.bulkRequestDuration,
		s.bulkRequestSize,
		s.bulkRequestByteSize,
		s.bulkRequestTotal,
		s.bulkRetryTotal,
		s.bulkInFlight,
		s.actionCounter,
		s.actionSkippedTotal,
		s.actionConflictIgnoredTotal,
	}
	for _, d := range descs {
		if d != nil {
			ch <- d
		}
	}
}

func emitConstMetric(
	ch chan<- prometheus.Metric,
	desc *prometheus.Desc,
	valueType prometheus.ValueType,
	val float64,
	labels ...string,
) {
	if desc == nil {
		return
	}
	if valueType == prometheus.CounterValue && val < 0 {
		logger.Log.Warn("skipping negative prometheus counter metric", "desc", desc.String(), "value", val)
		return
	}
	m, err := prometheus.NewConstMetric(desc, valueType, val, labels...)
	if err != nil {
		logger.Log.Warn("failed to create prometheus metric", "error", err)
		return
	}
	ch <- m
}

func emitConstHistogram(ch chan<- prometheus.Metric, desc *prometheus.Desc, snap bulk.HistogramSnapshot) {
	if desc == nil {
		return
	}
	if math.IsNaN(snap.Sum) || math.IsInf(snap.Sum, 0) || snap.Sum < 0 {
		logger.Log.Warn("skipping invalid prometheus histogram sum", "desc", desc.String(), "sum", snap.Sum)
		return
	}
	m, err := prometheus.NewConstHistogram(desc, snap.Count, snap.Sum, snap.Buckets)
	if err != nil {
		logger.Log.Warn("failed to create prometheus histogram", "error", err)
		return
	}
	ch <- m
}

func (s *Collector) Collect(ch chan<- prometheus.Metric) {
	if s == nil || s.bulk == nil {
		return
	}

	snap := s.bulk.SnapshotMetrics()

	emitConstMetric(ch, s.processLatency, prometheus.GaugeValue, float64(snap.ProcessLatencyMs))
	emitConstHistogram(ch, s.processLatencySeconds, snap.ProcessLatencyHistogram)
	emitConstMetric(ch, s.bulkRequestProcessLatency, prometheus.GaugeValue, float64(snap.BulkRequestProcessLatencyMs))
	emitConstHistogram(ch, s.bulkRequestDuration, snap.BulkRequestDurationHistogram)
	emitConstMetric(ch, s.bulkRequestSize, prometheus.GaugeValue, float64(snap.BulkRequestSize))
	emitConstMetric(ch, s.bulkRequestByteSize, prometheus.GaugeValue, float64(snap.BulkRequestByteSize))
	emitConstMetric(ch, s.bulkInFlight, prometheus.GaugeValue, float64(snap.BulkInFlight))
	emitConstMetric(ch, s.actionSkippedTotal, prometheus.CounterValue, float64(snap.ActionSkippedTotal))

	emitConstMetric(ch, s.bulkRetryTotal, prometheus.CounterValue, float64(snap.RetryTransportTotal), "transport")
	emitConstMetric(ch, s.bulkRetryTotal, prometheus.CounterValue, float64(snap.RetryStatusTotal), "status")
	emitConstMetric(ch, s.bulkRetryTotal, prometheus.CounterValue, float64(snap.RetryItemStatusTotal), "item_status")

	for _, cr := range snap.ClusterRequests {
		emitConstMetric(ch, s.bulkRequestTotal, prometheus.CounterValue, float64(cr.Success), cr.Cluster, "success")
		emitConstMetric(ch, s.bulkRequestTotal, prometheus.CounterValue, float64(cr.Error), cr.Cluster, "error")
	}

	for _, a := range snap.Actions {
		emitConstMetric(ch, s.actionCounter, prometheus.CounterValue, float64(a.Count), a.ActionType, a.Result, a.IndexName)
	}

	for _, c := range snap.ConflictIgnored {
		emitConstMetric(ch, s.actionConflictIgnoredTotal, prometheus.CounterValue, float64(c.Count), c.ActionType, c.IndexName)
	}
}

func newDesc(subsystem, name, help string, labels ...string) *prometheus.Desc {
	if labels == nil {
		labels = []string{}
	}
	return prometheus.NewDesc(prometheus.BuildFQName(helpers.Name, subsystem, name), help, labels, nil)
}

func NewMetricCollector(bulk *bulk.Bulk) *Collector {
	return &Collector{
		bulk: bulk,

		processLatency: newDesc(
			"elasticsearch_connector_latency_ms",
			"current",
			"Latest end-to-end connector latency from Couchbase event time to Elasticsearch bulk completion in milliseconds.",
		),
		processLatencySeconds: newDesc(
			"elasticsearch_connector_latency",
			"seconds",
			"Histogram of end-to-end connector latency from Couchbase event time to Elasticsearch bulk completion in seconds.",
		),
		bulkRequestProcessLatency: newDesc(
			"elasticsearch_connector_bulk_request_process_latency_ms",
			"current",
			"Duration of the latest Elasticsearch bulk flush in milliseconds.",
		),
		bulkRequestDuration: newDesc(
			"elasticsearch_connector_bulk_request_duration",
			"seconds",
			"Histogram of Elasticsearch bulk flush duration in seconds.",
		),
		bulkRequestSize: newDesc(
			"elasticsearch_connector_bulk_request_size",
			"current",
			"Number of non-skipped actions in the latest non-empty bulk flush, including locally rejected actions.",
		),
		bulkRequestByteSize: newDesc(
			"elasticsearch_connector_bulk_request_byte_size",
			"current",
			"Encoded NDJSON payload size in bytes for non-skipped actions in the latest non-empty bulk flush, "+
				"before locally rejected actions are filtered out.",
		),
		bulkRequestTotal: newDesc(
			"elasticsearch_connector_bulk_request",
			"total",
			"Total completed Elasticsearch bulk partitions by cluster and outcome, including local validation failures; "+
				"retries count toward the same partition.",
			"cluster", "result",
		),
		bulkRetryTotal: newDesc(
			"elasticsearch_connector_bulk_retry",
			"total",
			"Total Elasticsearch bulk retry attempts scheduled by failure reason.",
			"reason",
		),
		bulkInFlight: newDesc(
			"elasticsearch_connector_bulk_in_flight",
			"current",
			"Current number of Elasticsearch bulk flushes in flight.",
		),
		actionCounter: newDesc(
			"elasticsearch_connector_action_total",
			"current",
			"Total Elasticsearch actions processed by action type, result, and target index.",
			"action_type", "result", "index_name",
		),
		actionSkippedTotal: newDesc(
			"elasticsearch_connector_action_skipped",
			"total",
			"Total Elasticsearch actions skipped via BatchItem.MarkSkipped in OnBeforeBulk.",
		),
		actionConflictIgnoredTotal: newDesc(
			"elasticsearch_connector_action_conflict_ignored",
			"total",
			"Total Elasticsearch actions whose 409 version conflicts were ignored by policy, by action type and target index.",
			"action_type", "index_name",
		),
	}
}
