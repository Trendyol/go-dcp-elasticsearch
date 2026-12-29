package bulk

import (
	"errors"
	"math"
	"sort"
	"sync/atomic"
	"time"
)

const (
	defaultClusterLabel     = "default"
	overflowIndexLabel      = "__other__"
	maxTrackedIndexLabels   = 1000
	latencyHistogramBuckets = 14
)

var errBulkRequestPanicked = errors.New("bulk request panicked")

var (
	latencyBucketBoundsSec = [latencyHistogramBuckets]float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
	}

	latencyBucketBoundsNs = [latencyHistogramBuckets]int64{
		int64(1 * time.Millisecond),
		int64(5 * time.Millisecond),
		int64(10 * time.Millisecond),
		int64(25 * time.Millisecond),
		int64(50 * time.Millisecond),
		int64(100 * time.Millisecond),
		int64(250 * time.Millisecond),
		int64(500 * time.Millisecond),
		int64(1 * time.Second),
		int64(2500 * time.Millisecond),
		int64(5 * time.Second),
		int64(10 * time.Second),
		int64(30 * time.Second),
		int64(60 * time.Second),
	}
)

// HistogramSnapshot holds an immutable Prometheus-compatible cumulative histogram snapshot.
type HistogramSnapshot struct {
	Buckets map[float64]uint64
	Count   uint64
	Sum     float64
}

// ActionMetricCount is a single snapshot entry for cbgo_elasticsearch_connector_action_total_current.
type ActionMetricCount struct {
	ActionType string
	Result     string
	IndexName  string
	Count      int64
}

// ConflictIgnoredMetricCount is a single snapshot entry for cbgo_elasticsearch_connector_action_conflict_ignored_total.
type ConflictIgnoredMetricCount struct {
	ActionType string
	IndexName  string
	Count      int64
}

// ClusterRequestMetricCount is a single per-cluster snapshot entry for cbgo_elasticsearch_connector_bulk_request_total.
type ClusterRequestMetricCount struct {
	Cluster string
	Success uint64
	Error   uint64
}

// MetricSnapshot is a lock-free copy of bulk metrics safe to emit without holding LockMetrics.
type MetricSnapshot struct {
	ProcessLatencyHistogram      HistogramSnapshot
	BulkRequestDurationHistogram HistogramSnapshot
	Actions                      []ActionMetricCount
	ConflictIgnored              []ConflictIgnoredMetricCount
	ClusterRequests              []ClusterRequestMetricCount
	ProcessLatencyMs             int64
	BulkRequestProcessLatencyMs  int64
	BulkRequestSize              int64
	BulkRequestByteSize          int64
	BulkInFlight                 int64
	ActionSkippedTotal           uint64
	RetryTransportTotal          uint64
	RetryStatusTotal             uint64
	RetryItemStatusTotal         uint64
}

// latencyHistogram is a zero-value-usable, lock-free fixed-bucket duration histogram.
// Hot-path observations execute two atomic adds without heap allocations.
type latencyHistogram struct {
	buckets    [latencyHistogramBuckets + 1]atomic.Uint64
	sumSecBits atomic.Uint64
}

func atomicAddFloat64(bits *atomic.Uint64, delta float64) {
	if delta == 0 {
		return
	}
	for {
		oldBits := bits.Load()
		newBits := math.Float64bits(math.Float64frombits(oldBits) + delta)
		if bits.CompareAndSwap(oldBits, newBits) {
			return
		}
	}
}

func (h *latencyHistogram) observe(d time.Duration) {
	ns := max(d.Nanoseconds(), 0)
	idx := latencyHistogramBuckets
	for i := range latencyHistogramBuckets {
		if ns <= latencyBucketBoundsNs[i] {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	atomicAddFloat64(&h.sumSecBits, float64(ns)/float64(time.Second))
}

func (h *latencyHistogram) snapshot() HistogramSnapshot {
	// Load sumSecBits BEFORE buckets so observing a sum contribution guarantees
	// observing the prior bucket increment from observe(), preventing Sum > 0 with Count == 0.
	sum := math.Float64frombits(h.sumSecBits.Load())
	buckets := make(map[float64]uint64, latencyHistogramBuckets)
	var cum uint64
	for i := range latencyHistogramBuckets {
		cum += h.buckets[i].Load()
		buckets[latencyBucketBoundsSec[i]] = cum
	}
	total := cum + h.buckets[latencyHistogramBuckets].Load()
	return HistogramSnapshot{
		Buckets: buckets,
		Count:   total,
		Sum:     sum,
	}
}

type clusterRequestCounters struct {
	success atomic.Uint64
	err     atomic.Uint64
}

func (b *Bulk) recordBulkRequestOutcome(clusterKey string, err error) {
	counters := &b.defaultReqCounters
	if clusterKey != "" {
		c, ok := b.clusterReqCounters[clusterKey]
		if !ok {
			return
		}
		counters = c
	}
	if err != nil {
		counters.err.Add(1)
		return
	}
	counters.success.Add(1)
}

func (b *Bulk) recordProcessLatency(eventTime time.Time) {
	if eventTime.IsZero() {
		return
	}
	ms := max(time.Since(eventTime), 0).Milliseconds()
	b.LockMetrics()
	if b.metric != nil {
		b.metric.ProcessLatencyMs = ms
	}
	b.UnlockMetrics()
}

func incrementBoundedIndexCounter(m map[string]int64, indexName string) {
	if _, exists := m[indexName]; exists || len(m) < maxTrackedIndexLabels {
		m[indexName]++
		return
	}
	m[overflowIndexLabel]++
}

func appendActionCounts(dst []ActionMetricCount, actionType, result string, m map[string]int64) []ActionMetricCount {
	for indexName, count := range m {
		dst = append(dst, ActionMetricCount{
			ActionType: actionType,
			Result:     result,
			IndexName:  indexName,
			Count:      count,
		})
	}
	return dst
}

func appendConflictIgnoredCounts(
	dst []ConflictIgnoredMetricCount,
	actionType string,
	m map[string]int64,
) []ConflictIgnoredMetricCount {
	for indexName, count := range m {
		dst = append(dst, ConflictIgnoredMetricCount{
			ActionType: actionType,
			IndexName:  indexName,
			Count:      count,
		})
	}
	return dst
}

// SnapshotMetrics copies all bulk metric fields so Prometheus scrapes do not hold LockMetrics across channel sends.
func (b *Bulk) SnapshotMetrics() MetricSnapshot {
	var snap MetricSnapshot
	if b == nil {
		return snap
	}

	b.LockMetrics()
	if b.metric != nil {
		m := b.metric
		snap.ProcessLatencyMs = m.ProcessLatencyMs
		snap.BulkRequestProcessLatencyMs = m.BulkRequestProcessLatencyMs
		snap.BulkRequestSize = m.BulkRequestSize
		snap.BulkRequestByteSize = m.BulkRequestByteSize

		total := len(m.IndexingSuccessActionCounter) +
			len(m.IndexingErrorActionCounter) +
			len(m.DeletionSuccessActionCounter) +
			len(m.DeletionErrorActionCounter)
		if total > 0 {
			actions := make([]ActionMetricCount, 0, total)
			actions = appendActionCounts(actions, "index", "success", m.IndexingSuccessActionCounter)
			actions = appendActionCounts(actions, "index", "error", m.IndexingErrorActionCounter)
			actions = appendActionCounts(actions, "delete", "success", m.DeletionSuccessActionCounter)
			actions = appendActionCounts(actions, "delete", "error", m.DeletionErrorActionCounter)
			sort.Slice(actions, func(i, j int) bool {
				if actions[i].ActionType != actions[j].ActionType {
					return actions[i].ActionType < actions[j].ActionType
				}
				if actions[i].Result != actions[j].Result {
					return actions[i].Result < actions[j].Result
				}
				return actions[i].IndexName < actions[j].IndexName
			})
			snap.Actions = actions
		}

		conflictTotal := len(m.IndexingConflictActionCounter) + len(m.DeletionConflictActionCounter)
		if conflictTotal > 0 {
			conflicts := make([]ConflictIgnoredMetricCount, 0, conflictTotal)
			conflicts = appendConflictIgnoredCounts(conflicts, "index", m.IndexingConflictActionCounter)
			conflicts = appendConflictIgnoredCounts(conflicts, "delete", m.DeletionConflictActionCounter)
			sort.Slice(conflicts, func(i, j int) bool {
				if conflicts[i].ActionType != conflicts[j].ActionType {
					return conflicts[i].ActionType < conflicts[j].ActionType
				}
				return conflicts[i].IndexName < conflicts[j].IndexName
			})
			snap.ConflictIgnored = conflicts
		}
	}
	b.UnlockMetrics()

	snap.BulkInFlight = b.bulkInFlight.Load()
	snap.ActionSkippedTotal = b.actionSkippedTotal.Load()
	snap.RetryTransportTotal = b.retryTransportTotal.Load()
	snap.RetryStatusTotal = b.retryStatusTotal.Load()
	snap.RetryItemStatusTotal = b.retryItemStatusTotal.Load()
	snap.ProcessLatencyHistogram = b.processLatencyHist.snapshot()
	snap.BulkRequestDurationHistogram = b.bulkRequestDurationHist.snapshot()

	clusterReqs := make([]ClusterRequestMetricCount, 0, 1+len(b.clusterReqCounters))
	clusterReqs = append(clusterReqs, ClusterRequestMetricCount{
		Cluster: defaultClusterLabel,
		Success: b.defaultReqCounters.success.Load(),
		Error:   b.defaultReqCounters.err.Load(),
	})
	if len(b.clusterReqCounters) > 0 {
		keys := make([]string, 0, len(b.clusterReqCounters))
		for k := range b.clusterReqCounters {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			c := b.clusterReqCounters[k]
			clusterReqs = append(clusterReqs, ClusterRequestMetricCount{
				Cluster: k,
				Success: c.success.Load(),
				Error:   c.err.Load(),
			})
		}
	}
	snap.ClusterRequests = clusterReqs
	return snap
}
