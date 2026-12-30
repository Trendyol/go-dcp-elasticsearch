package metric

import (
	"math"
	"testing"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
	"github.com/prometheus/client_golang/prometheus"
)

func TestCollector_NilDescAndInvalidHistogramSumGuards(t *testing.T) {
	ch := make(chan prometheus.Metric, 4)
	emitConstMetric(ch, nil, prometheus.CounterValue, 1)
	emitConstMetric(ch, nil, prometheus.CounterValue, -1)
	emitConstHistogram(ch, nil, bulk.HistogramSnapshot{})

	desc := newDesc("test", "hist", "help")
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -0.5} {
		emitConstHistogram(ch, desc, bulk.HistogramSnapshot{Count: 1, Sum: bad})
	}
	if len(ch) != 0 {
		t.Fatalf("expected 0 emitted metrics for nil/invalid inputs, got %d", len(ch))
	}
}

func TestCollector_ConflictIgnoredNegativeGuard(t *testing.T) {
	desc := newDesc("elasticsearch_connector_action_conflict_ignored", "total", "help", "action_type", "index_name")
	ch := make(chan prometheus.Metric, 4)
	emitConstMetric(ch, desc, prometheus.CounterValue, -1, "index", "orders")
	emitConstMetric(ch, desc, prometheus.CounterValue, 3, "index", "orders")
	if len(ch) != 1 {
		t.Fatalf("expected only non-negative conflict counter emitted, got %d", len(ch))
	}
}
