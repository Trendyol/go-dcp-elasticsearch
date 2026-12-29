package metric

import (
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil/promlint"
)

func TestCollector_BulkSizeMetrics(t *testing.T) {
	b, err := bulk.NewBulk(&config.Config{Elasticsearch: config.Elasticsearch{
		BatchTickerDuration: time.Hour,
	}}, func() {}, map[string]*client.Client{"": {}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(NewMetricCollector(b))
	for _, values := range [][2]int64{{0, 0}, {42, 1024}, {1, 64}} {
		b.LockMetrics()
		b.GetMetric().BulkRequestSize = values[0]
		b.GetMetric().BulkRequestByteSize = values[1]
		b.UnlockMetrics()

		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]float64{
			prometheus.BuildFQName(helpers.Name, "elasticsearch_connector_bulk_request_size", "current"):      float64(values[0]),
			prometheus.BuildFQName(helpers.Name, "elasticsearch_connector_bulk_request_byte_size", "current"): float64(values[1]),
		}
		for _, family := range families {
			value, ok := want[family.GetName()]
			if !ok {
				continue
			}
			metrics := family.GetMetric()
			if len(metrics) != 1 || metrics[0].Gauge == nil || metrics[0].GetGauge().GetValue() != value || len(metrics[0].GetLabel()) != 0 {
				t.Fatalf("unexpected metric for %s: %v", family.GetName(), metrics)
			}
			delete(want, family.GetName())
		}
		if len(want) != 0 {
			t.Fatalf("missing metrics: %v", want)
		}
	}
}

func TestCollector_PedanticRegistryDescribesAllMetricsIncludingLateActionCounters(t *testing.T) {
	b, err := bulk.NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{BatchTickerDuration: time.Hour}},
		func() {},
		map[string]*client.Client{"": {}, "analytics": {}},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	collector := NewMetricCollector(b)
	descCh := make(chan *prometheus.Desc, 16)
	collector.Describe(descCh)
	if len(descCh) != 12 {
		t.Fatalf("expected 12 registered metric descriptors, got %d", len(descCh))
	}

	registry := prometheus.NewPedanticRegistry()
	// Register BEFORE any action counters exist in the maps (previously failed with DescribeByCollect).
	registry.MustRegister(collector)

	// Before first conflict, cbgo_elasticsearch_connector_action_conflict_ignored_total emits zero series.
	preFamilies, err := registry.Gather()
	if err != nil {
		t.Fatalf("pre-conflict Gather failed: %v", err)
	}
	for _, f := range preFamilies {
		if f.GetName() == "cbgo_elasticsearch_connector_action_conflict_ignored_total" {
			t.Fatalf("expected 0 series before first conflict, got %+v", f.GetMetric())
		}
	}

	b.LockMetrics()
	m := b.GetMetric()
	m.ProcessLatencyMs = 12
	m.BulkRequestProcessLatencyMs = 5
	m.BulkRequestSize = 100
	m.BulkRequestByteSize = 20480
	m.IndexingSuccessActionCounter["orders"] = 10
	m.IndexingErrorActionCounter["orders"] = 2
	m.DeletionSuccessActionCounter["orders"] = 3
	m.DeletionErrorActionCounter["orders"] = 1
	m.IndexingConflictActionCounter["orders"] = 4
	m.DeletionConflictActionCounter["orders"] = 1
	b.UnlockMetrics()

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("PedanticRegistry.Gather failed: %v", err)
	}

	wantTypes := map[string]string{
		"cbgo_elasticsearch_connector_latency_ms_current":                      "GAUGE",
		"cbgo_elasticsearch_connector_latency_seconds":                         "HISTOGRAM",
		"cbgo_elasticsearch_connector_bulk_request_process_latency_ms_current": "GAUGE",
		"cbgo_elasticsearch_connector_bulk_request_duration_seconds":           "HISTOGRAM",
		"cbgo_elasticsearch_connector_bulk_request_size_current":               "GAUGE",
		"cbgo_elasticsearch_connector_bulk_request_byte_size_current":          "GAUGE",
		"cbgo_elasticsearch_connector_bulk_request_total":                      "COUNTER",
		"cbgo_elasticsearch_connector_bulk_retry_total":                        "COUNTER",
		"cbgo_elasticsearch_connector_bulk_in_flight_current":                  "GAUGE",
		"cbgo_elasticsearch_connector_action_total_current":                    "COUNTER",
		"cbgo_elasticsearch_connector_action_skipped_total":                    "COUNTER",
		"cbgo_elasticsearch_connector_action_conflict_ignored_total":           "COUNTER",
	}

	gotIdx := make(map[string]int, len(families))
	for i, f := range families {
		gotIdx[f.GetName()] = i
	}
	if len(gotIdx) != len(wantTypes) {
		t.Fatalf("expected %d metric families, got %d", len(wantTypes), len(gotIdx))
	}
	for name, wantType := range wantTypes {
		idx, ok := gotIdx[name]
		if !ok {
			t.Fatalf("missing metric family %q", name)
		}
		f := families[idx]
		if f.GetType().String() != wantType {
			t.Fatalf("metric %q type = %v, want %v", name, f.GetType(), wantType)
		}
	}

	if n := len(families[gotIdx["cbgo_elasticsearch_connector_action_total_current"]].GetMetric()); n != 4 {
		t.Fatalf("expected 4 action counter series, got %d", n)
	}
	if n := len(families[gotIdx["cbgo_elasticsearch_connector_action_conflict_ignored_total"]].GetMetric()); n != 2 {
		t.Fatalf("expected 2 conflict_ignored_total series, got %d", n)
	}
	if n := len(families[gotIdx["cbgo_elasticsearch_connector_bulk_request_total"]].GetMetric()); n != 4 {
		t.Fatalf("expected 4 bulk_request_total series (2 clusters x 2 results), got %d", n)
	}
	if n := len(families[gotIdx["cbgo_elasticsearch_connector_bulk_retry_total"]].GetMetric()); n != 3 {
		t.Fatalf("expected 3 bulk_retry_total series, got %d", n)
	}

	// Ensure all newly added companion metrics pass Prometheus promlint cleanly
	// (only the intentionally preserved legacy metric names are exempted).
	legacyNames := map[string]bool{
		"cbgo_elasticsearch_connector_latency_ms_current":                      true,
		"cbgo_elasticsearch_connector_bulk_request_process_latency_ms_current": true,
		"cbgo_elasticsearch_connector_bulk_request_size_current":               true,
		"cbgo_elasticsearch_connector_bulk_request_byte_size_current":          true,
		"cbgo_elasticsearch_connector_action_total_current":                    true,
	}
	problems, err := promlint.NewWithMetricFamilies(families).Lint()
	if err != nil {
		t.Fatalf("promlint failed: %v", err)
	}
	for _, p := range problems {
		if !legacyNames[p.Metric] {
			t.Errorf("promlint problem on %s: %s", p.Metric, p.Text)
		}
	}
}

func TestCollector_NilNegativeAndNonBlockingSafety(t *testing.T) {
	// Nil collector and nil Bulk must not panic.
	var nilCollector *Collector
	descCh := make(chan *prometheus.Desc, 16)
	nilCollector.Describe(descCh)
	metricCh := make(chan prometheus.Metric, 32)
	nilCollector.Collect(metricCh)

	cNilBulk := NewMetricCollector(nil)
	cNilBulk.Describe(descCh)
	cNilBulk.Collect(metricCh)
	if len(metricCh) != 0 {
		t.Fatalf("expected 0 metrics for nil bulk, got %d", len(metricCh))
	}

	// Negative counter value must be skipped with a warning rather than panicking.
	b, err := bulk.NewBulk(&config.Config{Elasticsearch: config.Elasticsearch{
		BatchTickerDuration: time.Hour,
	}}, func() {}, map[string]*client.Client{"": {}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	b.LockMetrics()
	b.GetMetric().IndexingSuccessActionCounter["bad"] = -5
	b.GetMetric().IndexingSuccessActionCounter["good"] = 7
	b.UnlockMetrics()

	c := NewMetricCollector(b)
	unbuffered := make(chan prometheus.Metric)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Collect(unbuffered)
	}()

	// While Collect is blocked on the very first send, LockMetrics must NOT be held.
	lockAcquired := make(chan struct{})
	go func() {
		b.LockMetrics()
		b.UnlockMetrics()
		close(lockAcquired)
	}()
	select {
	case <-lockAcquired:
	case <-time.After(2 * time.Second):
		t.Fatal("Collect held LockMetrics while blocked on channel send")
	}

	for {
		select {
		case <-unbuffered:
		case <-done:
			goto drainedDone
		}
	}
drainedDone:

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	var actionCount int
	for _, f := range families {
		if f.GetName() != "cbgo_elasticsearch_connector_action_total_current" {
			continue
		}
		for _, m := range f.GetMetric() {
			actionCount++
			if m.GetCounter().GetValue() != 7 {
				t.Fatalf("expected only non-negative action counter 7, got %v", m.GetCounter().GetValue())
			}
		}
	}
	if actionCount != 1 {
		t.Fatalf("expected negative counter to be skipped leaving 1 series, got %d", actionCount)
	}
}
