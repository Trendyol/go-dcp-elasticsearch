package bulk

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

const eventTimeTestMinPastLatencyMs = 30 * 60 * 1000

type latencyCaptureHandler struct {
	recordingSinkHandler
	bulk *Bulk
	mu   sync.Mutex
	seen []int64
}

// OnAfterBulk reads ProcessLatencyMs immediately after sendBatch updates the
// shared Bulk metric. This stays associated with the individual flush because
// the test actions share a single document key, which pipeline.activeKeys
// serializes even when ConcurrentRequest > 1.
func (h *latencyCaptureHandler) OnAfterBulk(*elasticsearch.SinkResponseHandlerBulkContext) {
	snap := h.bulk.SnapshotMetrics()
	h.mu.Lock()
	h.seen = append(h.seen, snap.ProcessLatencyMs)
	h.mu.Unlock()
}

func (h *latencyCaptureHandler) latencies() []int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]int64(nil), h.seen...)
}

func newEventTimeTestBulk(t *testing.T, concurrent int) (*Bulk, *stubTransport, *latencyCaptureHandler) {
	t.Helper()
	st := &stubTransport{responder: func(int) (*http.Response, error) {
		return jsonResp(200, `{"errors":false}`), nil
	}}
	cfg := &config.Config{Elasticsearch: config.Elasticsearch{
		BatchTickerDuration:    time.Hour,
		BatchSizeLimit:         10,
		BatchByteSizeLimit:     "10mb",
		ConcurrentRequest:      concurrent,
		MaxRetries:             1,
		CollectionIndexMapping: map[string]string{"_default": "idx", "orders": "idx-orders"},
	}}
	cfg.ApplyDefaults()

	h := &latencyCaptureHandler{}
	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": esClientWithTransport(t, st)}, h)
	if err != nil {
		t.Fatalf("NewBulk: %v", err)
	}
	h.bulk = b
	t.Cleanup(b.Close)
	return b, st, h
}

func assertEventTimeLatency(t *testing.T, label string, gotMs int64, eventTime time.Time) {
	t.Helper()
	if eventTime.After(time.Now()) {
		if gotMs != 0 {
			t.Fatalf("%s: future event time must clamp ProcessLatencyMs to 0, got %d", label, gotMs)
		}
		return
	}
	if gotMs < eventTimeTestMinPastLatencyMs {
		t.Fatalf("%s: expected ProcessLatencyMs >= %d for past event time, got %d",
			label, eventTimeTestMinPastLatencyMs, gotMs)
	}
}

func TestBulk_OrderedFlushPreservesPerBatchEventTimes(t *testing.T) {
	now := time.Now()
	directions := []struct {
		name    string
		oldTime time.Time
		newTime time.Time
	}{
		{name: "past_then_future", oldTime: now.Add(-time.Hour), newTime: now.Add(time.Hour)},
		{name: "future_then_past", oldTime: now.Add(time.Hour), newTime: now.Add(-time.Hour)},
	}

	modes := []struct {
		name       string
		concurrent int
		run        func(b *Bulk, oldTime, newTime time.Time)
	}{
		{
			name:       "add_actions_sync",
			concurrent: 1,
			run: func(b *Bulk, oldTime, newTime time.Time) {
				key := []byte("same-key")
				b.AddActions(nil, oldTime, []document.ESActionDocument{
					document.NewIndexAction(key, []byte(`{"v":1}`), nil),
				}, "orders", false)
				b.AddActions(nil, newTime, []document.ESActionDocument{
					document.NewIndexAction(key, []byte(`{"v":2}`), nil).WithExternalVersion(2),
				}, "orders", false)
				b.Close()
			},
		},
		{
			name:       "process_batch_sync",
			concurrent: 1,
			run: func(b *Bulk, oldTime, newTime time.Time) {
				key := []byte("same-key")
				b.ProcessBatch(2, func(i int) (time.Time, string, []document.ESActionDocument) {
					if i == 0 {
						return oldTime, "orders", []document.ESActionDocument{
							document.NewIndexAction(key, []byte(`{"v":1}`), nil),
						}
					}
					return newTime, "orders", []document.ESActionDocument{
						document.NewIndexAction(key, []byte(`{"v":2}`), nil).WithExternalVersion(2),
					}
				}, func() {}, nil)
			},
		},
		{
			name:       "process_batch_pipelined",
			concurrent: 2,
			run: func(b *Bulk, oldTime, newTime time.Time) {
				key := []byte("same-key")
				b.ProcessBatch(2, func(i int) (time.Time, string, []document.ESActionDocument) {
					if i == 0 {
						return oldTime, "orders", []document.ESActionDocument{
							document.NewIndexAction(key, []byte(`{"v":1}`), nil),
						}
					}
					return newTime, "orders", []document.ESActionDocument{
						document.NewIndexAction(key, []byte(`{"v":2}`), nil).WithExternalVersion(2),
					}
				}, func() {}, nil)
				b.Drain()
			},
		},
	}

	for _, mode := range modes {
		for _, dir := range directions {
			t.Run(mode.name+"_"+dir.name, func(t *testing.T) {
				b, st, h := newEventTimeTestBulk(t, mode.concurrent)
				mode.run(b, dir.oldTime, dir.newTime)

				if st.calls() != 2 {
					t.Fatalf("expected 2 ordered bulk flushes, got %d", st.calls())
				}
				snap := b.SnapshotMetrics()
				if snap.ProcessLatencyHistogram.Count != 2 {
					t.Fatalf("expected 2 latency observations, got count=%d", snap.ProcessLatencyHistogram.Count)
				}
				seen := h.latencies()
				if len(seen) != 2 {
					t.Fatalf("expected 2 OnAfterBulk latency snapshots, got %v", seen)
				}
				assertEventTimeLatency(t, "first ordered flush", seen[0], dir.oldTime)
				assertEventTimeLatency(t, "second ordered flush", seen[1], dir.newTime)
			})
		}
	}
}
