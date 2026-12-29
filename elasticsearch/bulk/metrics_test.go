package bulk

import (
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

type skipHandler struct {
	recordingHandler
	skipIDs map[string]bool
}

func (h *skipHandler) OnBeforeBulk(ctx *elasticsearch.SinkResponseHandlerBulkContext) {
	for _, item := range ctx.BatchItems {
		if h.skipIDs[string(item.Action.ID)] {
			item.MarkSkipped()
		}
	}
}

func Test_requestFunc_WholeResponseErrorCountedAsError(t *testing.T) {
	cases := []struct {
		name   string
		body   string
		status int
	}{
		{name: "http_500", status: 500, body: `{"error":"internal"}`},
		{name: "http_429", status: 429, body: `{"error":"too_many_requests"}`},
		{name: "http_400", status: 400, body: `{"error":"bad_request"}`},
		{name: "invalid_json", status: 200, body: `not-json`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &stubTransport{responder: func(_ int) (*http.Response, error) {
				return jsonResp(tc.status, tc.body), nil
			}}
			handler := &recordingHandler{}
			b, err := NewBulk(
				&config.Config{Elasticsearch: config.Elasticsearch{
					BatchTickerDuration: time.Hour,
					BatchSizeLimit:      10,
					MaxRetries:          1,
				}},
				func() {},
				map[string]*client.Client{"": esClientWithTransport(t, st)},
				handler,
			)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			delItem := &elasticsearch.BatchItem{
				Action: &document.ESActionDocument{ID: []byte("d1"), IndexName: "idx", Type: document.Delete},
				Bytes:  []byte(`{"delete":{"_index":"idx","_id":"d1"}}` + "\n"),
			}
			items := []*elasticsearch.BatchItem{indexItem("i1"), delItem}
			err = b.bulkRequestPartitionForCluster("", items, b.esClients[""], b.config.Elasticsearch)
			if err == nil {
				t.Fatal("expected bulk error")
			}

			if len(handler.success) != 0 {
				t.Fatalf("expected 0 OnSuccess calls, got %v", handler.success)
			}
			if len(handler.errored) != 2 {
				t.Fatalf("expected 2 OnError calls, got %v", handler.errored)
			}

			b.LockMetrics()
			m := b.GetMetric()
			idxSucc := m.IndexingSuccessActionCounter["idx"]
			idxErr := m.IndexingErrorActionCounter["idx"]
			delSucc := m.DeletionSuccessActionCounter["idx"]
			delErr := m.DeletionErrorActionCounter["idx"]
			b.UnlockMetrics()

			if idxSucc != 0 || delSucc != 0 || idxErr != 1 || delErr != 1 {
				t.Fatalf("unexpected counters: idx(%d/%d) del(%d/%d)", idxSucc, idxErr, delSucc, delErr)
			}
			snap := b.SnapshotMetrics()
			if len(snap.ClusterRequests) != 1 || snap.ClusterRequests[0].Error != 1 || snap.ClusterRequests[0].Success != 0 {
				t.Fatalf("expected default cluster error=1, got %+v", snap.ClusterRequests)
			}
		})
	}
}

func Test_sendBatch_SkippedItemsExcludedFromSizeAndEmptyBatchNotSent(t *testing.T) {
	st := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(200, `{"errors":false}`), nil
	}}
	handler := &skipHandler{skipIDs: map[string]bool{"2": true}}
	b, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchTickerDuration:    time.Hour,
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		func() {},
		map[string]*client.Client{"": esClientWithTransport(t, st)},
		handler,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// Partial skip: 2 mapped actions, id "2" skipped in OnBeforeBulk -> only id "1" sent.
	b.ProcessBatch(
		2,
		func(i int) (time.Time, string, []document.ESActionDocument) {
			id := "1"
			if i == 1 {
				id = "2"
			}
			return time.Now().Add(-20 * time.Millisecond), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte(id), []byte(`{"v":1}`), nil),
			}
		},
		func() {},
		func() {},
	)

	if st.calls() != 1 {
		t.Fatalf("expected 1 HTTP call, got %d", st.calls())
	}
	snap := b.SnapshotMetrics()
	wantBytes := int64(len(appendActionJSON(nil, &document.ESActionDocument{
		ID:        []byte("1"),
		Type:      document.Index,
		IndexName: "idx",
		Source:    []byte(`{"v":1}`),
	}, nil)))
	if snap.BulkRequestSize != 1 || snap.BulkRequestByteSize != wantBytes {
		t.Fatalf("expected sent size=1 bytes=%d, got size=%d bytes=%d", wantBytes, snap.BulkRequestSize, snap.BulkRequestByteSize)
	}
	if snap.ActionSkippedTotal != 1 {
		t.Fatalf("expected ActionSkippedTotal=1, got %d", snap.ActionSkippedTotal)
	}

	// All-skipped batch: must NOT send empty /_bulk and must preserve previous BulkRequestSize/Bytes.
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte("2"), []byte(`{"v":2}`), nil),
			}
		},
		func() {},
		func() {},
	)
	if st.calls() != 1 {
		t.Fatalf("all-skipped batch must not send HTTP request, got %d calls", st.calls())
	}
	snap2 := b.SnapshotMetrics()
	if snap2.BulkRequestSize != 1 || snap2.BulkRequestByteSize != wantBytes {
		t.Fatalf("all-skipped batch overwrote latest size metrics: %+v", snap2)
	}
	if snap2.ActionSkippedTotal != 2 {
		t.Fatalf("expected ActionSkippedTotal=2, got %d", snap2.ActionSkippedTotal)
	}
	if snap2.BulkRequestDurationHistogram.Count != 1 {
		t.Fatalf("expected histogram count=1, got %d", snap2.BulkRequestDurationHistogram.Count)
	}
}

func Test_ProcessLatency_ClampsFutureAndIgnoresZeroAndIncludesESWait(t *testing.T) {
	inFlightEntered := make(chan struct{})
	releaseHTTP := make(chan struct{})
	st := &stubTransport{responder: func(call int) (*http.Response, error) {
		if call == 3 {
			close(inFlightEntered)
			<-releaseHTTP
		}
		return jsonResp(200, `{"errors":false}`), nil
	}}
	b, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchTickerDuration:    time.Hour,
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		func() {},
		map[string]*client.Client{"": esClientWithTransport(t, st)},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// 1) Zero EventTime must not corrupt ProcessLatencyMs or ProcessLatencyHistogram.
	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Time{}, "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("z"), []byte(`{}`), nil),
		}
	}, nil, nil)
	if s := b.SnapshotMetrics(); s.ProcessLatencyMs != 0 || s.ProcessLatencyHistogram.Count != 0 {
		t.Fatalf("zero EventTime should be ignored, got ms=%d count=%d", s.ProcessLatencyMs, s.ProcessLatencyHistogram.Count)
	}

	// 2) Future EventTime (clock skew) must clamp to 0 instead of going negative.
	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now().Add(time.Minute), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("f"), []byte(`{}`), nil),
		}
	}, nil, nil)
	if s := b.SnapshotMetrics(); s.ProcessLatencyMs != 0 || s.ProcessLatencyHistogram.Count != 1 {
		t.Fatalf("future EventTime should clamp to 0, got ms=%d count=%d", s.ProcessLatencyMs, s.ProcessLatencyHistogram.Count)
	}

	// 3) In-flight gauge is 1 during HTTP call, returns to 0 after, and latency includes ES delay.
	done := make(chan struct{})
	eventTime := time.Now()
	go func() {
		defer close(done)
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return eventTime, "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte("slow"), []byte(`{}`), nil),
			}
		}, nil, nil)
	}()

	<-inFlightEntered
	if got := b.SnapshotMetrics().BulkInFlight; got != 1 {
		close(releaseHTTP)
		t.Fatalf("expected BulkInFlight=1 while request active, got %d", got)
	}
	time.Sleep(25 * time.Millisecond)
	close(releaseHTTP)
	<-done

	snap := b.SnapshotMetrics()
	if snap.BulkInFlight != 0 {
		t.Fatalf("expected BulkInFlight=0 after completion, got %d", snap.BulkInFlight)
	}
	if snap.ProcessLatencyMs < 20 || snap.BulkRequestProcessLatencyMs < 20 {
		t.Fatalf("expected end-to-end and bulk latencies >= 20ms, got proc=%d bulk=%d",
			snap.ProcessLatencyMs, snap.BulkRequestProcessLatencyMs)
	}
	if snap.ProcessLatencyHistogram.Count != 2 || snap.BulkRequestDurationHistogram.Count != 3 {
		t.Fatalf("unexpected histogram counts: proc=%d bulk=%d",
			snap.ProcessLatencyHistogram.Count, snap.BulkRequestDurationHistogram.Count)
	}
}

func Test_RetryMetrics_CountsByReason(t *testing.T) {
	// Selective retry: transport -> HTTP 503 -> per-item 429 -> success.
	st := &stubTransport{responder: func(call int) (*http.Response, error) {
		switch call {
		case 1:
			return nil, io.ErrUnexpectedEOF
		case 2:
			return jsonResp(503, `{"error":"busy"}`), nil
		case 3:
			return jsonResp(200, `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":429,"error":{"reason":"rejected"}}}]}`), nil
		default:
			return jsonResp(200, `{"errors":false}`), nil
		}
	}}
	retryCfg := &config.Retry{
		Enabled:         true,
		MaxRetries:      4,
		RetryOnStatus:   []int{429, 503},
		InitialInterval: time.Millisecond,
		MaxInterval:     time.Millisecond,
	}
	b, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchTickerDuration: time.Hour,
			BatchSizeLimit:      10,
			Retry:               retryCfg,
		}},
		func() {},
		map[string]*client.Client{"": esClientWithTransport(t, st)},
		&recordingHandler{},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	err = b.bulkRequestPartitionForCluster(
		"",
		[]*elasticsearch.BatchItem{indexItem("1")},
		b.esClients[""],
		b.config.Elasticsearch,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Legacy EOF retry path also increments RetryTransportTotal.
	eofST := &stubTransport{responder: func(call int) (*http.Response, error) {
		if call == 1 {
			return nil, errors.Join(io.ErrUnexpectedEOF)
		}
		return jsonResp(200, `{"errors":false}`), nil
	}}
	legacyClient := esClientWithTransport(t, eofST)
	err = b.bulkRequestPartitionForCluster(
		"",
		[]*elasticsearch.BatchItem{indexItem("2")},
		legacyClient,
		config.Elasticsearch{MaxRetries: 2},
	)
	if err != nil {
		t.Fatalf("unexpected legacy error: %v", err)
	}

	snap := b.SnapshotMetrics()
	if snap.RetryTransportTotal != 2 || snap.RetryStatusTotal != 1 || snap.RetryItemStatusTotal != 1 {
		t.Fatalf("unexpected retry totals: transport=%d status=%d item_status=%d",
			snap.RetryTransportTotal, snap.RetryStatusTotal, snap.RetryItemStatusTotal)
	}
	if snap.ClusterRequests[0].Success != 2 || snap.ClusterRequests[0].Error != 0 {
		t.Fatalf("unexpected cluster request counts: %+v", snap.ClusterRequests)
	}
}

func Test_MultiCluster_AllSkippedPartitionDoesNotSendOrCount(t *testing.T) {
	defaultST := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(200, `{"errors":false}`), nil
	}}
	analyticsST := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(200, `{"errors":false}`), nil
	}}
	handler := &skipHandler{skipIDs: map[string]bool{"a1": true}}
	b, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchTickerDuration: time.Hour,
			BatchSizeLimit:      10,
			MaxRetries:          1,
			Clusters:            map[string]config.Elasticsearch{"analytics": {MaxRetries: 1}},
		}},
		func() {},
		map[string]*client.Client{
			"":          esClientWithTransport(t, defaultST),
			"analytics": esClientWithTransport(t, analyticsST),
		},
		handler,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	dItem := indexItem("d1")
	aItem := &elasticsearch.BatchItem{
		Action: &document.ESActionDocument{ID: []byte("a1"), IndexName: "idx", Type: document.Index, ClusterKey: "analytics"},
		Bytes:  []byte(`{"index":{"_index":"idx","_id":"a1"}}` + "\n" + `{"v":1}` + "\n"),
	}
	b.batch = []*elasticsearch.BatchItem{dItem, aItem}
	b.batchSize = 2
	b.batchByteSize = len(dItem.Bytes) + len(aItem.Bytes)
	b.flushMessages()

	if defaultST.calls() != 1 || analyticsST.calls() != 0 {
		t.Fatalf("expected default=1 analytics=0 calls, got %d and %d", defaultST.calls(), analyticsST.calls())
	}
	snap := b.SnapshotMetrics()
	if len(snap.ClusterRequests) != 2 {
		t.Fatalf("expected 2 cluster request entries, got %+v", snap.ClusterRequests)
	}
	if snap.ClusterRequests[0].Cluster != "default" || snap.ClusterRequests[0].Success != 1 ||
		snap.ClusterRequests[1].Cluster != "analytics" || snap.ClusterRequests[1].Success != 0 || snap.ClusterRequests[1].Error != 0 {
		t.Fatalf("unexpected cluster requests: %+v", snap.ClusterRequests)
	}
}

func TestSnapshotMetrics_ConflictIgnoredBoundingAndActionTypeMapping(t *testing.T) {
	b, err := NewBulk(&config.Config{Elasticsearch: config.Elasticsearch{
		BatchTickerDuration: time.Hour,
	}}, func() {}, map[string]*client.Client{"": {}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// Zero series before first conflict.
	if got := b.SnapshotMetrics().ConflictIgnored; len(got) != 0 {
		t.Fatalf("expected 0 ConflictIgnored entries before first conflict, got %+v", got)
	}

	// External conflict suppression only applies to Index ("index") and Delete ("delete");
	// DocUpdate and ScriptUpdate are no-ops.
	b.LockMetrics()
	b.countConflictIgnoredLocked(&document.ESActionDocument{Type: document.Index, IndexName: "idx-a"})
	b.countConflictIgnoredLocked(&document.ESActionDocument{Type: document.DocUpdate, IndexName: "idx-a"})
	b.countConflictIgnoredLocked(&document.ESActionDocument{Type: document.ScriptUpdate, IndexName: "idx-a"})
	b.countConflictIgnoredLocked(&document.ESActionDocument{Type: document.Delete, IndexName: "idx-a"})
	for i := range 1005 {
		b.countConflictIgnoredLocked(&document.ESActionDocument{Type: document.Index, IndexName: "dyn-" + time.Duration(i).String()})
	}
	b.UnlockMetrics()

	snap := b.SnapshotMetrics()
	var deleteCount, idxACount, overflowCount int64
	var indexSeries int
	for i, c := range snap.ConflictIgnored {
		if i > 0 {
			prev := snap.ConflictIgnored[i-1]
			if prev.ActionType > c.ActionType || (prev.ActionType == c.ActionType && prev.IndexName > c.IndexName) {
				t.Fatalf("ConflictIgnored not sorted at %d: %+v > %+v", i, prev, c)
			}
		}
		switch {
		case c.ActionType == "delete" && c.IndexName == "idx-a":
			deleteCount = c.Count
		case c.ActionType == "index" && c.IndexName == "idx-a":
			idxACount = c.Count
			indexSeries++
		case c.ActionType == "index" && c.IndexName == overflowIndexLabel:
			overflowCount = c.Count
			indexSeries++
		case c.ActionType == "index":
			indexSeries++
		}
	}
	if idxACount != 1 || deleteCount != 1 {
		t.Fatalf("expected index/idx-a=1 and delete/idx-a=1, got %d and %d", idxACount, deleteCount)
	}
	if indexSeries != maxTrackedIndexLabels+1 || overflowCount != 6 {
		t.Fatalf("expected %d bounded index series with overflow=6, got series=%d overflow=%d",
			maxTrackedIndexLabels+1, indexSeries, overflowCount)
	}
}
