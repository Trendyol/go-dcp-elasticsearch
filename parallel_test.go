package dcpelasticsearch

import (
	"net/http"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp/models"
)

func TestParallelMappingKeepsSkippedPosition(t *testing.T) {
	second := make(chan struct{})
	c := &connector{}

	c.mapper = func(ev couchbase.Event) []document.ESActionDocument {
		if string(ev.Key) == "first" {
			select {
			case <-second:
			case <-time.After(2 * time.Second):
				t.Error("callbacks did not overlap")
			}
			return nil
		}
		close(second)
		return []document.ESActionDocument{{}}
	}
	called := false
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, Workers: 2}, func(batch *models.Batch) error {
		called = true
		got := c.mapParallel(batch)
		if len(got) != 2 || len(got[0]) != 0 || len(got[1]) != 1 {
			t.Fatal("out-of-order mapper results")
		}
		return nil
	})
	for _, key := range []string{"first", "second"} {
		ev := &models.MutationEvent{}
		ev.Key = []byte(key)
		bc.OnMutation(ev)
	}
	if !called {
		t.Fatal("missing batch")
	}
}

func TestHandleBatchParallelCallbacks(t *testing.T) {
	es := newTestESServer(t, func(_ string, w http.ResponseWriter) { t.Error("unexpected write"); w.WriteHeader(http.StatusOK) })
	c := newTestBulkAndConnector(t, es, &recordingAcknowledger{}, 10, "manual", nil)
	defer c.bulk.Close()
	second := make(chan struct{})
	c.mapper = func(ev couchbase.Event) []document.ESActionDocument {
		if string(ev.Key) == "first" {
			select {
			case <-second:
			case <-time.After(2 * time.Second):
				t.Error("callbacks did not overlap")
			}
			return nil
		}
		close(second)
		return nil
	}
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, Workers: 2}, c.handleBatch)
	for _, key := range []string{"first", "second"} {
		ev := &models.MutationEvent{}
		ev.Key = []byte(key)
		bc.OnMutation(ev)
	}
	select {
	case <-second:
	default:
		t.Fatal("mapper was not invoked")
	}
}
