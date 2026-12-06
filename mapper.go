package dcpelasticsearch

import (
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp/models"
)

type Mapper func(event couchbase.Event) []document.ESActionDocument

// BatchMapper is an optional batch-level mapper invoked on the same go-dcp
// BatchConsumer pipeline (backed by TypedConsumer in go-dcp v1.4.2) with an
// owned micro-batch of DCP events (for example, to perform batched lookups or
// enrichment). Returned outer slice entries map 1:1 to batch.Items by index;
// nil/empty inner slices or a shorter outer slice skip those items.
// Callers must treat batch.Items as read-only and must not call batch.Ack or
// batch.Commit directly (the connector owns offset acknowledgment after ES writes).
type BatchMapper func(batch *models.Batch) [][]document.ESActionDocument

// DefaultMapper maps mutations to Index actions (requires document values; not
// compatible with dcp.config.noValue: true) and deletions/expirations to Delete actions.
func DefaultMapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
	}
	if event.IsDeleted || event.IsExpired {
		return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
	}
	return nil
}
