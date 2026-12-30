package elasticsearch

import (
	"context"
	"strconv"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

type SinkResponseHandlerContext struct {
	// Context carries the bulk processor's cancellation context when invoked by
	// Bulk, allowing handlers performing outbound I/O to abort promptly on shutdown.
	// Callers constructing SinkResponseHandlerContext directly may leave it nil.
	Context context.Context
	Action  *document.ESActionDocument
	Err     error
}

type SinkResponseHandlerBulkContext struct {
	BatchItems []*BatchItem
}

type SinkResponseHandlerInitContext struct {
	Config               *config.Config
	ElasticsearchClient  *client.Client
	ElasticsearchClients map[string]*client.Client
}

// SinkResponseHandler receives lifecycle and per-action bulk callbacks.
// Implementations MUST be safe for concurrent calls when concurrentRequest > 1
// (the default is 4) or when multiple Elasticsearch clusters are configured.
type SinkResponseHandler interface {
	OnSuccess(ctx *SinkResponseHandlerContext)
	OnError(ctx *SinkResponseHandlerContext)
	OnInit(ctx *SinkResponseHandlerInitContext)
	OnBeforeBulk(ctx *SinkResponseHandlerBulkContext)
	OnAfterBulk(ctx *SinkResponseHandlerBulkContext)
}

// VersionConflictHandler is an optional extension interface that SinkResponseHandler
// implementations may satisfy to observe 409 version conflicts ignored by policy.
type VersionConflictHandler interface {
	OnConflict(ctx *SinkResponseHandlerContext)
}

// VersionConflictError describes an Elasticsearch 409 version_conflict_engine_exception
// classified as an ignored conflict.
type VersionConflictError struct {
	Status int
	Type   string
	Reason string
}

func (e *VersionConflictError) Error() string {
	if e == nil {
		return ""
	}
	base := "elasticsearch version conflict (" + strconv.Itoa(e.Status) + " " + e.Type + ")"
	if e.Reason != "" {
		return base + ": " + e.Reason
	}
	return base
}
