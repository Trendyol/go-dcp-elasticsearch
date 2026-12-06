package elasticsearch

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp/logger"
	jsoniter "github.com/json-iterator/go"
)

const (
	defaultRejectionLogIndex         = "cbes-rejects"
	defaultRejectionLogTimeout       = 30 * time.Second
	maxRejectionLogErrorBytes        = 64 * 1024
	maxRejectionLogSourceBytes       = 1024 * 1024
	maxRejectionLogRespPreviewBytes  = 2048
	rejectionLogMax429Retries        = 3
	rejectionLog429InitialRetryDelay = 200 * time.Millisecond
	rejectionTruncatedIndicator      = "...(truncated)"
)

// RejectionLogSinkResponseHandler persists rejected bulk actions into an
// Elasticsearch index. When IncludeSource is enabled, document bodies may
// contain PII or sensitive fields — ensure the target index enforces proper
// access controls and retention policies.
type RejectionLogSinkResponseHandler struct {
	Config              *config.Config
	ElasticsearchClient *client.Client
	Index               string
}

func (crh *RejectionLogSinkResponseHandler) OnInit(ctx *SinkResponseHandlerInitContext) {
	if crh == nil {
		return
	}
	if ctx == nil || ctx.Config == nil {
		err := errors.New("rejection log handler: init context and config cannot be nil")
		logger.Log.Error("error initializing rejection log handler", "error", err)
		panic(err)
	}
	crh.Config = ctx.Config
	crh.ElasticsearchClient = resolveElasticsearchClientForCluster(
		ctx,
		ctx.Config.Elasticsearch.RejectionLog.TargetCluster,
	)
	if crh.ElasticsearchClient == nil {
		err := errors.New("rejection log handler: elasticsearch client cannot be nil")
		logger.Log.Error("error initializing rejection log handler", "error", err)
		panic(err)
	}

	index := strings.TrimSpace(ctx.Config.Elasticsearch.RejectionLog.Index)
	if index == "" {
		index = defaultRejectionLogIndex
	}
	crh.Index = index

	if crh.checkNotIndicesExists() {
		reqCtx, cancel := context.WithTimeout(context.Background(), defaultRejectionLogTimeout)
		defer cancel()
		resp, err := crh.ElasticsearchClient.IndicesCreate(reqCtx, index, nil)
		if err != nil {
			logger.Log.Error("error while rejection log index create request", "error", err)
			panic(err)
		}
		if resp != nil && resp.Body != nil {
			defer resp.Body.Close()
		}
		if resp == nil || resp.IsError() {
			// Concurrent replica startup can race on index creation; treat already-exists as benign.
			if resp != nil && resp.StatusCode == http.StatusBadRequest &&
				strings.Contains(resp.Preview(maxRejectionLogRespPreviewBytes), "resource_already_exists_exception") {
				return
			}
			statusErr := fmt.Errorf("rejection log index create failed: %s", formatRejectionLogResponse(resp))
			logger.Log.Error("error while rejection log index create request", "error", statusErr)
			panic(statusErr)
		}
	}
}

func (crh *RejectionLogSinkResponseHandler) checkNotIndicesExists() bool {
	reqCtx, cancel := context.WithTimeout(context.Background(), defaultRejectionLogTimeout)
	defer cancel()
	resp, err := crh.ElasticsearchClient.IndicesExists(reqCtx, crh.Index)
	if err != nil {
		logger.Log.Error("error while rejection log index exist request", "error", err)
		panic(err)
	}
	if resp == nil {
		nilErr := errors.New("rejection log index exist request returned nil response")
		logger.Log.Error("error while rejection log index exist request", "error", nilErr)
		panic(nilErr)
	}
	if resp.Body != nil {
		defer resp.Body.Close()
	}
	if resp.StatusCode == http.StatusNotFound {
		return true
	}
	if !resp.IsError() {
		return false
	}
	statusErr := fmt.Errorf("rejection log index exist request failed: %s", formatRejectionLogResponse(resp))
	logger.Log.Error("error while rejection log index exist request", "error", statusErr)
	panic(statusErr)
}

func (crh *RejectionLogSinkResponseHandler) OnSuccess(_ *SinkResponseHandlerContext) {
}

func (crh *RejectionLogSinkResponseHandler) OnError(ctx *SinkResponseHandlerContext) {
	if crh == nil || crh.ElasticsearchClient == nil || crh.Config == nil {
		err := errors.New("rejection log handler: not initialized")
		logger.Log.Error("error while rejection log write", "error", err)
		panic(err)
	}
	if ctx == nil || ctx.Action == nil {
		logger.Log.Warn("rejection log handler: skipping nil error context or action")
		return
	}

	errMsg := ""
	if ctx.Err != nil {
		errMsg = truncateString(config.SanitizeURLCredentialsInText(ctx.Err.Error()), maxRejectionLogErrorBytes)
	}

	rejectionLog := RejectionLog{
		Index:      ctx.Action.IndexName,
		DocumentID: ctx.Action.ID,
		Action:     string(ctx.Action.Type),
		Error:      errMsg,
	}

	if crh.Config.Elasticsearch.RejectionLog.IncludeSource {
		rejectionLog.Source = truncateString(string(ctx.Action.Source), maxRejectionLogSourceBytes)
	}

	rejectionLogBytes, err := jsoniter.Marshal(rejectionLog)
	if err != nil {
		logger.Log.Error("error while rejection log marshal", "error", err)
		panic(err)
	}

	parentCtx := ctx.Context
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(parentCtx, defaultRejectionLogTimeout)
	defer cancel()

	resp, err := crh.indexRejectionWithRetry(reqCtx, rejectionLogBytes)
	if err != nil {
		logger.Log.Error("error while rejection log write", "error", err)
		panic(err)
	}
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if resp == nil || resp.IsError() {
		statusErr := fmt.Errorf("rejection log write failed: %s", formatRejectionLogResponse(resp))
		logger.Log.Error("error while rejection log write", "error", statusErr)
		panic(statusErr)
	}
}

func (crh *RejectionLogSinkResponseHandler) indexRejectionWithRetry(reqCtx context.Context, payload []byte) (*client.Response, error) {
	for attempt := 0; ; attempt++ {
		resp, err := crh.ElasticsearchClient.Index(reqCtx, crh.Index, "", bytes.NewReader(payload), "false")
		if err != nil {
			return nil, err
		}
		if resp == nil || resp.StatusCode != http.StatusTooManyRequests || attempt >= rejectionLogMax429Retries {
			return resp, nil
		}
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		timer := time.NewTimer(rejectionLog429InitialRetryDelay << attempt)
		select {
		case <-reqCtx.Done():
			timer.Stop()
			return nil, reqCtx.Err()
		case <-timer.C:
		}
	}
}

func formatRejectionLogResponse(resp *client.Response) string {
	return resp.Preview(maxRejectionLogRespPreviewBytes)
}

func (crh *RejectionLogSinkResponseHandler) OnBeforeBulk(_ *SinkResponseHandlerBulkContext) {}

func (crh *RejectionLogSinkResponseHandler) OnAfterBulk(_ *SinkResponseHandlerBulkContext) {}

func resolveElasticsearchClientForCluster(ctx *SinkResponseHandlerInitContext, clusterKey string) *client.Client {
	if ctx == nil {
		return nil
	}
	ck := config.NormalizeClusterKey(clusterKey)
	if ctx.ElasticsearchClients != nil {
		if c, ok := ctx.ElasticsearchClients[ck]; ok && c != nil {
			return c
		}
	}
	if ck != "" {
		logger.Log.Warn(
			"rejection log target cluster not found; falling back to default cluster",
			"targetCluster", ck,
		)
	}
	return ctx.ElasticsearchClient
}

func truncateString(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut] + rejectionTruncatedIndicator
}

func NewRejectionLogSinkResponseHandler() SinkResponseHandler {
	return &RejectionLogSinkResponseHandler{}
}

type RejectionLog struct {
	Index      string
	Action     string
	Error      string
	Source     string
	DocumentID []byte
}
