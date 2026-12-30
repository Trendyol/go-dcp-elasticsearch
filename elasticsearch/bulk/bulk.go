package bulk

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"

	"github.com/Trendyol/go-dcp/logger"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp-elasticsearch/helper"
	"github.com/Trendyol/go-dcp/models"
	jsoniter "github.com/json-iterator/go"
)

const (
	maxRetainedArenaCap         = 16 * 1024 * 1024
	minArenaCompactThreshold    = 1024 * 1024
	defaultShutdownDrainTimeout = 15 * time.Second
	eofRetryInitialInterval     = 50 * time.Millisecond
	eofRetryMaxInterval         = 2 * time.Second
	maxAggregatedErrorBytes     = 64 * 1024
	maxResponseErrorPreviewSize = 4096
)

var errShutdownCanceled = fmt.Errorf("bulk request canceled during shutdown: %w", context.Canceled)

const (
	versionConflictExceptionType = "version_conflict_engine_exception"
	bulkOpIndex                  = "index"
	bulkOpCreate                 = "create"
	bulkOpUpdate                 = "update"
	bulkOpDelete                 = "delete"
)

func normalizeConflictPolicy(policy *config.VersionConflictPolicy) config.VersionConflictPolicy {
	if policy != nil && *policy == config.VersionConflictPolicyIgnoreExternal {
		return config.VersionConflictPolicyIgnoreExternal
	}
	return config.VersionConflictPolicyStrict
}

func (b *Bulk) conflictPolicyForCluster(
	clusterKey string,
	settings config.Elasticsearch,
) config.VersionConflictPolicy {
	if settings.VersionConflictPolicy != nil {
		return normalizeConflictPolicy(settings.VersionConflictPolicy)
	}
	// Direct NewBulk callers may skip config.ApplyDefaults; inherit the root policy.
	if clusterKey != "" && b != nil && b.config != nil {
		return normalizeConflictPolicy(b.config.Elasticsearch.VersionConflictPolicy)
	}
	return config.VersionConflictPolicyStrict
}

func expectedResponseOperation(actionType document.EsAction) string {
	switch actionType {
	case document.Index:
		return bulkOpIndex
	case document.Delete:
		return bulkOpDelete
	case document.DocUpdate, document.ScriptUpdate:
		return bulkOpUpdate
	default:
		return ""
	}
}

func isBulkResponseOperation(op string) bool {
	switch op {
	case bulkOpIndex, bulkOpCreate, bulkOpUpdate, bulkOpDelete:
		return true
	default:
		return false
	}
}

func shouldIgnoreVersionConflict(
	action *document.ESActionDocument,
	ie bulkItemError,
	clusterPolicy config.VersionConflictPolicy,
) bool {
	if action == nil || ie.op != expectedResponseOperation(action.Type) ||
		ie.status != http.StatusConflict || ie.errType != versionConflictExceptionType {
		return false
	}
	if _, ok := action.ExternalVersion(); !ok {
		return false
	}
	switch action.ConflictPolicy() {
	case document.ConflictPolicyIgnore:
		return true
	case document.ConflictPolicyStrict:
		return false
	case document.ConflictPolicyInherit:
		return clusterPolicy == config.VersionConflictPolicyIgnoreExternal
	default:
		return false
	}
}

type Bulk struct {
	latestEventTime         time.Time
	sinkResponseHandler     dcpElasticsearch.SinkResponseHandler
	metric                  *Metric
	config                  *config.Config
	batchKeys               map[string]int
	dcpCheckpointCommit     func()
	batchTicker             *time.Ticker
	stopCh                  chan struct{}
	reqCtx                  context.Context
	reqCancel               context.CancelFunc
	esClients               map[string]*client.Client
	clusterReqCounters      map[string]*clusterRequestCounters
	pipeline                *bulkPipeline
	typeName                []byte
	ndjsonArena             []byte
	keyBuf                  []byte
	batchActions            []document.ESActionDocument
	batchItems              []dcpElasticsearch.BatchItem
	batch                   []*dcpElasticsearch.BatchItem
	pendingAcks             []func()
	processLatencyHist      latencyHistogram
	bulkRequestDurationHist latencyHistogram
	defaultReqCounters      clusterRequestCounters
	batchIndex              int
	batchSize               int
	batchSizeLimit          int
	batchTickerDuration     time.Duration
	shutdownDrainTimeout    time.Duration
	batchByteSizeLimit      int
	batchByteSize           int
	concurrentRequest       int
	bulkInFlight            atomic.Int64
	actionSkippedTotal      atomic.Uint64
	retryTransportTotal     atomic.Uint64
	retryStatusTotal        atomic.Uint64
	retryItemStatusTotal    atomic.Uint64
	flushLock               sync.Mutex
	commitMu                sync.Mutex
	loopMu                  sync.Mutex
	loopsWG                 sync.WaitGroup
	metricCounterMutex      sync.Mutex
	syncFatalMu             sync.Mutex
	syncFatal               any
	closeOnce               sync.Once
	hasUncommittedAcks      atomic.Bool
	forceCommit             atomic.Bool
	stopping                atomic.Bool
	shuttingDown            atomic.Bool
	syncCanceled            atomic.Bool
	closing                 atomic.Bool
	manualCommit            bool
	isDcpRebalancing        bool
}

type Metric struct {
	IndexingSuccessActionCounter  map[string]int64
	IndexingErrorActionCounter    map[string]int64
	DeletionSuccessActionCounter  map[string]int64
	DeletionErrorActionCounter    map[string]int64
	IndexingConflictActionCounter map[string]int64
	DeletionConflictActionCounter map[string]int64
	ProcessLatencyMs              int64
	BulkRequestProcessLatencyMs   int64
	BulkRequestSize               int64
	BulkRequestByteSize           int64
}

func NewBulk(
	cfg *config.Config,
	dcpCheckpointCommit func(),
	esClients map[string]*client.Client,
	sinkResponseHandler dcpElasticsearch.SinkResponseHandler,
) (*Bulk, error) {
	if cfg == nil {
		return nil, errors.New("bulk: config cannot be nil")
	}
	if esClients == nil || esClients[""] == nil {
		return nil, errors.New("bulk: elasticsearch clients map must include default cluster (empty key)")
	}

	byteLimit, err := config.ParseBatchByteSizeLimit(cfg.Elasticsearch.BatchByteSizeLimit)
	if err != nil {
		return nil, fmt.Errorf("bulk: %w", err)
	}
	initialCap := max(cfg.Elasticsearch.BatchSizeLimit, 0)
	normalizedClients := make(map[string]*client.Client, len(esClients))
	var clusterReqCounters map[string]*clusterRequestCounters
	if len(esClients) > 1 {
		clusterReqCounters = make(map[string]*clusterRequestCounters, len(esClients)-1)
	}
	for rawKey, esClient := range esClients {
		if esClient == nil {
			return nil, fmt.Errorf("bulk: elasticsearch client for cluster %q cannot be nil", rawKey)
		}
		nk := config.NormalizeClusterKey(rawKey)
		if _, dup := normalizedClients[nk]; dup {
			return nil, fmt.Errorf("bulk: duplicate elasticsearch cluster key after normalization %q", nk)
		}
		normalizedClients[nk] = esClient
		if nk != "" {
			clusterReqCounters[nk] = &clusterRequestCounters{}
		}
	}

	reqCtx, reqCancel := context.WithCancel(context.Background())
	b := &Bulk{
		batchTickerDuration:  cfg.Elasticsearch.BatchTickerDuration,
		shutdownDrainTimeout: defaultShutdownDrainTimeout,
		batchSizeLimit:       cfg.Elasticsearch.BatchSizeLimit,
		batchByteSizeLimit:   byteLimit,
		stopCh:               make(chan struct{}),
		reqCtx:               reqCtx,
		reqCancel:            reqCancel,
		dcpCheckpointCommit:  dcpCheckpointCommit,
		esClients:            normalizedClients,
		clusterReqCounters:   clusterReqCounters,
		metric: &Metric{
			IndexingSuccessActionCounter:  make(map[string]int64),
			IndexingErrorActionCounter:    make(map[string]int64),
			DeletionSuccessActionCounter:  make(map[string]int64),
			DeletionErrorActionCounter:    make(map[string]int64),
			IndexingConflictActionCounter: make(map[string]int64),
			DeletionConflictActionCounter: make(map[string]int64),
		},
		config:              cfg,
		typeName:            helper.Byte(cfg.Elasticsearch.TypeName),
		concurrentRequest:   cfg.Elasticsearch.ConcurrentRequest,
		batchActions:        make([]document.ESActionDocument, 0, initialCap),
		batchItems:          make([]dcpElasticsearch.BatchItem, 0, initialCap),
		batch:               make([]*dcpElasticsearch.BatchItem, 0, initialCap),
		batchKeys:           make(map[string]int, initialCap),
		sinkResponseHandler: sinkResponseHandler,
		manualCommit:        strings.EqualFold(strings.TrimSpace(cfg.Dcp.Checkpoint.Type), "manual"),
	}
	if cfg.Elasticsearch.ConcurrentRequest > 1 {
		b.pipeline = newBulkPipeline(cfg.Elasticsearch.ConcurrentRequest)
	}

	if sinkResponseHandler != nil {
		succeeded := false
		defer func() {
			if !succeeded {
				reqCancel()
			}
		}()
		sinkResponseHandler.OnInit(&dcpElasticsearch.SinkResponseHandlerInitContext{
			Config:               cfg,
			ElasticsearchClient:  normalizedClients[""],
			ElasticsearchClients: maps.Clone(normalizedClients),
		})
		succeeded = true
	}

	return b, nil
}

func (b *Bulk) isClosed() bool {
	if b.closing.Load() {
		return true
	}
	if b.stopCh != nil {
		select {
		case <-b.stopCh:
			return true
		default:
		}
	}
	return false
}

func (b *Bulk) requestContext() context.Context {
	if b.reqCtx != nil {
		return b.reqCtx
	}
	return context.Background()
}

// IsClosed reports whether Cancel or Close has been initiated on this Bulk processor.
func (b *Bulk) IsClosed() bool {
	return b == nil || b.isClosed()
}

// SetStopping toggles graceful stream-stop mode so straggler flushes do not
// panic inside go-dcp's cleanupOnce teardown path; non-cancellation fatal errors
// remain latched for retrieval via TakeFatalErr.
func (b *Bulk) SetStopping(stopping bool) {
	if b == nil {
		return
	}
	b.stopping.Store(stopping)
}

// MarkShuttingDown permanently latches shutdown mode so concurrent stream-start
// or rebalance-end hooks cannot clear stopping or forceCommit during teardown.
func (b *Bulk) MarkShuttingDown() {
	if b == nil {
		return
	}
	b.shuttingDown.Store(true)
	b.stopping.Store(true)
	b.forceCommit.Store(true)
}

// IsShuttingDown reports whether permanent shutdown mode has been latched.
func (b *Bulk) IsShuttingDown() bool {
	return b != nil && b.shuttingDown.Load()
}

// IsStopping reports whether the stream is in graceful stop or shutdown mode.
func (b *Bulk) IsStopping() bool {
	return b != nil && (b.stopping.Load() || b.shuttingDown.Load())
}

func (b *Bulk) isStopping() bool {
	return b.stopping.Load() || b.shuttingDown.Load()
}

func (b *Bulk) isForceCommit() bool {
	return b.forceCommit.Load() || b.shuttingDown.Load()
}

func (b *Bulk) isShutdownCancellation(err error) bool {
	if b.requestContext().Err() != nil {
		return true
	}
	return errors.Is(err, context.Canceled) && (b.isClosed() || b.isStopping())
}

func (b *Bulk) isShutdownPanic(err error) bool {
	return errors.Is(err, errShutdownCanceled) ||
		(errors.Is(err, context.Canceled) && (b.isClosed() || b.requestContext().Err() != nil))
}

func (b *Bulk) isShutdownPanicVal(v any) bool {
	err, ok := v.(error)
	return ok && b.isShutdownPanic(err)
}

func (b *Bulk) recordSyncFatal(val any) {
	if val == nil {
		return
	}
	b.syncFatalMu.Lock()
	if b.syncFatal == nil {
		b.syncFatal = val
	}
	b.syncFatalMu.Unlock()
}

func (b *Bulk) peekSyncFatal() any {
	b.syncFatalMu.Lock()
	sf := b.syncFatal
	b.syncFatalMu.Unlock()
	return sf
}

func (b *Bulk) takeSyncFatal() any {
	b.syncFatalMu.Lock()
	sf := b.syncFatal
	b.syncFatal = nil
	b.syncFatalMu.Unlock()
	return sf
}

func (b *Bulk) isSyncHalted() bool {
	return b.isClosed() || b.syncCanceled.Load() || b.peekSyncFatal() != nil
}

func (b *Bulk) hasFatalErr() bool {
	if b.peekSyncFatal() != nil {
		return true
	}
	return b.pipeline != nil && b.pipeline.hasFatal()
}

// TakeFatalErr returns and clears any latched fatal error captured during
// async execution or suppressed during graceful stream stop.
func (b *Bulk) TakeFatalErr() any {
	if b == nil {
		return nil
	}
	sf := b.takeSyncFatal()
	var pf any
	if b.pipeline != nil {
		pf = b.pipeline.takeFatal()
	}
	if sf != nil {
		return sf
	}
	return pf
}

// Cancel aborts any in-flight Elasticsearch bulk HTTP calls and stops further retries.
func (b *Bulk) Cancel() {
	if b == nil {
		return
	}
	b.closing.Store(true)
	if b.reqCancel != nil {
		b.reqCancel()
	}
	if b.pipeline != nil {
		b.pipeline.wake()
	}
}

func (b *Bulk) enterLoop() bool {
	b.loopMu.Lock()
	defer b.loopMu.Unlock()
	if b.isClosed() {
		return false
	}
	b.loopsWG.Add(1)
	return true
}

func (b *Bulk) sleepRetry(d time.Duration) bool {
	if b.isClosed() {
		return false
	}
	if err := b.requestContext().Err(); err != nil {
		return false
	}
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-b.stopCh:
		return false
	case <-b.requestContext().Done():
		return false
	case <-timer.C:
		return !b.isClosed()
	}
}

// StartBulk runs the periodic batch flush loop for direct Bulk.AddActions callers.
// The connector itself delegates batching to go-dcp's BatchConsumer.
func (b *Bulk) StartBulk() {
	if !b.enterLoop() {
		return
	}
	defer b.loopsWG.Done()

	b.flushLock.Lock()
	if b.isClosed() {
		b.flushLock.Unlock()
		return
	}
	if b.batchTicker == nil && b.batchTickerDuration > 0 {
		b.batchTicker = time.NewTicker(b.batchTickerDuration)
	}
	ticker := b.batchTicker
	b.flushLock.Unlock()

	var batchCh <-chan time.Time
	if ticker != nil {
		batchCh = ticker.C
		defer func() {
			b.flushLock.Lock()
			ticker.Stop()
			if b.batchTicker == ticker {
				b.batchTicker = nil
			}
			b.flushLock.Unlock()
		}()
	}
	for {
		if b.isClosed() {
			return
		}
		select {
		case <-b.stopCh:
			return
		case <-batchCh:
			if b.isClosed() {
				return
			}
			b.flushMessages()
		}
	}
}

// SetForceCommit toggles synchronous pipeline draining on ProcessBatch during
// graceful shutdown and rebalance transitions so in-flight batches finish and
// invoke batch.Ack() before checkpoint saves or vBucket release.
func (b *Bulk) SetForceCommit(force bool) {
	if b == nil {
		return
	}
	b.forceCommit.Store(force)
}

// Drain waits until all in-flight concurrent bulk requests finish and their
// FIFO acknowledgments execute, panicking if a batch encountered a latched fatal error.
func (b *Bulk) Drain() {
	if b.pipeline != nil {
		b.pipeline.drain(true)
	}
	if sf := b.takeSyncFatal(); sf != nil {
		panic(sf)
	}
}

// DrainErr waits until all in-flight concurrent bulk requests finish without
// panicking, logging and returning any latched fatal error (leaving it latched).
func (b *Bulk) DrainErr() any {
	if b.pipeline != nil {
		if fatal := b.pipeline.drain(false); fatal != nil {
			logger.Log.Error("async bulk pipeline finished with fatal error", "error", fatal)
			return fatal
		}
	}
	if sf := b.peekSyncFatal(); sf != nil {
		logger.Log.Error("bulk processor has latched fatal error", "error", sf)
		return sf
	}
	return nil
}

func (b *Bulk) drainNoPanic() {
	_ = b.DrainErr()
}

// FlushPendingCommit persists acknowledged offsets in manual checkpoint mode
// if any have accumulated since the last commit. It is a no-op in auto mode.
func (b *Bulk) FlushPendingCommit() {
	if b == nil || !b.manualCommit {
		return
	}
	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	if b.hasUncommittedAcks.Swap(false) && b.dcpCheckpointCommit != nil {
		b.dcpCheckpointCommit()
	}
}

func (b *Bulk) PrepareStartRebalancing() {
	_ = b.DrainErr()

	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	b.isDcpRebalancing = true
	b.hasUncommittedAcks.Store(false)
	b.resetBatchLocked()
}

func (b *Bulk) PrepareEndRebalancing() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	b.isDcpRebalancing = false
}

func (b *Bulk) shouldFlushLocked() bool {
	return (b.batchSizeLimit > 0 && b.batchSize >= b.batchSizeLimit) ||
		(b.batchByteSizeLimit > 0 && b.batchByteSize >= b.batchByteSizeLimit)
}

func (b *Bulk) prepareActionLocked(
	action document.ESActionDocument,
	eventTime time.Time,
	collectionName string,
) document.ESActionDocument {
	clusterKey := config.NormalizeClusterKey(action.ClusterKey)
	action.ClusterKey = clusterKey
	action.EventTime = eventTime
	if clusterKey != "" {
		if _, ok := b.esClients[clusterKey]; !ok {
			err := fmt.Errorf("unknown elasticsearch cluster key %q", clusterKey)
			logger.Log.Error("error while validating cluster key", "error", err)
			panic(err)
		}
	}
	action.IndexName = b.getIndexName(collectionName, action.IndexName, clusterKey)
	return action
}

func compactArena(arena []byte, items []*dcpElasticsearch.BatchItem, liveBytes int) []byte {
	next := make([]byte, 0, max(liveBytes, 1024))
	for _, item := range items {
		if item == nil || len(item.Bytes) == 0 {
			continue
		}
		start := len(next)
		next = append(next, item.Bytes...)
		item.Bytes = next[start:len(next):len(next)]
	}
	_ = arena
	return next
}

func isTailSlice(arena, prev []byte) bool {
	if len(prev) == 0 || len(prev) > len(arena) {
		return false
	}
	return &prev[0] == &arena[len(arena)-len(prev)]
}

func (b *Bulk) arenaCompactThreshold() int {
	if b.batchByteSizeLimit > 0 {
		return max(b.batchByteSizeLimit*2, minArenaCompactThreshold)
	}
	return maxRetainedArenaCap
}

func overwriteBatchAction(
	arena *[]byte,
	actions []document.ESActionDocument,
	batch []*dcpElasticsearch.BatchItem,
	batchBytes *int,
	batchIndex int,
	action document.ESActionDocument,
	encoded []byte,
	compactThreshold int,
) {
	prev := batch[batchIndex].Bytes
	if isTailSlice(*arena, prev) {
		*arena = (*arena)[:len(*arena)-len(prev)]
	}
	start := len(*arena)
	*arena = append(*arena, encoded...)
	value := (*arena)[start:len(*arena):len(*arena)]
	*batchBytes += len(value) - len(prev)
	actions[batchIndex] = action
	batch[batchIndex].Action = &actions[batchIndex]
	batch[batchIndex].Bytes = value
	batch[batchIndex].IsSkipped = false
	if len(*arena) > compactThreshold && *batchBytes < len(*arena)/2 {
		*arena = compactArena(*arena, batch, *batchBytes)
	}
}

func (b *Bulk) appendSingleActionLocked(
	action document.ESActionDocument,
	encoded []byte,
) {
	if b.batchKeys == nil {
		b.batchKeys = make(map[string]int, max(b.batchSizeLimit, 0))
	}

	b.keyBuf = appendActionKey(b.keyBuf[:0], action)
	if batchIndex, ok := b.batchKeys[string(b.keyBuf)]; ok {
		overwriteBatchAction(
			&b.ndjsonArena, b.batchActions, b.batch, &b.batchByteSize,
			batchIndex, action, encoded, b.arenaCompactThreshold(),
		)
		return
	}

	start := len(b.ndjsonArena)
	b.ndjsonArena = append(b.ndjsonArena, encoded...)
	value := b.ndjsonArena[start:len(b.ndjsonArena):len(b.ndjsonArena)]

	prevActionCap := cap(b.batchActions)
	b.batchActions = append(b.batchActions, action)
	if cap(b.batchActions) != prevActionCap {
		for j := range b.batchItems {
			b.batchItems[j].Action = &b.batchActions[j]
		}
	}
	actionPtr := &b.batchActions[len(b.batchActions)-1]

	prevCap := cap(b.batchItems)
	b.batchItems = append(b.batchItems, dcpElasticsearch.BatchItem{Action: actionPtr, Bytes: value})
	if cap(b.batchItems) != prevCap {
		for j := range b.batch {
			b.batch[j] = &b.batchItems[j]
		}
	}
	b.batch = append(b.batch, &b.batchItems[len(b.batchItems)-1])
	b.batchKeys[string(b.keyBuf)] = b.batchIndex
	b.batchIndex++
	b.batchSize++
	b.batchByteSize += len(value)
}

func (b *Bulk) appendActionsLocked(
	eventTime time.Time,
	actions []document.ESActionDocument,
	collectionName string,
) {
	if len(actions) > 0 && !eventTime.IsZero() && eventTime.After(b.latestEventTime) {
		b.latestEventTime = eventTime
	}
	var scratch []byte
	for i := range actions {
		action := b.prepareActionLocked(actions[i], eventTime, collectionName)
		scratch = appendActionJSON(scratch[:0], &action, b.typeName)
		b.appendSingleActionLocked(action, scratch)
	}
}

func (b *Bulk) AddActions(
	ctx *models.ListenerContext,
	eventTime time.Time,
	actions []document.ESActionDocument,
	collectionName string,
	isLastChunk bool,
) {
	if b.isClosed() || b.syncCanceled.Load() {
		return
	}
	if b.peekSyncFatal() != nil {
		if b.isStopping() || b.isClosed() {
			return
		}
		if sf := b.takeSyncFatal(); sf != nil {
			panic(sf)
		}
	}
	shouldFlush, added := b.addActionsUnderLock(ctx, eventTime, actions, collectionName, isLastChunk)
	if !added {
		return
	}
	if shouldFlush {
		b.flushMessages()
	} else if isLastChunk {
		b.recordProcessLatency(eventTime)
	}
}

func (b *Bulk) addActionsUnderLock(
	ctx *models.ListenerContext,
	eventTime time.Time,
	actions []document.ESActionDocument,
	collectionName string,
	isLastChunk bool,
) (shouldFlush, added bool) {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.isSyncHalted() {
		return false, false
	}
	if b.isDcpRebalancing {
		logger.Log.Warn("could not add new message to batch while rebalancing")
		return false, false
	}
	var scratch []byte
	for i := range actions {
		action := b.prepareActionLocked(actions[i], eventTime, collectionName)
		scratch = appendActionJSON(scratch[:0], &action, b.typeName)
		b.keyBuf = appendActionKey(b.keyBuf[:0], action)
		mustFlush, isUpdate, prevLen := checkExistingBatchKey(b.batchKeys, b.batch, b.keyBuf, &action)
		if mustFlush || b.wouldExceedLimit(b.batchSize, b.batchByteSize, len(scratch), isUpdate, prevLen) {
			if !b.flushLocked() || b.isSyncHalted() {
				return false, false
			}
		}
		if !eventTime.IsZero() && eventTime.After(b.latestEventTime) {
			b.latestEventTime = eventTime
		}
		b.appendSingleActionLocked(action, scratch)
		if i < len(actions)-1 && b.shouldFlushLocked() {
			if !b.flushLocked() || b.isSyncHalted() {
				return false, false
			}
		}
	}
	if isLastChunk && ctx != nil && ctx.Ack != nil {
		b.pendingAcks = append(b.pendingAcks, ctx.Ack)
	}
	return b.shouldFlushLocked(), true
}

func (b *Bulk) appendSingleActionToSlot(
	slot *batchSlot,
	action document.ESActionDocument,
	encoded []byte,
) {
	if slot.batchKeys == nil {
		slot.batchKeys = make(map[string]int, max(b.batchSizeLimit, 0))
	}

	slot.keyBuf = appendActionKey(slot.keyBuf[:0], action)
	if batchIndex, ok := slot.batchKeys[string(slot.keyBuf)]; ok {
		overwriteBatchAction(
			&slot.ndjsonArena, slot.actions, slot.batch, &slot.batchBytes,
			batchIndex, action, encoded, b.arenaCompactThreshold(),
		)
		return
	}

	start := len(slot.ndjsonArena)
	slot.ndjsonArena = append(slot.ndjsonArena, encoded...)
	value := slot.ndjsonArena[start:len(slot.ndjsonArena):len(slot.ndjsonArena)]

	prevActionCap := cap(slot.actions)
	slot.actions = append(slot.actions, action)
	if cap(slot.actions) != prevActionCap {
		for j := range slot.batchItems {
			slot.batchItems[j].Action = &slot.actions[j]
		}
	}
	actionPtr := &slot.actions[len(slot.actions)-1]

	prevCap := cap(slot.batchItems)
	slot.batchItems = append(slot.batchItems, dcpElasticsearch.BatchItem{Action: actionPtr, Bytes: value})
	if cap(slot.batchItems) != prevCap {
		for j := range slot.batch {
			slot.batch[j] = &slot.batchItems[j]
		}
	}
	slot.batch = append(slot.batch, &slot.batchItems[len(slot.batchItems)-1])
	slot.batchKeys[string(slot.keyBuf)] = slot.batchSize
	slot.batchSize++
	slot.batchBytes += len(value)
}

func (b *Bulk) appendActionsToSlot(
	slot *batchSlot,
	eventTime time.Time,
	actions []document.ESActionDocument,
	collectionName string,
) {
	if len(actions) > 0 && !eventTime.IsZero() && eventTime.After(slot.latestEventTime) {
		slot.latestEventTime = eventTime
	}
	var scratch []byte
	for i := range actions {
		action := b.prepareActionLocked(actions[i], eventTime, collectionName)
		scratch = appendActionJSON(scratch[:0], &action, b.typeName)
		b.appendSingleActionToSlot(slot, action, scratch)
	}
}

func (b *Bulk) executeSlotSafe(slot *batchSlot) (panicVal any, canceled bool) {
	defer func() {
		if r := recover(); r != nil {
			if err, ok := r.(error); ok && b.isShutdownPanic(err) {
				canceled = true
				return
			}
			panicVal = r
		}
	}()
	canceled = b.executeBatch(slot.batch, slot.batchSize, slot.batchBytes, slot.latestEventTime)
	return nil, canceled
}

func (b *Bulk) executeBatch(items []*dcpElasticsearch.BatchItem, size, byteSize int, latestEventTime time.Time) bool {
	if len(items) == 0 {
		return false
	}
	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnBeforeBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: items,
		})
	}
	err := b.sendBatch(items, size, byteSize, latestEventTime)
	if errors.Is(err, errShutdownCanceled) {
		return true
	}
	if err != nil && b.sinkResponseHandler == nil {
		logger.Log.Error("error while bulk request", "error", err)
		panic(err)
	}
	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnAfterBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: items,
		})
	}
	return false
}

// ProcessBatch maps and dispatches an owned micro-batch from go-dcp's BatchConsumer.
// When concurrentRequest > 1, up to concurrentRequest full bulk requests (each up to
// batchSizeLimit / batchByteSizeLimit) run concurrently with per-key ordering and
// strict FIFO offset acknowledgment.
func (b *Bulk) ProcessBatch(
	count int,
	mapAt func(i int) (eventTime time.Time, collectionName string, actions []document.ESActionDocument),
	ackFn func(),
	commitFn func(),
) {
	if count <= 0 || b.isClosed() {
		return
	}
	if b.pipeline != nil {
		b.processBatchPipelined(count, mapAt, ackFn, commitFn)
		return
	}
	if b.syncCanceled.Load() {
		return
	}
	if b.peekSyncFatal() != nil {
		if b.isStopping() || b.isClosed() {
			return
		}
		if sf := b.takeSyncFatal(); sf != nil {
			panic(sf)
		}
	}
	for i := range count {
		if b.isClosed() {
			return
		}
		eventTime, collectionName, actions := mapAt(i)
		if len(actions) == 0 {
			continue
		}
		if !b.enqueueBatchActions(eventTime, collectionName, actions) {
			return
		}
	}

	if !b.flushPendingUnderLock() {
		return
	}

	if ackFn != nil {
		ackFn()
	}
	b.commitAfterAck(commitFn)
}

func (b *Bulk) processBatchPipelined(
	count int,
	mapAt func(i int) (eventTime time.Time, collectionName string, actions []document.ESActionDocument),
	ackFn func(),
	commitFn func(),
) {
	if !b.pipeline.beginMapping(b) {
		return
	}
	mappingActive := true
	defer func() {
		if mappingActive {
			b.pipeline.endMapping()
		}
	}()

	slot, ok := b.pipeline.acquireSlot(b, b.batchSizeLimit)
	if !ok {
		return
	}
	defer func() {
		if slot != nil {
			b.pipeline.recycleSlot(slot, b.batchSizeLimit)
		}
	}()

	var scratch []byte
	for i := range count {
		if b.isClosed() {
			return
		}
		eventTime, collectionName, actions := mapAt(i)
		if len(actions) == 0 {
			continue
		}
		var cont bool
		scratch, cont = b.enqueueSlotActions(&slot, scratch, eventTime, collectionName, actions, i < count-1)
		if !cont {
			return
		}
	}

	if slot.batchSize > 0 {
		s := slot
		slot = nil
		mappingActive = false
		if !b.pipeline.submit(b, s, ackFn, commitFn, true) {
			return
		}
	} else {
		s := slot
		slot = nil
		b.pipeline.recycleSlot(s, b.batchSizeLimit)
		mappingActive = false
		if !b.pipeline.submitSkipped(b, ackFn, commitFn, true) {
			return
		}
	}
	// During graceful stop or rebalance (forceCommit), drain synchronously so
	// stragglers finish and ack before checkpoint save or vBucket release.
	// During stop/close, use DrainErr so go-dcp's cleanupOnce finishes cleanly.
	if b.isForceCommit() {
		if b.isStopping() || b.isClosed() {
			_ = b.DrainErr()
		} else {
			b.Drain()
		}
	}
}

// requiresOrderedFlush reports whether an action must not be coalesced with
// another action for the same key in the same batch. Both valid external
// versions and invalid concurrency combinations (including standalone
// ConflictPolicyIgnore) return true so in-batch deduplication never drops a
// versioned write or a reportable validation failure.
func requiresOrderedFlush(a *document.ESActionDocument) bool {
	if a == nil {
		return false
	}
	_, ok := a.ExternalVersion()
	return ok || a.ValidateConcurrency() != nil
}

// checkExistingBatchKey reports whether the incoming action may overwrite an
// existing same-key entry in the batch. External-versioned actions (and invalid
// external-version attempts) must be flushed in order instead of coalesced.
func checkExistingBatchKey(
	keys map[string]int,
	batch []*dcpElasticsearch.BatchItem,
	keyBuf []byte,
	incoming *document.ESActionDocument,
) (mustFlush, isUpdate bool, prevLen int) {
	prevIdx, exists := keys[string(keyBuf)]
	if !exists {
		return false, false, 0
	}
	prevAction := batch[prevIdx].Action
	if requiresOrderedFlush(incoming) || requiresOrderedFlush(prevAction) {
		return true, false, 0
	}
	return false, true, len(batch[prevIdx].Bytes)
}

func (b *Bulk) wouldExceedLimit(curSize, curBytes, addBytes int, isUpdate bool, prevBytes int) bool {
	if curSize == 0 {
		return false
	}
	if !isUpdate && b.batchSizeLimit > 0 && curSize+1 > b.batchSizeLimit {
		return true
	}
	if b.batchByteSizeLimit > 0 {
		nextBytes := curBytes + addBytes
		if isUpdate {
			nextBytes -= prevBytes
		}
		if nextBytes > b.batchByteSizeLimit {
			return true
		}
	}
	return false
}

func (b *Bulk) enqueueSlotActions(
	slotPtr **batchSlot,
	scratch []byte,
	eventTime time.Time,
	collectionName string,
	actions []document.ESActionDocument,
	hasMoreItems bool,
) ([]byte, bool) {
	submitCurrent := func() bool {
		s := *slotPtr
		*slotPtr = nil
		if !b.pipeline.submit(b, s, nil, nil, false) {
			return false
		}
		next, ok := b.pipeline.acquireSlot(b, b.batchSizeLimit)
		if !ok {
			return false
		}
		*slotPtr = next
		return true
	}
	for i := range actions {
		action := b.prepareActionLocked(actions[i], eventTime, collectionName)
		scratch = appendActionJSON(scratch[:0], &action, b.typeName)
		slot := *slotPtr
		slot.keyBuf = appendActionKey(slot.keyBuf[:0], action)
		mustFlush, isUpdate, prevLen := checkExistingBatchKey(slot.batchKeys, slot.batch, slot.keyBuf, &action)
		if mustFlush || b.wouldExceedLimit(slot.batchSize, slot.batchBytes, len(scratch), isUpdate, prevLen) {
			if !submitCurrent() {
				return scratch, false
			}
			slot = *slotPtr
		}
		if !eventTime.IsZero() && eventTime.After(slot.latestEventTime) {
			slot.latestEventTime = eventTime
		}
		b.appendSingleActionToSlot(slot, action, scratch)

		more := hasMoreItems || i < len(actions)-1
		if more && slot.shouldFlush(b.batchSizeLimit, b.batchByteSizeLimit) {
			if !submitCurrent() {
				return scratch, false
			}
		}
	}
	return scratch, true
}

func (b *Bulk) flushPendingUnderLock() bool {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.isSyncHalted() {
		return false
	}
	if len(b.batch) > 0 {
		return b.flushLocked()
	}
	return true
}

func (b *Bulk) enqueueBatchActions(eventTime time.Time, collectionName string, actions []document.ESActionDocument) bool {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.isSyncHalted() {
		return false
	}

	var scratch []byte
	for i := range actions {
		action := b.prepareActionLocked(actions[i], eventTime, collectionName)
		scratch = appendActionJSON(scratch[:0], &action, b.typeName)
		b.keyBuf = appendActionKey(b.keyBuf[:0], action)
		mustFlush, isUpdate, prevLen := checkExistingBatchKey(b.batchKeys, b.batch, b.keyBuf, &action)
		if mustFlush || b.wouldExceedLimit(b.batchSize, b.batchByteSize, len(scratch), isUpdate, prevLen) {
			if !b.flushLocked() || b.isSyncHalted() {
				return false
			}
		}
		if !eventTime.IsZero() && eventTime.After(b.latestEventTime) {
			b.latestEventTime = eventTime
		}
		b.appendSingleActionLocked(action, scratch)
		if b.shouldFlushLocked() {
			if !b.flushLocked() || b.isClosed() {
				return false
			}
		}
	}
	return true
}

func (b *Bulk) resetBatchLocked() {
	maxCap := maxRetainedSliceCap(b.batchSizeLimit)
	detach := b.sinkResponseHandler != nil
	nextCap := detachedSliceCap(b.batchSizeLimit, len(b.batchActions), detach)
	// Detach batch, batchItems, batchActions, and ndjsonArena when a SinkResponseHandler
	// is installed so slices, *BatchItem pointers, actions, and Bytes retained by
	// OnBeforeBulk/OnAfterBulk remain valid and race-free after batch reset.
	if detach || cap(b.batch) > maxCap {
		b.batch = make([]*dcpElasticsearch.BatchItem, 0, nextCap)
	} else {
		clear(b.batch)
		b.batch = b.batch[:0]
	}
	if detach || cap(b.batchItems) > maxCap {
		b.batchItems = make([]dcpElasticsearch.BatchItem, 0, nextCap)
	} else {
		clear(b.batchItems)
		b.batchItems = b.batchItems[:0]
	}
	if detach || cap(b.batchActions) > maxCap {
		b.batchActions = make([]document.ESActionDocument, 0, nextCap)
	} else {
		clear(b.batchActions)
		b.batchActions = b.batchActions[:0]
	}
	if cap(b.pendingAcks) > maxCap {
		b.pendingAcks = nil
	} else {
		clear(b.pendingAcks)
		b.pendingAcks = b.pendingAcks[:0]
	}
	if detach || cap(b.ndjsonArena) > maxRetainedArenaCap {
		b.ndjsonArena = nil
	} else {
		b.ndjsonArena = b.ndjsonArena[:0]
	}
	if cap(b.keyBuf) > maxRetainedKeyBufCap {
		b.keyBuf = nil
	} else {
		b.keyBuf = b.keyBuf[:0]
	}
	if len(b.batchKeys) > maxCap {
		b.batchKeys = make(map[string]int, max(b.batchSizeLimit, 0))
	} else {
		clear(b.batchKeys)
	}
	b.latestEventTime = time.Time{}
	b.batchIndex = 0
	b.batchSize = 0
	b.batchByteSize = 0
}

func (b *Bulk) runCommitLocked(commit func()) {
	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	b.hasUncommittedAcks.Store(false)
	commit()
}

func (b *Bulk) commitAfterAck(commitFn func()) {
	if !b.manualCommit {
		return
	}
	commit := commitFn
	if commit == nil {
		commit = b.dcpCheckpointCommit
	}
	if commit == nil {
		return
	}
	b.runCommitLocked(commit)
}

var (
	indexPrefix                  = helper.Byte(`{"index":{"_index":"`)
	deletePrefix                 = helper.Byte(`{"delete":{"_index":"`)
	updatePrefix                 = helper.Byte(`{"update":{"_index":"`)
	scriptPrefix                 = helper.Byte(`{"script":`)
	idPrefix                     = helper.Byte(`","_id":"`)
	typePrefix                   = helper.Byte(`","_type":"`)
	routingPrefix                = helper.Byte(`","routing":"`)
	versionPrefix                = helper.Byte(`","version":`)
	versionTypeExternalSuffix    = helper.Byte(`,"version_type":"external"}}`)
	versionTypeExternalGTESuffix = helper.Byte(`,"version_type":"external_gte"}}`)
	postFix                      = helper.Byte(`"}}`)
	scriptPostfix                = helper.Byte(`,"scripted_upsert":true,"upsert":{}}`)
	updateDocPrefix              = helper.Byte(`{"doc":`)
	updateDocPostfix             = helper.Byte(`, "doc_as_upsert":true}`)
)

func appendCompactSource(dst, source []byte) []byte {
	if !bytes.ContainsAny(source, "\r\n") {
		return append(dst, source...)
	}
	var compacted bytes.Buffer
	compacted.Grow(len(source))
	if err := json.Compact(&compacted, source); err == nil {
		return append(dst, compacted.Bytes()...)
	}
	// Invalid JSON containing raw newlines: replace CR/LF with spaces so it cannot
	// break NDJSON framing or inject additional bulk actions; ES still rejects the item.
	for _, ch := range source {
		if ch == '\r' || ch == '\n' {
			dst = append(dst, ' ')
		} else {
			dst = append(dst, ch)
		}
	}
	return dst
}

func appendActionJSON(meta []byte, action *document.ESActionDocument, typeName []byte) []byte {
	if err := action.ValidateConcurrency(); err != nil {
		// Invalid external-version attempts are isolated at send time; never encode
		// them as an unconditional index/delete request in the meantime.
		return meta[:0]
	}
	switch action.Type {
	case document.Index:
		meta = append(meta, indexPrefix...)
	case document.DocUpdate, document.ScriptUpdate:
		meta = append(meta, updatePrefix...)
	case document.Delete:
		meta = append(meta, deletePrefix...)
	default:
		err := fmt.Errorf("bulk: unsupported elasticsearch action %q", action.Type)
		logger.Log.Error("error while serializing elasticsearch action", "error", err)
		panic(err)
	}

	meta = helper.AppendEscapedJSONString(meta, helper.Byte(action.IndexName))
	meta = append(meta, idPrefix...)
	meta = helper.AppendEscapedJSONString(meta, action.ID)
	if action.Routing != nil {
		meta = append(meta, routingPrefix...)
		meta = helper.AppendEscapedJSONString(meta, helper.Byte(*action.Routing))
	}
	if len(typeName) > 0 {
		meta = append(meta, typePrefix...)
		meta = helper.AppendEscapedJSONString(meta, typeName)
	}
	if version, ok := action.ExternalVersion(); ok {
		meta = append(meta, versionPrefix...)
		meta = strconv.AppendInt(meta, version, 10)
		suffix := versionTypeExternalSuffix
		if action.IsExternalGTE() {
			suffix = versionTypeExternalGTESuffix
		}
		meta = append(meta, suffix...)
	} else {
		meta = append(meta, postFix...)
	}

	switch action.Type {
	case document.Index:
		meta = append(meta, '\n')
		meta = appendCompactSource(meta, action.Source)
	case document.DocUpdate:
		meta = append(meta, '\n')
		meta = append(meta, updateDocPrefix...)
		meta = appendCompactSource(meta, action.Source)
		meta = append(meta, updateDocPostfix...)
	case document.ScriptUpdate:
		meta = append(meta, '\n')
		meta = append(meta, scriptPrefix...)
		meta = appendCompactSource(meta, action.Source)
		meta = append(meta, scriptPostfix...)
	case document.Delete:
		// Delete action doesn't need a body
	}

	return append(meta, '\n')
}

func (b *Bulk) Close() {
	if b == nil {
		return
	}
	b.closeOnce.Do(func() {
		b.loopMu.Lock()
		b.closing.Store(true)
		if b.stopCh != nil {
			close(b.stopCh)
		}
		b.loopMu.Unlock()

		if b.pipeline != nil {
			b.pipeline.wake()
		}

		// Arm the drain timer BEFORE flushLock.Lock() and loopsWG.Wait() so a hung
		// synchronous BulkSlices call holding flushLock is still bounded.
		drainTimeout := b.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultShutdownDrainTimeout
		}
		drainTimer := time.AfterFunc(drainTimeout, b.Cancel)
		defer drainTimer.Stop()
		defer b.Cancel()

		b.flushLock.Lock()
		if b.batchTicker != nil {
			b.batchTicker.Stop()
			b.batchTicker = nil
		}
		b.flushLock.Unlock()

		b.loopsWG.Wait()

		fatal := b.DrainErr()
		hadCanceled := (b.pipeline != nil && b.pipeline.wasCanceled()) ||
			b.syncCanceled.Load() ||
			b.requestContext().Err() != nil
		b.flushMessagesForClose(fatal != nil || hadCanceled || b.hasFatalErr())
	})
}

func (b *Bulk) drainPendingAcksLocked() bool {
	if len(b.pendingAcks) == 0 {
		return false
	}
	for _, ack := range b.pendingAcks {
		if ack != nil {
			ack()
		}
	}
	clear(b.pendingAcks)
	b.pendingAcks = b.pendingAcks[:0]
	if b.manualCommit {
		b.hasUncommittedAcks.Store(true)
	}
	return true
}

func (b *Bulk) flushMessagesForClose(skipCommit bool) {
	flushed, failed := func() (flushed, failed bool) {
		b.flushLock.Lock()
		defer b.flushLock.Unlock()
		if b.isDcpRebalancing {
			return false, false
		}
		if skipCommit {
			// A prior fatal error or shutdown cancellation already occurred: drop
			// buffered items and pendingAcks without invoking OnBeforeBulk or acks.
			b.resetBatchLocked()
			return false, true
		}
		if len(b.batch) > 0 {
			if !b.flushLocked() {
				return false, true
			}
			return true, false
		}
		if b.drainPendingAcksLocked() {
			return true, false
		}
		return false, false
	}()

	if !skipCommit && !failed && (flushed || b.hasUncommittedAcks.Load()) && !b.hasFatalErr() {
		b.FlushPendingCommit()
	}
}

func (b *Bulk) flushLocked() (ok bool) {
	if len(b.batch) == 0 {
		return true
	}
	defer b.resetBatchLocked()
	// Always register recover and re-check stopping/closed dynamically so a
	// shutdown signal or drain timeout arriving mid-flight (e.g. while OnError
	// runs) cannot escape as an unrecovered panic(context.Canceled).
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		if !b.isStopping() && !b.isClosed() {
			panic(r)
		}
		if err, isErr := r.(error); isErr && b.isShutdownPanic(err) {
			b.syncCanceled.Store(true)
		} else {
			logger.Log.Error("bulk flush failed during shutdown", "error", r)
			b.recordSyncFatal(r)
		}
		ok = false
	}()

	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnBeforeBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: b.batch,
		})
	}
	err := b.bulkRequest()
	if errors.Is(err, errShutdownCanceled) {
		b.syncCanceled.Store(true)
		return false
	}
	if err != nil && b.sinkResponseHandler == nil {
		logger.Log.Error("error while bulk request", "error", err)
		if b.isStopping() || b.isClosed() {
			b.recordSyncFatal(err)
			return false
		}
		panic(err)
	}
	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnAfterBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: b.batch,
		})
	}
	b.drainPendingAcksLocked()
	if b.batchTicker != nil && !b.isClosed() {
		b.batchTicker.Reset(b.batchTickerDuration)
	}
	return true
}

func (b *Bulk) flushMessages() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.isDcpRebalancing {
		return
	}
	if b.isSyncHalted() {
		if b.syncCanceled.Load() || b.peekSyncFatal() != nil {
			b.resetBatchLocked()
		}
		return
	}
	flushed := false
	if len(b.batch) > 0 {
		if !b.flushLocked() {
			return
		}
		flushed = true
	} else if b.drainPendingAcksLocked() {
		flushed = true
	}
	if flushed || b.hasUncommittedAcks.Load() {
		b.CheckAndCommit()
	}
}

func (b *Bulk) CheckAndCommit() {
	if b == nil || !b.manualCommit || b.dcpCheckpointCommit == nil {
		return
	}
	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	b.hasUncommittedAcks.Store(false)
	b.dcpCheckpointCommit()
}

func isValidUpdateJSONObject(src []byte) bool {
	trimmed := bytes.TrimSpace(src)
	return len(trimmed) > 0 && trimmed[0] == '{' && json.Valid(trimmed)
}

// partitionValidActions separates locally invalid actions before sending POST /_bulk:
// syntactically invalid DocUpdate/ScriptUpdate payloads (so Elasticsearch's coordinator-level
// _update JSON parser cannot reject an entire healthy batch) and invalid concurrency metadata
// (so an invalid external-version attempt never degrades into an unconditional write).
// Returns the original slices with zero allocations on the common all-valid path.
func partitionValidActions(
	allActions []*document.ESActionDocument,
	allBytes [][]byte,
) (validIdx []int, sendActions []*document.ESActionDocument, sendBytes [][]byte, localErrors map[int]string) {
	for i, action := range allActions {
		if action == nil {
			continue
		}
		var msg string
		if err := action.ValidateConcurrency(); err != nil {
			msg = err.Error() + "\n"
		} else if (action.Type == document.DocUpdate || action.Type == document.ScriptUpdate) && !isValidUpdateJSONObject(action.Source) {
			msg = fmt.Sprintf("invalid JSON object payload for %s action\n", action.Type)
		}
		if msg != "" {
			if localErrors == nil {
				localErrors = make(map[int]string)
			}
			localErrors[i] = msg
		}
	}
	if len(localErrors) == 0 {
		return nil, allActions, allBytes, nil
	}
	capValid := len(allActions) - len(localErrors)
	validIdx = make([]int, 0, capValid)
	sendActions = make([]*document.ESActionDocument, 0, capValid)
	sendBytes = make([][]byte, 0, capValid)
	for i, action := range allActions {
		if _, bad := localErrors[i]; bad {
			continue
		}
		validIdx = append(validIdx, i)
		sendActions = append(sendActions, action)
		sendBytes = append(sendBytes, allBytes[i])
	}
	return validIdx, sendActions, sendBytes, localErrors
}

func mergeRemappedErrors(localErrors, remoteErrors map[int]string, validIdx []int) map[int]string {
	if len(localErrors) == 0 {
		return remoteErrors
	}
	merged := maps.Clone(localErrors)
	for pos, msg := range remoteErrors {
		origPos := pos
		if validIdx != nil && pos >= 0 && pos < len(validIdx) {
			origPos = validIdx[pos]
		}
		merged[origPos] = msg
	}
	return merged
}

func (b *Bulk) requestFunc(
	clusterPolicy config.VersionConflictPolicy,
	batchItems []*dcpElasticsearch.BatchItem,
	esClient *client.Client,
	maxRetries int,
) func() error {
	return func() error {
		actionsOfBatchItems := getActions(batchItems)
		if len(actionsOfBatchItems) == 0 {
			return nil
		}
		batchItemBytes := getBytes(batchItems)
		validIdx, sendActions, sendBytes, localErrors := partitionValidActions(actionsOfBatchItems, batchItemBytes)
		if len(sendActions) == 0 {
			b.finalizeProcess(actionsOfBatchItems, localErrors, nil)
			return formatAggregatedErrors(
				"bulk request has error. Errors will be listed below:\n",
				actionsOfBatchItems,
				localErrors,
			)
		}

		// When esClient already performs client-level retries, execute a single
		// outer call to avoid quadratic maxRetries*(maxRetries+1) request multiplication.
		attempts := 1
		if !esClient.RetryEnabled() {
			attempts = max(maxRetries, 1)
		}

		for attempt := 1; attempt <= attempts; attempt++ {
			r, err := esClient.BulkSlices(b.requestContext(), sendBytes)
			if err != nil {
				if b.isShutdownCancellation(err) {
					return errShutdownCanceled
				}
				if errors.Is(err, io.ErrUnexpectedEOF) && attempt < attempts {
					if b.isClosed() {
						return errShutdownCanceled
					}
					logger.Log.Warn("unexpected eof error", "attempt", attempt)
					b.retryTransportTotal.Add(1)
					if b.sleepRetry(backoffDuration(attempt, eofRetryInitialInterval, eofRetryMaxInterval)) {
						continue
					}
					return errShutdownCanceled
				}

				merged := mergeRemappedErrors(localErrors, fillErrorDataWithBulkRequestError(sendActions, err), validIdx)
				b.finalizeProcess(actionsOfBatchItems, merged, nil)
				return err
			}

			errorData, conflicts, err := hasResponseError(r, sendActions, clusterPolicy)
			if err != nil && len(errorData) == 0 {
				errorData = fillErrorDataWithBulkRequestError(sendActions, err)
			}
			merged := mergeRemappedErrors(localErrors, errorData, validIdx)
			b.finalizeProcess(actionsOfBatchItems, merged, remapConflicts(conflicts, validIdx))
			if len(merged) > 0 {
				if err != nil && len(localErrors) == 0 {
					return err
				}
				return formatAggregatedErrors(
					"bulk request has error. Errors will be listed below:\n",
					actionsOfBatchItems,
					merged,
				)
			}
			return nil
		}

		return errShutdownCanceled
	}
}

func remapConflicts(
	conflicts map[int]dcpElasticsearch.VersionConflictError,
	validIdx []int,
) map[int]dcpElasticsearch.VersionConflictError {
	if len(conflicts) == 0 || validIdx == nil {
		return conflicts
	}
	remapped := make(map[int]dcpElasticsearch.VersionConflictError, len(conflicts))
	for pos, conflict := range conflicts {
		origPos := pos
		if pos >= 0 && pos < len(validIdx) {
			origPos = validIdx[pos]
		}
		remapped[origPos] = conflict
	}
	return remapped
}

// bulkItemError describes a single failed item inside an HTTP 200 bulk
// response: its position in the submitted body, its per-item HTTP status,
// optional fallback id/index, and the raw item JSON used as the error message.
type bulkItemError struct {
	msg       string
	errType   string
	errReason string
	op        string
	id        string
	index     string
	position  int
	status    int
}

func truncateUTF8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut] + "...(truncated)"
}

func formatAggregatedErrors(header string, allActions []*document.ESActionDocument, errorData map[int]string) error {
	var sb strings.Builder
	sb.WriteString(header)
	seen := make(map[string]struct{}, min(len(errorData), 16))
	suppressed := 0
	wroteAny := false
	for i, action := range allActions {
		if action == nil {
			continue
		}
		msg, ok := errorData[i]
		if !ok {
			continue
		}
		if _, dup := seen[msg]; dup {
			suppressed++
			continue
		}
		seen[msg] = struct{}{}
		if sb.Len()+len(msg)+1 > maxAggregatedErrorBytes {
			if !wroteAny {
				budget := max(maxAggregatedErrorBytes-sb.Len()-16, 64)
				sb.WriteString(truncateUTF8Prefix(msg, budget))
				sb.WriteByte('\n')
				wroteAny = true
				continue
			}
			suppressed++
			continue
		}
		sb.WriteString(msg)
		if !strings.HasSuffix(msg, "\n") {
			sb.WriteByte('\n')
		}
		wroteAny = true
	}
	if suppressed > 0 {
		fmt.Fprintf(&sb, "...(%d additional duplicate/truncated item errors omitted)\n", suppressed)
	}
	return errors.New(sb.String())
}

// requestFuncWithRetry re-submits only the retryable items of a failing bulk
// request with exponential backoff. Terminal failures (and retryables that
// outlast maxRetries) are finalized as errors; on exhaustion it returns a
// non-nil error so the caller's panic path still triggers when no
// SinkResponseHandler is registered. Success/error are finalized exactly once
// per item. On shutdown cancellation, finalization is skipped and context.Canceled
// is returned so unwritten batches remain unacknowledged.
func (b *Bulk) requestFuncWithRetry(
	clusterPolicy config.VersionConflictPolicy,
	batchItems []*dcpElasticsearch.BatchItem,
	esClient *client.Client,
	retry *config.Retry,
) func() error {
	return func() error {
		allActions := getActions(batchItems)
		if len(allActions) == 0 {
			return nil
		}
		allBytes := getBytes(batchItems)

		finalErrorData, conflicts, canceled := b.retryBulk(allActions, allBytes, esClient, retry, clusterPolicy)
		if canceled {
			return errShutdownCanceled
		}

		b.finalizeProcess(allActions, finalErrorData, conflicts)

		if len(finalErrorData) > 0 {
			return formatAggregatedErrors(
				"bulk request has error after retries. Errors will be listed below:\n",
				allActions,
				finalErrorData,
			)
		}
		return nil
	}
}

// retryBulk re-submits the retryable items of a bulk request with exponential
// backoff until nothing retryable remains, maxRetries is exhausted, or shutdown
// cancels the attempt. Terminal per-item errors are keyed by position in allActions.
func (b *Bulk) retryBulk(
	allActions []*document.ESActionDocument,
	allBytes [][]byte,
	esClient *client.Client,
	retry *config.Retry,
	clusterPolicy config.VersionConflictPolicy,
) (map[int]string, map[int]dcpElasticsearch.VersionConflictError, bool) {
	validIdx, _, _, localErrors := partitionValidActions(allActions, allBytes)
	finalErrorData := localErrors
	if finalErrorData == nil {
		finalErrorData = make(map[int]string)
	}
	conflicts := make(map[int]dcpElasticsearch.VersionConflictError)

	// pending holds indexes into allActions/allBytes still to be tried.
	var pending []int
	if localErrors != nil {
		pending = validIdx
	} else {
		pending = make([]int, len(allActions))
		for i := range pending {
			pending[i] = i
		}
	}
	reqBytes := make([][]byte, 0, len(pending))

	for attempt := 0; len(pending) > 0; attempt++ {
		var canceled bool
		pending, canceled = b.attemptBulk(
			attempt, pending, allActions, allBytes, reqBytes[:0], esClient, retry, finalErrorData, conflicts, clusterPolicy,
		)
		if canceled {
			return nil, nil, true
		}
		if len(pending) > 0 {
			if !b.sleepRetry(backoffDuration(attempt+1, retry.InitialInterval, retry.MaxInterval)) {
				return nil, nil, true
			}
		}
	}

	return finalErrorData, conflicts, false
}

// attemptBulk submits the pending items once and classifies the outcome. It
// returns the indexes that should be retried on the next attempt: the same
// pending set for a retryable transport/whole-response failure, the subset of
// retryable per-item failures, or nil when nothing remains. When shutdown
// cancels the call or aborts a pending retry, canceled is returned true.
func (b *Bulk) attemptBulk(
	attempt int,
	pending []int,
	allActions []*document.ESActionDocument,
	allBytes [][]byte,
	reqBytes [][]byte,
	esClient *client.Client,
	retry *config.Retry,
	finalErrorData map[int]string,
	conflicts map[int]dcpElasticsearch.VersionConflictError,
	clusterPolicy config.VersionConflictPolicy,
) ([]int, bool) {
	if len(pending) == len(allBytes) {
		reqBytes = allBytes
	} else {
		for _, idx := range pending {
			reqBytes = append(reqBytes, allBytes[idx])
		}
	}

	markErrors := func(msg string) {
		for _, idx := range pending {
			if allActions[idx] != nil {
				finalErrorData[idx] = msg
			}
		}
	}

	r, err := esClient.BulkSlicesOnce(b.requestContext(), reqBytes)
	if err != nil {
		if b.isShutdownCancellation(err) {
			return nil, true
		}
		if attempt < retry.MaxRetries && isRetryableTransportErr(err) {
			if b.isClosed() {
				return nil, true
			}
			b.retryTransportTotal.Add(1)
			logger.Log.Warn(
				"retrying bulk request after transport error",
				"attempt", attempt+1,
				"maxRetries", retry.MaxRetries,
				"items", len(pending),
				"error", err,
			)
			return pending, false
		}
		markErrors(err.Error())
		return nil, false
	}

	if r == nil {
		markErrors("elasticsearch response is nil")
		return nil, false
	}

	if r.IsError() {
		status := r.StatusCode
		respStr := r.Preview(maxResponseErrorPreviewSize)
		if r.Body != nil {
			_ = r.Body.Close()
		}
		if status == http.StatusUnauthorized {
			panicUnauthorizedMessage(respStr)
		}
		msg := fmt.Sprintf("bulk request has error %v", respStr)
		if attempt < retry.MaxRetries && isRetryableStatus(status, retry.RetryOnStatus) {
			if b.isClosed() {
				return nil, true
			}
			b.retryStatusTotal.Add(1)
			logger.Log.Warn(
				"retrying bulk request after retryable status",
				"status", status,
				"attempt", attempt+1,
				"maxRetries", retry.MaxRetries,
				"items", len(pending),
			)
			return pending, false
		}
		markErrors(msg)
		return nil, false
	}

	itemErrors, parseErr := parseBulkItemErrorsWithCount(r, len(pending))
	if parseErr != nil {
		markErrors(parseErr.Error())
		return nil, false
	}
	if len(itemErrors) == 0 {
		return nil, false
	}

	return b.classifyItemErrors(attempt, pending, allActions, retry, itemErrors, finalErrorData, conflicts, clusterPolicy)
}

// classifyItemErrors splits per-item bulk failures into ignored conflicts,
// the retryable set (returned as global indexes), and terminal errors written
// to finalErrorData by original position. Ignored conflicts are terminal before
// any retryable-status check so they are never retried.
func (b *Bulk) classifyItemErrors(
	attempt int,
	pending []int,
	allActions []*document.ESActionDocument,
	retry *config.Retry,
	itemErrors []bulkItemError,
	finalErrorData map[int]string,
	conflicts map[int]dcpElasticsearch.VersionConflictError,
	clusterPolicy config.VersionConflictPolicy,
) ([]int, bool) {
	var nextPending []int
	for _, ie := range itemErrors {
		// Reject malformed responses reporting an out-of-range item index by
		// failing all remaining pending items instead of silently succeeding.
		if ie.position < 0 || ie.position >= len(pending) {
			msg := fmt.Sprintf("malformed bulk response: item position %d out of range [0, %d)", ie.position, len(pending))
			for _, idx := range pending {
				if allActions[idx] != nil {
					if _, exists := finalErrorData[idx]; !exists {
						finalErrorData[idx] = msg
					}
				}
			}
			return nil, false
		}
		globalIdx := pending[ie.position]
		if shouldIgnoreVersionConflict(allActions[globalIdx], ie, clusterPolicy) {
			conflicts[globalIdx] = dcpElasticsearch.VersionConflictError{
				Status: ie.status,
				Type:   ie.errType,
				Reason: ie.errReason,
			}
			continue
		}
		if attempt < retry.MaxRetries && isRetryableStatus(ie.status, retry.RetryOnStatus) {
			if b.isClosed() {
				return nil, true
			}
			nextPending = append(nextPending, globalIdx)
		} else if allActions[globalIdx] != nil {
			finalErrorData[globalIdx] = ie.msg
		}
	}

	if len(nextPending) > 0 {
		b.retryItemStatusTotal.Add(1)
		logger.Log.Warn(
			"retrying bulk items with retryable status",
			"items", len(nextPending),
			"attempt", attempt+1,
			"maxRetries", retry.MaxRetries,
		)
	}
	return nextPending, false
}

// parseBulkItemErrors streams an HTTP 200 bulk response using a pooled jsoniter
// iterator, validating the JSON structure and materializing only failed items.
func parseBulkItemErrors(r *client.Response) ([]bulkItemError, error) {
	return parseBulkItemErrorsWithCount(r, -1)
}

func parseBulkItemErrorsWithCount(r *client.Response, expectedCount int) ([]bulkItemError, error) {
	if r == nil {
		return nil, errors.New("elasticsearch response is nil")
	}
	if r.Body != nil {
		defer r.Body.Close()
	}
	data, err := r.Bytes()
	if err != nil {
		return nil, err
	}
	return parseBulkItemErrorsBytesWithCount(data, expectedCount)
}

func parseBulkItemErrorsBytes(data []byte) ([]bulkItemError, error) {
	return parseBulkItemErrorsBytesWithCount(data, -1)
}

func parseCapturedBulkItems(itemsCaptured []byte, hasErrors bool) ([]bulkItemError, int, error) {
	sub := jsoniter.ConfigFastest.BorrowIterator(itemsCaptured)
	defer jsoniter.ConfigFastest.ReturnIterator(sub)
	if hasErrors {
		result, count, err := readBulkErrorItems(sub)
		if err != nil {
			return nil, count, err
		}
		return result, count, sub.Error
	}
	count, err := countBulkItems(sub)
	if err != nil {
		return nil, count, err
	}
	return nil, count, sub.Error
}

func validateBulkResponseSummary(
	sawErrors, hasErrors, sawItems bool,
	itemCount, expectedCount int,
	result []bulkItemError,
) ([]bulkItemError, error) {
	if !sawErrors {
		return nil, errors.New("invalid bulk response JSON: missing errors field")
	}
	if sawItems && expectedCount >= 0 && itemCount != expectedCount {
		return nil, fmt.Errorf("invalid bulk response: item count %d does not match expected %d", itemCount, expectedCount)
	}
	if !hasErrors {
		return nil, nil
	}
	if !sawItems || len(result) == 0 {
		return nil, errors.New("invalid bulk response: errors=true but no item errors reported")
	}
	return result, nil
}

func parseBulkItemErrorsBytesWithCount(data []byte, expectedCount int) ([]bulkItemError, error) {
	iter := jsoniter.ConfigFastest.BorrowIterator(data)
	defer jsoniter.ConfigFastest.ReturnIterator(iter)

	if iter.WhatIsNext() != jsoniter.ObjectValue {
		return nil, errors.New("invalid bulk response JSON")
	}

	var (
		hasErrors     bool
		sawErrors     bool
		sawItems      bool
		itemCount     int
		itemsCaptured []byte
		result        []bulkItemError
		cbErr         error
	)
	iter.ReadObjectCB(func(it *jsoniter.Iterator, field string) bool {
		switch field {
		case "errors":
			if sawErrors {
				cbErr = errors.New("invalid bulk response JSON: duplicate errors field")
				return false
			}
			hasErrors = it.ReadBool()
			sawErrors = true
			if it.Error != nil {
				cbErr = it.Error
				return false
			}
		case "items":
			if sawItems {
				cbErr = errors.New("invalid bulk response JSON: duplicate items field")
				return false
			}
			sawItems = true
			var err error
			switch {
			case sawErrors && hasErrors:
				result, itemCount, err = readBulkErrorItems(it)
			case sawErrors:
				itemCount, err = countBulkItems(it)
			case it.WhatIsNext() != jsoniter.ArrayValue:
				cbErr = errors.New("invalid bulk response JSON: items must be an array")
				return false
			default:
				itemsCaptured = it.SkipAndReturnBytes()
			}
			if err != nil {
				cbErr = err
				return false
			}
		default:
			it.Skip()
		}
		return it.Error == nil
	})
	if cbErr != nil {
		return nil, cbErr
	}
	if iter.Error != nil {
		return nil, iter.Error
	}
	if iter.WhatIsNext() != jsoniter.InvalidValue || !errors.Is(iter.Error, io.EOF) {
		return nil, errors.New("invalid bulk response JSON: trailing data")
	}
	iter.Error = nil

	if len(itemsCaptured) > 0 {
		var err error
		result, itemCount, err = parseCapturedBulkItems(itemsCaptured, hasErrors)
		if err != nil {
			return nil, err
		}
	}
	return validateBulkResponseSummary(sawErrors, hasErrors, sawItems, itemCount, expectedCount, result)
}

// countBulkItems trusts Elasticsearch's top-level errors=false summary and
// checks array cardinality without classifying individual items on the success path.
func countBulkItems(iter *jsoniter.Iterator) (int, error) {
	if iter.WhatIsNext() != jsoniter.ArrayValue {
		return 0, errors.New("invalid bulk response JSON: items must be an array")
	}
	count := 0
	for iter.ReadArray() {
		iter.Skip()
		count++
	}
	if iter.Error != nil {
		return 0, iter.Error
	}
	return count, nil
}

func readBulkErrorItems(iter *jsoniter.Iterator) ([]bulkItemError, int, error) {
	if iter.WhatIsNext() != jsoniter.ArrayValue {
		return nil, 0, errors.New("invalid bulk response JSON: items must be an array")
	}
	var result []bulkItemError
	count := 0
	for idx := 0; iter.ReadArray(); idx++ {
		count++
		if iter.WhatIsNext() != jsoniter.ObjectValue {
			return nil, count, fmt.Errorf("invalid bulk response item %d: expected JSON object", idx)
		}
		rawItem := iter.SkipAndReturnBytes()
		if iter.Error != nil {
			return nil, count, iter.Error
		}
		ie, ok, err := inspectBulkItem(rawItem, idx)
		if err != nil {
			return nil, count, err
		}
		if ok {
			result = append(result, ie)
		}
	}
	if iter.Error != nil {
		return nil, count, iter.Error
	}
	return result, count, nil
}

func parseBulkItemErrorObject(it *jsoniter.Iterator) (errType, errReason string, ambiguous bool) {
	sawType := false
	it.ReadObjectCB(func(errIt *jsoniter.Iterator, field string) bool {
		switch field {
		case "type":
			if errIt.WhatIsNext() != jsoniter.StringValue {
				ambiguous = true
				errIt.Skip()
				return errIt.Error == nil
			}
			v := errIt.ReadString()
			if sawType {
				ambiguous = true
			} else {
				sawType = true
				errType = v
			}
		case "reason":
			if errIt.WhatIsNext() == jsoniter.StringValue && errReason == "" {
				errReason = errIt.ReadString()
			} else {
				errIt.Skip()
			}
		default:
			errIt.Skip()
		}
		return errIt.Error == nil
	})
	if !sawType || ambiguous {
		errType = ""
	}
	return errType, errReason, ambiguous
}

type bulkItemOperation struct {
	status          int
	id              string
	index           string
	errType         string
	errReason       string
	hasError        bool
	sawStatus       bool
	ambiguousStatus bool
	ambiguousError  bool
}

func readBulkItemStatus(inner *jsoniter.Iterator, op *bulkItemOperation) {
	if op.sawStatus {
		op.ambiguousStatus = true
	}
	op.sawStatus = true
	op.status = inner.ReadInt()
}

func readBulkItemError(inner *jsoniter.Iterator, op *bulkItemOperation, errorFieldCount int) {
	next := inner.WhatIsNext()
	if next != jsoniter.NilValue {
		op.hasError = true
	}
	if errorFieldCount > 1 {
		op.ambiguousError = true
		inner.Skip()
		return
	}
	switch next {
	case jsoniter.NilValue:
		inner.Skip()
	case jsoniter.ObjectValue:
		var ambiguous bool
		op.errType, op.errReason, ambiguous = parseBulkItemErrorObject(inner)
		if ambiguous {
			op.ambiguousError = true
		}
	default:
		op.ambiguousError = true
		inner.Skip()
	}
}

func isValidBulkItemStatus(status int) bool {
	return (status >= http.StatusOK && status < http.StatusMultipleChoices) ||
		(status >= http.StatusBadRequest && status <= 599)
}

func parseBulkItemOperation(outer *jsoniter.Iterator, idx int) (bulkItemOperation, error) {
	var (
		op              bulkItemOperation
		errorFieldCount int
		cbErr           error
	)
	outer.ReadObjectCB(func(inner *jsoniter.Iterator, k string) bool {
		switch k {
		case "status":
			readBulkItemStatus(inner, &op)
		case "_id":
			op.id = inner.ReadString()
		case "_index":
			op.index = inner.ReadString()
		case "error":
			errorFieldCount++
			readBulkItemError(inner, &op, errorFieldCount)
		default:
			inner.Skip()
		}
		if inner.Error != nil {
			cbErr = fmt.Errorf("invalid bulk response item %d: %w", idx, inner.Error)
			return false
		}
		return true
	})
	if cbErr != nil {
		return bulkItemOperation{}, cbErr
	}
	if outer.Error != nil {
		return bulkItemOperation{}, fmt.Errorf("invalid bulk response item %d: %w", idx, outer.Error)
	}
	if !op.sawStatus || !isValidBulkItemStatus(op.status) {
		return bulkItemOperation{}, fmt.Errorf("invalid bulk response item %d: missing or invalid status", idx)
	}
	if op.ambiguousStatus {
		// Keep the last status for retry classification, but clear the error type
		// and force failure so duplicate status fields can never be ignored or
		// reported as success.
		op.hasError = true
		op.errType = ""
	}
	if op.ambiguousError {
		op.errType = ""
	}
	return op, nil
}

func isFailedBulkResponseItem(op string, status int, hasError bool) bool {
	if hasError {
		return true
	}
	return status >= http.StatusBadRequest && (op != bulkOpDelete || status != http.StatusNotFound)
}

func unknownSiblingHasFailure(it *jsoniter.Iterator) bool {
	failed := false
	it.ReadObjectCB(func(inner *jsoniter.Iterator, field string) bool {
		switch field {
		case "status":
			// Any explicit "status" on an unknown sibling outside 2xx (including
			// non-numeric, negative, 0, 1xx, 3xx, or >=400 values) marks the item
			// failed so malformed sibling metadata cannot slip through as 2xx OK.
			if inner.WhatIsNext() == jsoniter.NumberValue {
				s := inner.ReadInt()
				if s < http.StatusOK || s >= http.StatusMultipleChoices {
					failed = true
				}
			} else {
				failed = true
				inner.Skip()
			}
		case "error":
			if inner.WhatIsNext() != jsoniter.NilValue {
				failed = true
			}
			inner.Skip()
		default:
			inner.Skip()
		}
		return inner.Error == nil
	})
	return failed
}

func inspectBulkItem(rawItem []byte, idx int) (bulkItemError, bool, error) {
	sub := jsoniter.ConfigFastest.BorrowIterator(rawItem)
	defer jsoniter.ConfigFastest.ReturnIterator(sub)

	var (
		found                bulkItemError
		parsedOp             bulkItemOperation
		hasFail              bool
		knownOpCount         int
		knownOp              string
		sawUnknownSibling    bool
		unknownSiblingFailed bool
		cbErr                error
	)
	sub.ReadObjectCB(func(outer *jsoniter.Iterator, op string) bool {
		if isBulkResponseOperation(op) {
			if outer.WhatIsNext() != jsoniter.ObjectValue {
				cbErr = fmt.Errorf("invalid bulk response item %d: expected operation object", idx)
				return false
			}
			knownOpCount++
			if knownOpCount > 1 {
				cbErr = fmt.Errorf("invalid bulk response item %d: multiple operations", idx)
				return false
			}
			knownOp = op
			parsed, err := parseBulkItemOperation(outer, idx)
			if err != nil {
				cbErr = err
				return false
			}
			parsedOp = parsed
			if isFailedBulkResponseItem(op, parsed.status, parsed.hasError) {
				found = bulkItemError{
					position:  idx,
					status:    parsed.status,
					errType:   parsed.errType,
					errReason: parsed.errReason,
					op:        op,
					id:        parsed.id,
					index:     parsed.index,
					msg:       string(rawItem) + "\n",
				}
				hasFail = true
			}
			return true
		}
		sawUnknownSibling = true
		if outer.WhatIsNext() != jsoniter.ObjectValue {
			outer.Skip()
			return outer.Error == nil
		}
		if unknownSiblingHasFailure(outer) {
			unknownSiblingFailed = true
		}
		return outer.Error == nil
	})
	if cbErr != nil {
		return bulkItemError{}, false, cbErr
	}
	if sub.Error != nil {
		return bulkItemError{}, false, fmt.Errorf("invalid bulk response item %d: %w", idx, sub.Error)
	}
	if knownOpCount != 1 {
		return bulkItemError{}, false, fmt.Errorf("invalid bulk response item %d: expected exactly one operation", idx)
	}
	if sawUnknownSibling {
		if hasFail {
			// Unknown siblings disable conflict ignore fail-closed while keeping
			// the known operation's failure status and message.
			found.errType = ""
		} else if unknownSiblingFailed {
			// Preserve the known operation's status for retry decisions so a failing
			// unknown sibling does not supply a retry status for a successful write.
			found = bulkItemError{
				position: idx,
				status:   parsedOp.status,
				errType:  "",
				op:       knownOp,
				id:       parsedOp.id,
				index:    parsedOp.index,
				msg:      string(rawItem) + "\n",
			}
			hasFail = true
		}
	}
	if hasFail {
		return found, true, nil
	}
	return bulkItemError{}, false, nil
}

func (b *Bulk) bulkRequest() error {
	return b.sendBatch(b.batch, b.batchSize, b.batchByteSize, b.latestEventTime)
}

func measureBatchItems(items []*dcpElasticsearch.BatchItem) (sentSize, sentByteSize, skippedCount int) {
	for _, item := range items {
		if item == nil {
			continue
		}
		if item.IsSkipped {
			skippedCount++
			continue
		}
		if item.Action == nil {
			continue
		}
		sentSize++
		sentByteSize += len(item.Bytes)
	}
	return sentSize, sentByteSize, skippedCount
}

func hasUnskippedItems(items []*dcpElasticsearch.BatchItem) bool {
	for _, item := range items {
		if item != nil && !item.IsSkipped && item.Action != nil {
			return true
		}
	}
	return false
}

func (b *Bulk) sendBatch(items []*dcpElasticsearch.BatchItem, size, byteSize int, latestEventTime time.Time) error {
	sentSize, sentByteSize := size, byteSize
	if b.sinkResponseHandler != nil {
		var skipped int
		sentSize, sentByteSize, skipped = measureBatchItems(items)
		if skipped > 0 {
			b.actionSkippedTotal.Add(uint64(skipped))
		}
	} else if !hasUnskippedItems(items) {
		return nil
	}
	if sentSize == 0 {
		return nil
	}

	b.bulkInFlight.Add(1)
	defer b.bulkInFlight.Add(-1)

	startedTime := time.Now()
	defer func() {
		bulkDuration := max(time.Since(startedTime), 0)
		b.bulkRequestDurationHist.observe(bulkDuration)

		var procMs int64
		hasEventTime := !latestEventTime.IsZero()
		if hasEventTime {
			procDuration := max(time.Since(latestEventTime), 0)
			b.processLatencyHist.observe(procDuration)
			procMs = procDuration.Milliseconds()
		}

		b.LockMetrics()
		if b.metric != nil {
			b.metric.BulkRequestProcessLatencyMs = bulkDuration.Milliseconds()
			b.metric.BulkRequestSize = int64(sentSize)
			b.metric.BulkRequestByteSize = int64(sentByteSize)
			if hasEventTime {
				b.metric.ProcessLatencyMs = procMs
			}
		}
		b.UnlockMetrics()
	}()

	if len(b.esClients) == 1 {
		if defaultClient, ok := b.esClients[""]; ok {
			return b.bulkRequestPartitionForCluster("", items, defaultClient, b.config.Elasticsearch)
		}
		return nil
	}
	return b.bulkRequestMultiCluster(items)
}

type multiClusterResult struct {
	firstPanic        any
	firstNonCancelErr error
	mu                sync.Mutex
	anyCanceled       bool
}

func (r *multiClusterResult) recordPanic(b *Bulk, p any) {
	r.mu.Lock()
	if r.firstPanic == nil || (b.isShutdownPanicVal(r.firstPanic) && !b.isShutdownPanicVal(p)) {
		r.firstPanic = p
	}
	r.mu.Unlock()
}

func (r *multiClusterResult) recordErr(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	if errors.Is(err, errShutdownCanceled) {
		r.anyCanceled = true
	} else if r.firstNonCancelErr == nil {
		r.firstNonCancelErr = err
	}
	r.mu.Unlock()
}

func (r *multiClusterResult) resolve(hasHandler bool) error {
	if r.firstPanic != nil {
		panic(r.firstPanic)
	}
	// Preserve real errors when no SinkResponseHandler is registered so callers fail stop;
	// when a handler already finalized other clusters' errors, propagate shutdown cancellation
	// so unwritten canceled partitions are never acknowledged or committed.
	if !hasHandler && r.firstNonCancelErr != nil {
		return r.firstNonCancelErr
	}
	if r.anyCanceled {
		return errShutdownCanceled
	}
	return r.firstNonCancelErr
}

func (b *Bulk) bulkRequestMultiCluster(items []*dcpElasticsearch.BatchItem) error {
	byCluster := make(map[string][]*dcpElasticsearch.BatchItem, len(b.esClients))
	for _, item := range items {
		if item == nil || item.IsSkipped || item.Action == nil {
			continue
		}
		ck := config.NormalizeClusterKey(item.Action.ClusterKey)
		byCluster[ck] = append(byCluster[ck], item)
	}

	clusterKeys := make([]string, 0, len(byCluster))
	for k := range byCluster {
		clusterKeys = append(clusterKeys, k)
	}
	sort.Strings(clusterKeys)

	for _, ck := range clusterKeys {
		if esClient, ok := b.esClients[ck]; !ok || esClient == nil {
			err := fmt.Errorf("unknown elasticsearch cluster key %q", ck)
			actions := getActions(items)
			b.finalizeProcess(actions, fillErrorDataWithBulkRequestError(actions, err), nil)
			return err
		}
	}

	var res multiClusterResult
	eg, _ := errgroup.WithContext(context.Background())
	for _, ck := range clusterKeys {
		partition := byCluster[ck]
		esClient := b.esClients[ck]
		esSettings := b.elasticsearchSettingsForCluster(ck)

		eg.Go(func() error {
			defer func() {
				if r := recover(); r != nil {
					res.recordPanic(b, r)
				}
			}()
			res.recordErr(b.bulkRequestPartitionForCluster(ck, partition, esClient, esSettings))
			return nil
		})
	}
	_ = eg.Wait()
	return res.resolve(b.sinkResponseHandler != nil)
}

func (b *Bulk) bulkRequestPartition(
	partition []*dcpElasticsearch.BatchItem,
	esClient *client.Client,
	esSettings config.Elasticsearch,
) error {
	return b.bulkRequestPartitionForCluster("", partition, esClient, esSettings)
}

func (b *Bulk) bulkRequestPartitionForCluster(
	clusterKey string,
	partition []*dcpElasticsearch.BatchItem,
	esClient *client.Client,
	esSettings config.Elasticsearch,
) error {
	if !hasUnskippedItems(partition) {
		return nil
	}
	completed := false
	defer func() {
		if !completed {
			b.recordBulkRequestOutcome(clusterKey, errBulkRequestPanicked)
		}
	}()

	clusterPolicy := b.conflictPolicyForCluster(clusterKey, esSettings)
	var err error
	retry := esSettings.Retry
	if retry != nil && retry.Enabled {
		err = b.requestFuncWithRetry(clusterPolicy, partition, esClient, retry)()
	} else {
		err = b.requestFunc(clusterPolicy, partition, esClient, esSettings.MaxRetries)()
	}
	completed = true
	b.recordBulkRequestOutcome(clusterKey, err)
	return err
}

func (b *Bulk) GetMetric() *Metric {
	return b.metric
}

func panicUnauthorizedMessage(respStr string) {
	err := fmt.Errorf("bulk request is unauthorized %v", respStr)
	logger.Log.Error("error while bulk request", "error", err)
	panic(err)
}

func panicOnUnauthorized(r *client.Response) {
	if r == nil || r.StatusCode != http.StatusUnauthorized {
		return
	}
	panicUnauthorizedMessage(r.Preview(maxResponseErrorPreviewSize))
}

func hasResponseError(
	r *client.Response,
	batchActions []*document.ESActionDocument,
	clusterPolicy config.VersionConflictPolicy,
) (map[int]string, map[int]dcpElasticsearch.VersionConflictError, error) {
	if r == nil {
		return nil, nil, errors.New("elasticsearch response is nil")
	}
	defer func() {
		if r.Body != nil {
			_ = r.Body.Close()
		}
	}()
	panicOnUnauthorized(r)
	if r.IsError() {
		return nil, nil, fmt.Errorf("bulk request has error %v", r.Preview(maxResponseErrorPreviewSize))
	}
	data, err := r.Bytes()
	if err != nil {
		return nil, nil, err
	}
	itemErrors, err := parseBulkItemErrorsBytesWithCount(data, len(batchActions))
	if err != nil {
		return nil, nil, err
	}
	if len(itemErrors) == 0 {
		return nil, nil, nil
	}
	return joinItemErrors(itemErrors, batchActions, clusterPolicy)
}

func joinItemErrors(
	itemErrors []bulkItemError,
	batchActions []*document.ESActionDocument,
	clusterPolicy config.VersionConflictPolicy,
) (map[int]string, map[int]dcpElasticsearch.VersionConflictError, error) {
	failures := make(map[int]string, len(itemErrors))
	var conflicts map[int]dcpElasticsearch.VersionConflictError
	for _, ie := range itemErrors {
		if ie.position < 0 || ie.position >= len(batchActions) || batchActions[ie.position] == nil {
			msg := fmt.Sprintf("malformed bulk response: item position %d out of range [0, %d)\n", ie.position, len(batchActions))
			return fillErrorDataWithBulkRequestError(batchActions, errors.New(msg)), nil, errors.New(msg)
		}
		if shouldIgnoreVersionConflict(batchActions[ie.position], ie, clusterPolicy) {
			if conflicts == nil {
				conflicts = make(map[int]dcpElasticsearch.VersionConflictError)
			}
			conflicts[ie.position] = dcpElasticsearch.VersionConflictError{
				Status: ie.status,
				Type:   ie.errType,
				Reason: ie.errReason,
			}
			continue
		}
		failures[ie.position] = ie.msg
	}
	if len(failures) == 0 {
		return nil, conflicts, nil
	}
	return failures, conflicts, formatAggregatedErrors(
		"bulk request has error. Errors will be listed below:\n",
		batchActions,
		failures,
	)
}

func (b *Bulk) elasticsearchSettingsForCluster(clusterKey string) config.Elasticsearch {
	if clusterKey == "" {
		return b.config.Elasticsearch
	}
	return b.config.Elasticsearch.Clusters[clusterKey]
}

func (b *Bulk) collectionMappingForCluster(clusterKey string) map[string]string {
	if clusterKey == "" {
		return b.config.Elasticsearch.CollectionIndexMapping
	}
	return b.config.Elasticsearch.Clusters[clusterKey].CollectionIndexMapping
}

func (b *Bulk) getIndexName(collectionName, actionIndexName, clusterKey string) string {
	if actionIndexName != "" {
		return actionIndexName
	}

	mapping := b.collectionMappingForCluster(clusterKey)
	indexName := mapping[collectionName]
	if indexName == "" {
		err := fmt.Errorf(
			"there is no index mapping for collection: %s on your elasticsearch cluster configuration (clusterKey=%q)",
			collectionName,
			clusterKey,
		)
		logger.Log.Error("error while get index name", "error", err)
		panic(err)
	}

	return indexName
}

func fillErrorDataWithBulkRequestError(batchActions []*document.ESActionDocument, err error) map[int]string {
	errorData := make(map[int]string, len(batchActions))
	errStr := err.Error()
	for i, action := range batchActions {
		if action == nil {
			continue
		}
		errorData[i] = errStr
	}
	return errorData
}

func (b *Bulk) LockMetrics() {
	b.metricCounterMutex.Lock()
}

func (b *Bulk) UnlockMetrics() {
	b.metricCounterMutex.Unlock()
}

func (b *Bulk) finalizeProcess(
	batchActions []*document.ESActionDocument,
	errorData map[int]string,
	conflicts map[int]dcpElasticsearch.VersionConflictError,
) {
	if len(batchActions) == 0 {
		return
	}
	reqCtx := b.requestContext()
	if len(errorData) == 0 && len(conflicts) == 0 {
		b.LockMetrics()
		for _, action := range batchActions {
			b.countSuccessLocked(action)
		}
		b.UnlockMetrics()
		if b.sinkResponseHandler != nil {
			for _, action := range batchActions {
				if action == nil {
					continue
				}
				actionCopy := *action
				b.sinkResponseHandler.OnSuccess(&dcpElasticsearch.SinkResponseHandlerContext{
					Context: reqCtx,
					Action:  &actionCopy,
				})
			}
		}
		return
	}

	b.LockMetrics()
	for i, action := range batchActions {
		if action == nil {
			continue
		}
		if _, ok := errorData[i]; ok {
			b.countErrorLocked(action)
		} else if _, ok := conflicts[i]; ok {
			b.countConflictIgnoredLocked(action)
		} else {
			b.countSuccessLocked(action)
		}
	}
	b.UnlockMetrics()

	if b.sinkResponseHandler == nil {
		return
	}
	conflictHandler, hasConflictHandler := b.sinkResponseHandler.(dcpElasticsearch.VersionConflictHandler)
	for i, action := range batchActions {
		if action == nil {
			continue
		}
		actionCopy := *action
		if errMsg, ok := errorData[i]; ok {
			b.sinkResponseHandler.OnError(&dcpElasticsearch.SinkResponseHandlerContext{
				Context: reqCtx,
				Action:  &actionCopy,
				Err:     errors.New(errMsg),
			})
		} else if conflictErr, ok := conflicts[i]; ok {
			if hasConflictHandler {
				errCopy := conflictErr
				conflictHandler.OnConflict(&dcpElasticsearch.SinkResponseHandlerContext{
					Context: reqCtx,
					Action:  &actionCopy,
					Err:     &errCopy,
				})
			}
		} else {
			b.sinkResponseHandler.OnSuccess(&dcpElasticsearch.SinkResponseHandlerContext{
				Context: reqCtx,
				Action:  &actionCopy,
			})
		}
	}
}

func (b *Bulk) countConflictIgnoredLocked(action *document.ESActionDocument) {
	if action == nil || b.metric == nil {
		return
	}
	switch action.Type {
	case document.Index:
		if b.metric.IndexingConflictActionCounter == nil {
			b.metric.IndexingConflictActionCounter = make(map[string]int64)
		}
		incrementBoundedIndexCounter(b.metric.IndexingConflictActionCounter, action.IndexName)
	case document.Delete:
		if b.metric.DeletionConflictActionCounter == nil {
			b.metric.DeletionConflictActionCounter = make(map[string]int64)
		}
		incrementBoundedIndexCounter(b.metric.DeletionConflictActionCounter, action.IndexName)
	default:
		// External versioning is only valid on Index and Delete actions.
	}
}

func (b *Bulk) countErrorLocked(action *document.ESActionDocument) {
	if action == nil || b.metric == nil {
		return
	}
	switch action.Type {
	case document.Index, document.DocUpdate, document.ScriptUpdate:
		if b.metric.IndexingErrorActionCounter == nil {
			b.metric.IndexingErrorActionCounter = make(map[string]int64)
		}
		incrementBoundedIndexCounter(b.metric.IndexingErrorActionCounter, action.IndexName)
	case document.Delete:
		if b.metric.DeletionErrorActionCounter == nil {
			b.metric.DeletionErrorActionCounter = make(map[string]int64)
		}
		incrementBoundedIndexCounter(b.metric.DeletionErrorActionCounter, action.IndexName)
	}
}

func (b *Bulk) countSuccessLocked(action *document.ESActionDocument) {
	if action == nil || b.metric == nil {
		return
	}
	switch action.Type {
	case document.Index, document.DocUpdate, document.ScriptUpdate:
		if b.metric.IndexingSuccessActionCounter == nil {
			b.metric.IndexingSuccessActionCounter = make(map[string]int64)
		}
		incrementBoundedIndexCounter(b.metric.IndexingSuccessActionCounter, action.IndexName)
	case document.Delete:
		if b.metric.DeletionSuccessActionCounter == nil {
			b.metric.DeletionSuccessActionCounter = make(map[string]int64)
		}
		incrementBoundedIndexCounter(b.metric.DeletionSuccessActionCounter, action.IndexName)
	}
}

// appendActionKey builds a collision-free length-prefixed composite key for
// (normalized clusterKey, ID, IndexName, optional Routing) so delimiters such as
// ':' or '::' inside Couchbase document IDs can never collide across fields.
func appendActionKey(dst []byte, action document.ESActionDocument) []byte {
	clusterKey := config.NormalizeClusterKey(action.ClusterKey)
	dst = binary.AppendUvarint(dst, uint64(len(clusterKey)))
	dst = append(dst, clusterKey...)
	dst = binary.AppendUvarint(dst, uint64(len(action.ID)))
	dst = append(dst, action.ID...)
	dst = binary.AppendUvarint(dst, uint64(len(action.IndexName)))
	dst = append(dst, action.IndexName...)
	if action.Routing != nil {
		dst = append(dst, 1)
		dst = binary.AppendUvarint(dst, uint64(len(*action.Routing)))
		dst = append(dst, *action.Routing...)
	} else {
		dst = append(dst, 0)
	}
	return dst
}

func getActionKey(action document.ESActionDocument) string {
	est := len(action.ClusterKey) + len(action.ID) + len(action.IndexName) + 8
	if action.Routing != nil {
		est += len(*action.Routing) + 4
	}
	return string(appendActionKey(make([]byte, 0, est), action))
}

func getBytes(batchItems []*dcpElasticsearch.BatchItem) [][]byte {
	batchBytes := make([][]byte, 0, len(batchItems))
	for _, batchItem := range batchItems {
		if batchItem == nil || batchItem.IsSkipped || batchItem.Action == nil {
			continue
		}

		batchBytes = append(batchBytes, batchItem.Bytes)
	}
	return batchBytes
}

func getActions(batchItems []*dcpElasticsearch.BatchItem) []*document.ESActionDocument {
	result := make([]*document.ESActionDocument, 0, len(batchItems))
	for _, batchItem := range batchItems {
		if batchItem == nil || batchItem.IsSkipped || batchItem.Action == nil {
			continue
		}

		result = append(result, batchItem.Action)
	}
	return result
}
