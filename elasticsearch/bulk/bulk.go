package bulk

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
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
)

type Bulk struct {
	latestEventTime         time.Time
	sinkResponseHandler     dcpElasticsearch.SinkResponseHandler
	metric                  *Metric
	config                  *config.Config
	batchKeys               map[string]int
	dcpCheckpointCommit     func()
	batchTicker             *time.Ticker
	batchCommitTicker       *time.Ticker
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
	closeOnce               sync.Once
	hasUncommittedAcks      atomic.Bool
	commitLoopRunning       atomic.Bool
	forceCommit             atomic.Bool
	closing                 atomic.Bool
	isDcpRebalancing        bool
}

type Metric struct {
	IndexingSuccessActionCounter map[string]int64
	IndexingErrorActionCounter   map[string]int64
	DeletionSuccessActionCounter map[string]int64
	DeletionErrorActionCounter   map[string]int64
	ProcessLatencyMs             int64
	BulkRequestProcessLatencyMs  int64
	BulkRequestSize              int64
	BulkRequestByteSize          int64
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
		return nil, fmt.Errorf("bulk: elasticsearch clients map must include default cluster (empty key)")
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
			IndexingSuccessActionCounter: make(map[string]int64),
			IndexingErrorActionCounter:   make(map[string]int64),
			DeletionSuccessActionCounter: make(map[string]int64),
			DeletionErrorActionCounter:   make(map[string]int64),
		},
		config:              cfg,
		typeName:            helper.Byte(cfg.Elasticsearch.TypeName),
		concurrentRequest:   cfg.Elasticsearch.ConcurrentRequest,
		batchActions:        make([]document.ESActionDocument, 0, initialCap),
		batchItems:          make([]dcpElasticsearch.BatchItem, 0, initialCap),
		batch:               make([]*dcpElasticsearch.BatchItem, 0, initialCap),
		batchKeys:           make(map[string]int, initialCap),
		sinkResponseHandler: sinkResponseHandler,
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
			ElasticsearchClients: normalizedClients,
		})
		succeeded = true
	}

	if cfg.Elasticsearch.BatchCommitTickerDuration != nil && *cfg.Elasticsearch.BatchCommitTickerDuration > 0 {
		b.batchCommitTicker = time.NewTicker(*cfg.Elasticsearch.BatchCommitTickerDuration)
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

// Cancel aborts any in-flight Elasticsearch bulk HTTP calls and stops further retries.
func (b *Bulk) Cancel() {
	if b == nil {
		return
	}
	b.closing.Store(true)
	if b.reqCancel != nil {
		b.reqCancel()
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
// The connector itself delegates batching to go-dcp's BatchConsumer and only calls
// StartCommitLoop when BatchCommitTickerDuration is configured.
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
	var commitCh <-chan time.Time
	if b.batchCommitTicker != nil {
		commitCh = b.batchCommitTicker.C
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
		case <-commitCh:
			if b.isClosed() {
				return
			}
			b.FlushPendingCommit()
		}
	}
}

// StartCommitLoop periodically persists acknowledged checkpoints when
// BatchCommitTickerDuration is configured and batching is owned externally
// by go-dcp's BatchConsumer. Exits cleanly when Close is called.
func (b *Bulk) StartCommitLoop() {
	if b.batchCommitTicker == nil {
		return
	}
	if !b.enterLoop() {
		return
	}
	defer b.loopsWG.Done()

	b.commitLoopRunning.Store(true)
	defer b.commitLoopRunning.Store(false)
	for {
		if b.isClosed() {
			return
		}
		select {
		case <-b.stopCh:
			return
		case <-b.batchCommitTicker.C:
			if b.isClosed() {
				return
			}
			b.FlushPendingCommit()
		}
	}
}

// SetForceCommit toggles immediate checkpoint commits after each flushed batch
// (used during graceful shutdown and rebalance stop transitions).
func (b *Bulk) SetForceCommit(force bool) {
	b.forceCommit.Store(force)
}

// Drain waits until all in-flight concurrent bulk requests finish and their
// FIFO acknowledgments execute, panicking if an async batch encountered a fatal error.
func (b *Bulk) Drain() {
	if b.pipeline != nil {
		b.pipeline.drain(true)
	}
}

// DrainErr waits until all in-flight concurrent bulk requests finish without
// panicking, logging and returning any fatal async error captured by the pipeline.
func (b *Bulk) DrainErr() any {
	if b.pipeline == nil {
		return nil
	}
	if fatal := b.pipeline.drain(false); fatal != nil {
		logger.Log.Error("async bulk pipeline finished with fatal error", "error", fatal)
		return fatal
	}
	return nil
}

func (b *Bulk) drainNoPanic() {
	_ = b.DrainErr()
}

// FlushPendingCommit persists acknowledged offsets if any have accumulated since
// the last checkpoint commit. Serialized with commitMu so rebalance and shutdown
// hooks wait for any in-flight checkpoint commit triggered by StartCommitLoop.
func (b *Bulk) FlushPendingCommit() {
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
		scratch = appendEsActionJSON(
			scratch[:0],
			action.ID, action.Type, action.IndexName, action.Routing, action.Source, b.typeName,
		)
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
	if b.isClosed() {
		return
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
	if b.isClosed() {
		return false, false
	}
	if b.isDcpRebalancing {
		logger.Log.Warn("could not add new message to batch while rebalancing")
		return false, false
	}
	b.appendActionsLocked(eventTime, actions, collectionName)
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
		scratch = appendEsActionJSON(
			scratch[:0],
			action.ID, action.Type, action.IndexName, action.Routing, action.Source, b.typeName,
		)
		b.appendSingleActionToSlot(slot, action, scratch)
	}
}

func (b *Bulk) executeSlotSafe(slot *batchSlot) (panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	b.executeBatch(slot.batch, slot.batchSize, slot.batchBytes, slot.latestEventTime)
	return nil
}

func (b *Bulk) executeBatch(items []*dcpElasticsearch.BatchItem, size, byteSize int, latestEventTime time.Time) {
	if len(items) == 0 {
		return
	}
	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnBeforeBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: items,
		})
	}
	err := b.sendBatch(items, size, byteSize, latestEventTime)
	if err != nil && b.sinkResponseHandler == nil {
		logger.Log.Error("error while bulk request", "error", err)
		panic(err)
	}
	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnAfterBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: items,
		})
	}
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
	for i := range count {
		eventTime, collectionName, actions := mapAt(i)
		if len(actions) == 0 {
			continue
		}
		b.enqueueBatchActions(eventTime, collectionName, actions)
	}

	b.flushPendingUnderLock()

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
	slot := b.pipeline.acquireSlot(b.batchSizeLimit)
	defer func() {
		if slot != nil {
			b.pipeline.recycleSlot(slot, b.batchSizeLimit)
		}
	}()

	var scratch []byte
	for i := range count {
		eventTime, collectionName, actions := mapAt(i)
		if len(actions) == 0 {
			continue
		}
		scratch = b.enqueueSlotActions(&slot, scratch, eventTime, collectionName, actions, i < count-1)
	}

	if slot.batchSize > 0 {
		s := slot
		slot = nil
		b.pipeline.submit(b, s, ackFn, commitFn)
	} else {
		s := slot
		slot = nil
		b.pipeline.recycleSlot(s, b.batchSizeLimit)
		b.pipeline.submitSkipped(b, ackFn, commitFn)
	}
	// During graceful stop or rebalance (forceCommit), drain synchronously so
	// stragglers finish and ack before checkpoint save or vBucket release.
	if b.forceCommit.Load() {
		b.Drain()
	}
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
) []byte {
	submitCurrent := func() {
		s := *slotPtr
		*slotPtr = nil
		b.pipeline.submit(b, s, nil, nil)
		*slotPtr = b.pipeline.acquireSlot(b.batchSizeLimit)
	}
	for i := range actions {
		action := b.prepareActionLocked(actions[i], eventTime, collectionName)
		scratch = appendEsActionJSON(
			scratch[:0],
			action.ID, action.Type, action.IndexName, action.Routing, action.Source, b.typeName,
		)
		slot := *slotPtr
		slot.keyBuf = appendActionKey(slot.keyBuf[:0], action)
		prevIdx, isUpdate := slot.batchKeys[string(slot.keyBuf)]
		prevLen := 0
		if isUpdate {
			prevLen = len(slot.batch[prevIdx].Bytes)
		}
		if b.wouldExceedLimit(slot.batchSize, slot.batchBytes, len(scratch), isUpdate, prevLen) {
			submitCurrent()
			slot = *slotPtr
		}
		if !eventTime.IsZero() && eventTime.After(slot.latestEventTime) {
			slot.latestEventTime = eventTime
		}
		b.appendSingleActionToSlot(slot, action, scratch)

		more := hasMoreItems || i < len(actions)-1
		if more && slot.shouldFlush(b.batchSizeLimit, b.batchByteSizeLimit) {
			submitCurrent()
		}
	}
	return scratch
}

func (b *Bulk) flushPendingUnderLock() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if len(b.batch) > 0 {
		b.flushLocked()
	}
}

func (b *Bulk) enqueueBatchActions(eventTime time.Time, collectionName string, actions []document.ESActionDocument) {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	var scratch []byte
	for i := range actions {
		action := b.prepareActionLocked(actions[i], eventTime, collectionName)
		scratch = appendEsActionJSON(
			scratch[:0],
			action.ID, action.Type, action.IndexName, action.Routing, action.Source, b.typeName,
		)
		b.keyBuf = appendActionKey(b.keyBuf[:0], action)
		prevIdx, isUpdate := b.batchKeys[string(b.keyBuf)]
		prevLen := 0
		if isUpdate {
			prevLen = len(b.batch[prevIdx].Bytes)
		}
		if b.wouldExceedLimit(b.batchSize, b.batchByteSize, len(scratch), isUpdate, prevLen) {
			b.flushLocked()
		}
		if !eventTime.IsZero() && eventTime.After(b.latestEventTime) {
			b.latestEventTime = eventTime
		}
		b.appendSingleActionLocked(action, scratch)
		if b.shouldFlushLocked() {
			b.flushLocked()
		}
	}
}

func (b *Bulk) resetBatchLocked() {
	maxCap := maxRetainedSliceCap(b.batchSizeLimit)
	if cap(b.batch) > maxCap {
		b.batch = make([]*dcpElasticsearch.BatchItem, 0, max(b.batchSizeLimit, 0))
	} else {
		clear(b.batch)
		b.batch = b.batch[:0]
	}
	if cap(b.batchItems) > maxCap {
		b.batchItems = make([]dcpElasticsearch.BatchItem, 0, max(b.batchSizeLimit, 0))
	} else {
		clear(b.batchItems)
		b.batchItems = b.batchItems[:0]
	}
	switch {
	case b.sinkResponseHandler != nil, cap(b.batchActions) > maxCap:
		// Detach backing slice when a SinkResponseHandler is installed so pointers
		// retained by OnBeforeBulk/OnAfterBulk remain valid after batch reset.
		b.batchActions = make([]document.ESActionDocument, 0, max(b.batchSizeLimit, 0))
	default:
		clear(b.batchActions)
		b.batchActions = b.batchActions[:0]
	}
	if cap(b.pendingAcks) > maxCap {
		b.pendingAcks = nil
	} else {
		clear(b.pendingAcks)
		b.pendingAcks = b.pendingAcks[:0]
	}
	if cap(b.ndjsonArena) > maxRetainedArenaCap {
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

func (b *Bulk) commitAfterAck(commitFn func()) {
	commit := commitFn
	if commit == nil {
		commit = b.dcpCheckpointCommit
	}
	if commit == nil {
		return
	}
	if b.batchCommitTicker == nil || b.forceCommit.Load() {
		b.commitMu.Lock()
		b.hasUncommittedAcks.Store(false)
		commit()
		b.commitMu.Unlock()
		return
	}
	// When StartCommitLoop owns periodic checkpoint persistence, avoid stalling
	// the ES write hot path on synchronous KV checkpoint writes.
	if b.commitLoopRunning.Load() {
		b.hasUncommittedAcks.Store(true)
		return
	}
	select {
	case <-b.batchCommitTicker.C:
		b.commitMu.Lock()
		b.hasUncommittedAcks.Store(false)
		commit()
		b.commitMu.Unlock()
	default:
		b.hasUncommittedAcks.Store(true)
	}
}

var (
	indexPrefix      = helper.Byte(`{"index":{"_index":"`)
	deletePrefix     = helper.Byte(`{"delete":{"_index":"`)
	updatePrefix     = helper.Byte(`{"update":{"_index":"`)
	scriptPrefix     = helper.Byte(`{"script":`)
	idPrefix         = helper.Byte(`","_id":"`)
	typePrefix       = helper.Byte(`","_type":"`)
	routingPrefix    = helper.Byte(`","routing":"`)
	postFix          = helper.Byte(`"}}`)
	scriptPostfix    = helper.Byte(`,"scripted_upsert":true,"upsert":{}}`)
	updateDocPrefix  = helper.Byte(`{"doc":`)
	updateDocPostfix = helper.Byte(`, "doc_as_upsert":true}`)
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

func appendEsActionJSON(
	meta []byte,
	docID []byte,
	action document.EsAction,
	indexName string,
	routing *string,
	source []byte,
	typeName []byte,
) []byte {
	switch action {
	case document.Index:
		meta = append(meta, indexPrefix...)
	case document.DocUpdate, document.ScriptUpdate:
		meta = append(meta, updatePrefix...)
	case document.Delete:
		meta = append(meta, deletePrefix...)
	default:
		err := fmt.Errorf("bulk: unsupported elasticsearch action %q", action)
		logger.Log.Error("error while serializing elasticsearch action", "error", err)
		panic(err)
	}

	meta = helper.AppendEscapedJSONString(meta, helper.Byte(indexName))
	meta = append(meta, idPrefix...)
	meta = helper.AppendEscapedJSONString(meta, docID)
	if routing != nil {
		meta = append(meta, routingPrefix...)
		meta = helper.AppendEscapedJSONString(meta, helper.Byte(*routing))
	}
	if len(typeName) > 0 {
		meta = append(meta, typePrefix...)
		meta = helper.AppendEscapedJSONString(meta, typeName)
	}
	meta = append(meta, postFix...)

	switch action {
	case document.Index:
		meta = append(meta, '\n')
		meta = appendCompactSource(meta, source)
	case document.DocUpdate:
		meta = append(meta, '\n')
		meta = append(meta, updateDocPrefix...)
		meta = appendCompactSource(meta, source)
		meta = append(meta, updateDocPostfix...)
	case document.ScriptUpdate:
		meta = append(meta, '\n')
		meta = append(meta, scriptPrefix...)
		meta = appendCompactSource(meta, source)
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

		b.flushLock.Lock()
		if b.batchTicker != nil {
			b.batchTicker.Stop()
			b.batchTicker = nil
		}
		b.flushLock.Unlock()
		if b.batchCommitTicker != nil {
			b.batchCommitTicker.Stop()
		}

		b.loopsWG.Wait()

		drainTimeout := b.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultShutdownDrainTimeout
		}
		drainTimer := time.AfterFunc(drainTimeout, b.Cancel)
		defer drainTimer.Stop()

		fatal := b.DrainErr()
		b.flushMessagesForClose(fatal != nil)
		b.Cancel()
	})
}

func (b *Bulk) flushMessagesForClose(hadFatal bool) {
	b.flushLock.Lock()
	flushed := false
	if !b.isDcpRebalancing && len(b.batch) > 0 {
		b.flushLocked()
		flushed = true
	}
	b.flushLock.Unlock()

	if !hadFatal && (flushed || b.hasUncommittedAcks.Load()) {
		b.FlushPendingCommit()
	}
}

func (b *Bulk) flushLocked() {
	if len(b.batch) == 0 {
		return
	}
	defer b.resetBatchLocked()

	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnBeforeBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: b.batch,
		})
	}
	err := b.bulkRequest()
	if err != nil && b.sinkResponseHandler == nil {
		logger.Log.Error("error while bulk request", "error", err)
		panic(err)
	}
	if b.sinkResponseHandler != nil {
		b.sinkResponseHandler.OnAfterBulk(&dcpElasticsearch.SinkResponseHandlerBulkContext{
			BatchItems: b.batch,
		})
	}
	for _, ack := range b.pendingAcks {
		if ack != nil {
			ack()
		}
	}
	if len(b.pendingAcks) > 0 {
		b.hasUncommittedAcks.Store(true)
	}
	if b.batchTicker != nil && !b.isClosed() {
		b.batchTicker.Reset(b.batchTickerDuration)
	}
}

func (b *Bulk) flushMessages() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.isDcpRebalancing {
		return
	}
	flushed := false
	if len(b.batch) > 0 {
		b.flushLocked()
		flushed = true
	}
	if flushed || b.hasUncommittedAcks.Load() {
		b.CheckAndCommit()
	}
}

func (b *Bulk) CheckAndCommit() {
	if b.dcpCheckpointCommit == nil {
		return
	}
	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	if b.batchCommitTicker == nil || b.forceCommit.Load() {
		b.hasUncommittedAcks.Store(false)
		b.dcpCheckpointCommit()
		return
	}

	select {
	case <-b.batchCommitTicker.C:
		b.hasUncommittedAcks.Store(false)
		b.dcpCheckpointCommit()
	default:
		b.hasUncommittedAcks.Store(true)
	}
}

func (b *Bulk) requestFunc(
	_ int,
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

		for attempt := 1; attempt <= maxRetries; attempt++ {
			r, err := esClient.BulkSlices(b.requestContext(), batchItemBytes)
			if err != nil {
				if errors.Is(err, io.ErrUnexpectedEOF) && !b.isClosed() && attempt < maxRetries {
					logger.Log.Warn("unexpected eof error", "attempt", attempt)
					b.retryTransportTotal.Add(1)
					if b.sleepRetry(backoffDuration(attempt, eofRetryInitialInterval, eofRetryMaxInterval)) {
						continue
					}
				}

				b.finalizeProcess(actionsOfBatchItems, fillErrorDataWithBulkRequestError(actionsOfBatchItems, err))
				return err
			}

			errorData, err := hasResponseError(r, actionsOfBatchItems)
			if err != nil && len(errorData) == 0 {
				errorData = fillErrorDataWithBulkRequestError(actionsOfBatchItems, err)
			}
			b.finalizeProcess(actionsOfBatchItems, errorData)
			if err != nil {
				return err
			}
			return nil
		}

		err := errors.New("max retry cannot be 0")
		b.finalizeProcess(actionsOfBatchItems, fillErrorDataWithBulkRequestError(actionsOfBatchItems, err))
		return err
	}
}

// bulkItemError describes a single failed item inside an HTTP 200 bulk
// response: its position in the submitted body, its per-item HTTP status,
// optional fallback id/index, and the raw item JSON used as the error message.
type bulkItemError struct {
	msg      string
	id       string
	index    string
	position int
	status   int
}

func formatAggregatedErrors(header string, allActions []*document.ESActionDocument, errorData map[string]string) error {
	var sb strings.Builder
	sb.WriteString(header)
	seen := make(map[string]struct{}, min(len(errorData), 16))
	suppressed := 0
	for _, action := range allActions {
		if action == nil {
			continue
		}
		msg, ok := errorData[getActionKey(*action)]
		if !ok {
			continue
		}
		if _, dup := seen[msg]; dup {
			suppressed++
			continue
		}
		seen[msg] = struct{}{}
		if sb.Len()+len(msg)+1 > maxAggregatedErrorBytes {
			suppressed++
			continue
		}
		sb.WriteString(msg)
		if !strings.HasSuffix(msg, "\n") {
			sb.WriteByte('\n')
		}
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
// per item.
func (b *Bulk) requestFuncWithRetry(
	_ int,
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

		finalErrorData := b.retryBulk(allActions, allBytes, esClient, retry)

		b.finalizeProcess(allActions, finalErrorData)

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
// backoff until nothing retryable remains or maxRetries is exhausted, and
// returns the terminal per-item errors keyed by action key.
func (b *Bulk) retryBulk(
	allActions []*document.ESActionDocument,
	allBytes [][]byte,
	esClient *client.Client,
	retry *config.Retry,
) map[string]string {
	finalErrorData := make(map[string]string)

	// pending holds indexes into allActions/allBytes still to be tried.
	pending := make([]int, len(allActions))
	for i := range pending {
		pending[i] = i
	}
	reqBytes := make([][]byte, 0, len(allActions))

	for attempt := 0; len(pending) > 0; attempt++ {
		pending = b.attemptBulk(attempt, pending, allActions, allBytes, reqBytes[:0], esClient, retry, finalErrorData)
		if len(pending) > 0 {
			if !b.sleepRetry(backoffDuration(attempt+1, retry.InitialInterval, retry.MaxInterval)) {
				for _, idx := range pending {
					finalErrorData[getActionKey(*allActions[idx])] = context.Canceled.Error()
				}
				break
			}
		}
	}

	return finalErrorData
}

// attemptBulk submits the pending items once and classifies the outcome. It
// returns the indexes that should be retried on the next attempt: the same
// pending set for a retryable transport/whole-response failure, the subset of
// retryable per-item failures, or nil when nothing remains. Terminal failures
// are written to finalErrorData before returning.
func (b *Bulk) attemptBulk(
	attempt int,
	pending []int,
	allActions []*document.ESActionDocument,
	allBytes [][]byte,
	reqBytes [][]byte,
	esClient *client.Client,
	retry *config.Retry,
	finalErrorData map[string]string,
) []int {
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
				finalErrorData[getActionKey(*allActions[idx])] = msg
			}
		}
	}

	r, err := esClient.BulkSlices(b.requestContext(), reqBytes)
	if err != nil {
		if !b.isClosed() && attempt < retry.MaxRetries && isRetryableTransportErr(err) {
			b.retryTransportTotal.Add(1)
			logger.Log.Warn(
				"retrying bulk request after transport error",
				"attempt", attempt+1,
				"maxRetries", retry.MaxRetries,
				"items", len(pending),
				"error", err,
			)
			return pending
		}
		markErrors(err.Error())
		return nil
	}

	if r == nil {
		markErrors("elasticsearch response is nil")
		return nil
	}

	if r.IsError() {
		status := r.StatusCode
		respStr := r.String()
		if r.Body != nil {
			_ = r.Body.Close()
		}
		if status == http.StatusUnauthorized {
			panicUnauthorizedMessage(respStr)
		}
		msg := fmt.Sprintf("bulk request has error %v", respStr)
		if !b.isClosed() && attempt < retry.MaxRetries && isRetryableStatus(status, retry.RetryOnStatus) {
			b.retryStatusTotal.Add(1)
			logger.Log.Warn(
				"retrying bulk request after retryable status",
				"status", status,
				"attempt", attempt+1,
				"maxRetries", retry.MaxRetries,
				"items", len(pending),
			)
			return pending
		}
		markErrors(msg)
		return nil
	}

	itemErrors, parseErr := parseBulkItemErrorsWithCount(r, len(pending))
	if parseErr != nil {
		markErrors(parseErr.Error())
		return nil
	}
	if len(itemErrors) == 0 {
		return nil
	}

	return b.classifyItemErrors(attempt, pending, allActions, retry, itemErrors, finalErrorData)
}

// classifyItemErrors splits per-item bulk failures into the retryable set
// (returned as global indexes) and terminal ones (written to finalErrorData).
func (b *Bulk) classifyItemErrors(
	attempt int,
	pending []int,
	allActions []*document.ESActionDocument,
	retry *config.Retry,
	itemErrors []bulkItemError,
	finalErrorData map[string]string,
) []int {
	var nextPending []int
	for _, ie := range itemErrors {
		// Reject malformed responses reporting an out-of-range item index by
		// failing all remaining pending items instead of silently succeeding.
		if ie.position < 0 || ie.position >= len(pending) {
			msg := fmt.Sprintf("malformed bulk response: item position %d out of range [0, %d)", ie.position, len(pending))
			for _, idx := range pending {
				if allActions[idx] != nil {
					k := getActionKey(*allActions[idx])
					if _, exists := finalErrorData[k]; !exists {
						finalErrorData[k] = msg
					}
				}
			}
			return nil
		}
		globalIdx := pending[ie.position]
		if !b.isClosed() && attempt < retry.MaxRetries && isRetryableStatus(ie.status, retry.RetryOnStatus) {
			nextPending = append(nextPending, globalIdx)
		} else if allActions[globalIdx] != nil {
			finalErrorData[getActionKey(*allActions[globalIdx])] = ie.msg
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
	return nextPending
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
	)
	for field := iter.ReadObject(); field != ""; field = iter.ReadObject() {
		switch field {
		case "errors":
			hasErrors = iter.ReadBool()
			sawErrors = true
			if iter.Error != nil {
				return nil, iter.Error
			}
		case "items":
			sawItems = true
			var err error
			switch {
			case sawErrors && hasErrors:
				result, itemCount, err = readBulkErrorItems(iter)
			case sawErrors:
				itemCount, err = countBulkItems(iter)
			case iter.WhatIsNext() != jsoniter.ArrayValue:
				return nil, errors.New("invalid bulk response JSON: items must be an array")
			default:
				itemsCaptured = iter.SkipAndReturnBytes()
			}
			if err != nil {
				return nil, err
			}
		default:
			iter.Skip()
		}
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
			iter.Skip()
			continue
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

func inspectBulkItem(rawItem []byte, idx int) (bulkItemError, bool, error) {
	sub := jsoniter.ConfigFastest.BorrowIterator(rawItem)
	defer jsoniter.ConfigFastest.ReturnIterator(sub)

	for op := sub.ReadObject(); op != ""; op = sub.ReadObject() {
		if sub.WhatIsNext() != jsoniter.ObjectValue {
			sub.Skip()
			continue
		}
		var (
			status   int
			id       string
			index    string
			hasError bool
		)
		for k := sub.ReadObject(); k != ""; k = sub.ReadObject() {
			switch k {
			case "status":
				status = sub.ReadInt()
			case "_id":
				id = sub.ReadString()
			case "_index":
				index = sub.ReadString()
			case "error":
				hasError = sub.WhatIsNext() != jsoniter.NilValue
				sub.Skip()
			default:
				sub.Skip()
			}
			if sub.Error != nil {
				return bulkItemError{}, false, fmt.Errorf("invalid bulk response item %d: %w", idx, sub.Error)
			}
		}
		if sub.Error != nil {
			return bulkItemError{}, false, fmt.Errorf("invalid bulk response item %d: %w", idx, sub.Error)
		}
		if hasError {
			return bulkItemError{
				position: idx,
				status:   status,
				id:       id,
				index:    index,
				msg:      string(rawItem) + "\n",
			}, true, nil
		}
	}
	if sub.Error != nil {
		return bulkItemError{}, false, fmt.Errorf("invalid bulk response item %d: %w", idx, sub.Error)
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

	var (
		panicMu    sync.Mutex
		firstPanic any
	)
	eg, _ := errgroup.WithContext(context.Background())
	for _, ck := range clusterKeys {
		partition := byCluster[ck]
		esClient := b.esClients[ck]
		esSettings := b.elasticsearchSettingsForCluster(ck)

		eg.Go(func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					panicMu.Lock()
					if firstPanic == nil {
						firstPanic = r
					}
					panicMu.Unlock()
					err = errBulkRequestPanicked
				}
			}()
			return b.bulkRequestPartitionForCluster(ck, partition, esClient, esSettings)
		})
	}
	err := eg.Wait()
	if firstPanic != nil {
		panic(firstPanic)
	}
	return err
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

	var err error
	retry := esSettings.Retry
	if retry != nil && retry.Enabled {
		err = b.requestFuncWithRetry(0, partition, esClient, retry)()
	} else {
		err = b.requestFunc(0, partition, esClient, esSettings.MaxRetries)()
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
	panicUnauthorizedMessage(r.String())
}

func hasResponseError(r *client.Response, batchActions []*document.ESActionDocument) (map[string]string, error) {
	if r == nil {
		return nil, errors.New("elasticsearch response is nil")
	}
	defer func() {
		if r.Body != nil {
			_ = r.Body.Close()
		}
	}()
	panicOnUnauthorized(r)
	if r.IsError() {
		return nil, fmt.Errorf("bulk request has error %v", r.String())
	}
	data, err := r.Bytes()
	if err != nil {
		return nil, err
	}
	itemErrors, err := parseBulkItemErrorsBytesWithCount(data, len(batchActions))
	if err != nil {
		return nil, err
	}
	if len(itemErrors) == 0 {
		return nil, nil
	}
	return joinItemErrors(itemErrors, batchActions)
}

func joinItemErrors(itemErrors []bulkItemError, batchActions []*document.ESActionDocument) (map[string]string, error) {
	var sb strings.Builder
	ivd := make(map[string]string, len(itemErrors))
	sb.WriteString("bulk request has error. Errors will be listed below:\n")
	for _, ie := range itemErrors {
		if ie.position < 0 || ie.position >= len(batchActions) || batchActions[ie.position] == nil {
			msg := fmt.Sprintf("malformed bulk response: item position %d out of range [0, %d)\n", ie.position, len(batchActions))
			return fillErrorDataWithBulkRequestError(batchActions, errors.New(msg)), errors.New(msg)
		}
		sb.WriteString(ie.msg)
		ivd[getActionKey(*batchActions[ie.position])] = ie.msg
	}
	return ivd, errors.New(sb.String())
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

func fillErrorDataWithBulkRequestError(batchActions []*document.ESActionDocument, err error) map[string]string {
	errorData := make(map[string]string, len(batchActions))
	errStr := err.Error()
	for _, action := range batchActions {
		if action == nil {
			continue
		}
		errorData[getActionKey(*action)] = errStr
	}
	return errorData
}

func (b *Bulk) LockMetrics() {
	b.metricCounterMutex.Lock()
}

func (b *Bulk) UnlockMetrics() {
	b.metricCounterMutex.Unlock()
}

func (b *Bulk) finalizeProcess(batchActions []*document.ESActionDocument, errorData map[string]string) {
	if len(batchActions) == 0 {
		return
	}
	if len(errorData) == 0 {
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
				b.sinkResponseHandler.OnSuccess(&dcpElasticsearch.SinkResponseHandlerContext{Action: &actionCopy})
			}
		}
		return
	}

	var keyBuf []byte
	b.LockMetrics()
	for _, action := range batchActions {
		if action == nil {
			continue
		}
		keyBuf = appendActionKey(keyBuf[:0], *action)
		if _, ok := errorData[string(keyBuf)]; ok {
			b.countErrorLocked(action)
		} else {
			b.countSuccessLocked(action)
		}
	}
	b.UnlockMetrics()

	if b.sinkResponseHandler == nil {
		return
	}
	for _, action := range batchActions {
		if action == nil {
			continue
		}
		keyBuf = appendActionKey(keyBuf[:0], *action)
		actionCopy := *action
		if errMsg, ok := errorData[string(keyBuf)]; ok {
			b.sinkResponseHandler.OnError(&dcpElasticsearch.SinkResponseHandlerContext{
				Action: &actionCopy,
				Err:    errors.New(errMsg),
			})
		} else {
			b.sinkResponseHandler.OnSuccess(&dcpElasticsearch.SinkResponseHandlerContext{Action: &actionCopy})
		}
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
