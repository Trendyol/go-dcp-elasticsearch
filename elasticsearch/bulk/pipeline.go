package bulk

import (
	"sync"
	"time"

	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

const (
	defaultMaxRetainedKeys = 4096
	maxRetainedKeyBufCap   = 64 * 1024
	maxRetainedPendingAcks = 256
)

func maxRetainedSliceCap(sizeLimit int) int {
	if sizeLimit > 0 {
		return max(sizeLimit*4, 64)
	}
	return defaultMaxRetainedKeys
}

type batchSlot struct {
	latestEventTime time.Time
	ndjsonArena     []byte
	keyBuf          []byte
	actions         []document.ESActionDocument
	batchItems      []dcpElasticsearch.BatchItem
	batch           []*dcpElasticsearch.BatchItem
	batchKeys       map[string]int
	batchSize       int
	batchBytes      int
}

func newBatchSlot(initialCap int) *batchSlot {
	c := max(initialCap, 0)
	return &batchSlot{
		actions:    make([]document.ESActionDocument, 0, c),
		batchItems: make([]dcpElasticsearch.BatchItem, 0, c),
		batch:      make([]*dcpElasticsearch.BatchItem, 0, c),
		batchKeys:  make(map[string]int, c),
	}
}

func (s *batchSlot) shouldFlush(sizeLimit, byteLimit int) bool {
	return (sizeLimit > 0 && s.batchSize >= sizeLimit) ||
		(byteLimit > 0 && s.batchBytes >= byteLimit)
}

func (s *batchSlot) reset(sizeLimit int, detachActions bool) {
	maxCap := maxRetainedSliceCap(sizeLimit)
	if cap(s.batch) > maxCap {
		s.batch = make([]*dcpElasticsearch.BatchItem, 0, max(sizeLimit, 0))
	} else {
		clear(s.batch)
		s.batch = s.batch[:0]
	}
	if cap(s.batchItems) > maxCap {
		s.batchItems = make([]dcpElasticsearch.BatchItem, 0, max(sizeLimit, 0))
	} else {
		clear(s.batchItems)
		s.batchItems = s.batchItems[:0]
	}
	if detachActions || cap(s.actions) > maxCap {
		s.actions = make([]document.ESActionDocument, 0, max(sizeLimit, 0))
	} else {
		clear(s.actions)
		s.actions = s.actions[:0]
	}
	if cap(s.ndjsonArena) > maxRetainedArenaCap {
		s.ndjsonArena = nil
	} else {
		s.ndjsonArena = s.ndjsonArena[:0]
	}
	if cap(s.keyBuf) > maxRetainedKeyBufCap {
		s.keyBuf = nil
	} else {
		s.keyBuf = s.keyBuf[:0]
	}
	if len(s.batchKeys) > maxCap {
		s.batchKeys = make(map[string]int, max(sizeLimit, 0))
	} else {
		clear(s.batchKeys)
	}
	s.latestEventTime = time.Time{}
	s.batchSize = 0
	s.batchBytes = 0
}

type pendingAckEntry struct {
	ackFn    func()
	commitFn func()
	done     bool
	failed   bool
}

// bulkPipeline keeps up to maxInFlight independent bulk HTTP requests running
// concurrently (each sized up to batchSizeLimit / batchByteSizeLimit, matching
// Couchbase Elasticsearch Connector's concurrentRequests semantics) while
// strictly preserving:
//   - per-document write ordering via activeKeys conflict waiting, and
//   - FIFO at-least-once offset acknowledgment via pendingAcks.
type bulkPipeline struct {
	cond           *sync.Cond
	activeKeys     map[string]int
	freeSlots      []*batchSlot
	pendingAcks    []*pendingAckEntry
	fatalErr       any
	pendingHead    int
	peakActiveKeys int
	maxInFlight    int
	inFlight       int
	mu             sync.Mutex
	acking         bool
}

func newBulkPipeline(maxInFlight int) *bulkPipeline {
	p := &bulkPipeline{
		activeKeys:  make(map[string]int),
		freeSlots:   make([]*batchSlot, 0, maxInFlight+1),
		maxInFlight: maxInFlight,
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *bulkPipeline) pendingLenLocked() int {
	return len(p.pendingAcks) - p.pendingHead
}

func (p *bulkPipeline) popPendingLocked() *pendingAckEntry {
	head := p.pendingAcks[p.pendingHead]
	p.pendingAcks[p.pendingHead] = nil
	p.pendingHead++
	if p.pendingHead == len(p.pendingAcks) {
		p.pendingHead = 0
		if cap(p.pendingAcks) > maxRetainedPendingAcks {
			p.pendingAcks = nil
		} else {
			p.pendingAcks = p.pendingAcks[:0]
		}
	} else if p.pendingHead >= 64 && p.pendingHead*2 >= len(p.pendingAcks) {
		rem := copy(p.pendingAcks, p.pendingAcks[p.pendingHead:])
		clear(p.pendingAcks[rem:])
		p.pendingAcks = p.pendingAcks[:rem]
		p.pendingHead = 0
	}
	return head
}

func (p *bulkPipeline) clearPendingLocked() {
	clear(p.pendingAcks[p.pendingHead:])
	p.pendingHead = 0
	if cap(p.pendingAcks) > maxRetainedPendingAcks {
		p.pendingAcks = nil
	} else {
		p.pendingAcks = p.pendingAcks[:0]
	}
}

func (p *bulkPipeline) acquireSlot(initialCap int) *batchSlot {
	p.mu.Lock()
	if p.fatalErr != nil {
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}
	if n := len(p.freeSlots); n > 0 {
		slot := p.freeSlots[n-1]
		p.freeSlots[n-1] = nil
		p.freeSlots = p.freeSlots[:n-1]
		p.mu.Unlock()
		return slot
	}
	p.mu.Unlock()
	return newBatchSlot(initialCap)
}

func (p *bulkPipeline) recycleSlot(slot *batchSlot, sizeLimit int) {
	if slot == nil {
		return
	}
	slot.reset(sizeLimit, false)
	p.mu.Lock()
	if len(p.freeSlots) <= p.maxInFlight {
		p.freeSlots = append(p.freeSlots, slot)
	}
	p.mu.Unlock()
}

func (p *bulkPipeline) submit(b *Bulk, slot *batchSlot, ackFn, commitFn func()) {
	p.mu.Lock()
	for p.fatalErr == nil && (p.inFlight >= p.maxInFlight || p.hasKeyConflictLocked(slot.batchKeys)) {
		p.cond.Wait()
	}
	if p.fatalErr != nil {
		slot.reset(b.batchSizeLimit, false)
		if len(p.freeSlots) <= p.maxInFlight {
			p.freeSlots = append(p.freeSlots, slot)
		}
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}

	for k := range slot.batchKeys {
		p.activeKeys[k]++
	}
	if len(p.activeKeys) > p.peakActiveKeys {
		p.peakActiveKeys = len(p.activeKeys)
	}
	entry := &pendingAckEntry{ackFn: ackFn, commitFn: commitFn}
	p.pendingAcks = append(p.pendingAcks, entry)
	p.inFlight++
	p.mu.Unlock()

	go p.runSlot(b, slot, entry)
}

func (p *bulkPipeline) submitSkipped(b *Bulk, ackFn, commitFn func()) {
	p.mu.Lock()
	if p.fatalErr != nil {
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}
	p.pendingAcks = append(p.pendingAcks, &pendingAckEntry{
		ackFn:    ackFn,
		commitFn: commitFn,
		done:     true,
	})
	p.drainReadyAcksLocked(b)
	if p.fatalErr != nil {
		err := p.waitAndTakeFatalLocked()
		p.mu.Unlock()
		panic(err)
	}
	p.mu.Unlock()
}

func (p *bulkPipeline) runSlot(b *Bulk, slot *batchSlot, entry *pendingAckEntry) {
	slotPanic := b.executeSlotSafe(slot)

	p.mu.Lock()
	for k := range slot.batchKeys {
		if rem := p.activeKeys[k] - 1; rem <= 0 {
			delete(p.activeKeys, k)
		} else {
			p.activeKeys[k] = rem
		}
	}
	p.inFlight--
	if p.inFlight == 0 && p.peakActiveKeys > defaultMaxRetainedKeys {
		p.activeKeys = make(map[string]int)
		p.peakActiveKeys = 0
	}
	slot.reset(b.batchSizeLimit, b.sinkResponseHandler != nil)
	if len(p.freeSlots) <= p.maxInFlight {
		p.freeSlots = append(p.freeSlots, slot)
	}

	if slotPanic != nil {
		entry.failed = true
		if p.fatalErr == nil {
			p.fatalErr = slotPanic
		}
		p.cond.Broadcast()
		p.mu.Unlock()
		return
	}

	entry.done = true
	p.cond.Broadcast()
	p.drainReadyAcksLocked(b)
	p.mu.Unlock()
}

func runAckAndCommitSafe(b *Bulk, ackFn, commitFn func()) (panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	if ackFn != nil {
		ackFn()
	}
	if ackFn != nil || commitFn != nil {
		b.commitAfterAck(commitFn)
	}
	return nil
}

func (p *bulkPipeline) drainReadyAcksLocked(b *Bulk) {
	if p.acking {
		return
	}
	p.acking = true
	defer func() {
		p.acking = false
		p.cond.Broadcast()
	}()
	for p.pendingLenLocked() > 0 && p.fatalErr == nil {
		head := p.pendingAcks[p.pendingHead]
		if !head.done || head.failed {
			break
		}
		p.popPendingLocked()
		p.mu.Unlock()
		ackPanic := runAckAndCommitSafe(b, head.ackFn, head.commitFn)
		p.mu.Lock()
		if ackPanic != nil {
			if p.fatalErr == nil {
				p.fatalErr = ackPanic
			}
			break
		}
	}
}

func (p *bulkPipeline) drain(repanic bool) any {
	p.mu.Lock()
	p.waitIdleLocked()
	if p.fatalErr != nil {
		p.clearPendingLocked()
		err := p.fatalErr
		p.fatalErr = nil
		p.mu.Unlock()
		if repanic {
			panic(err)
		}
		return err
	}
	p.mu.Unlock()
	return nil
}

func (p *bulkPipeline) waitIdleLocked() {
	for p.inFlight > 0 || p.acking {
		p.cond.Wait()
	}
}

func (p *bulkPipeline) waitAndTakeFatalLocked() any {
	seen := p.fatalErr
	p.waitIdleLocked()
	p.clearPendingLocked()
	if p.fatalErr != nil {
		err := p.fatalErr
		p.fatalErr = nil
		return err
	}
	return seen
}

func (p *bulkPipeline) hasKeyConflictLocked(slotKeys map[string]int) bool {
	if len(p.activeKeys) == 0 || len(slotKeys) == 0 {
		return false
	}
	if len(slotKeys) <= len(p.activeKeys) {
		for k := range slotKeys {
			if _, busy := p.activeKeys[k]; busy {
				return true
			}
		}
		return false
	}
	for k := range p.activeKeys {
		if _, busy := slotKeys[k]; busy {
			return true
		}
	}
	return false
}
