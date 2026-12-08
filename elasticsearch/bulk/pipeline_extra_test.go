package bulk

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

func TestPipeline_SlotResetAndRecycleEdgeCases(t *testing.T) {
	p := newBulkPipeline(1)
	p.recycleSlot(nil, 10)
	if len(p.freeSlots) != 0 {
		t.Fatal("nil slot must not be added to pool")
	}

	s := newBatchSlot(1)
	s.ndjsonArena = make([]byte, 16, maxRetainedArenaCap+1)
	for i := range 6 {
		s.batchKeys[fmt.Sprintf("k%d", i)] = i
	}
	s.batchSize = 6
	s.batchBytes = 100
	s.latestEventTime = time.Now()

	p.recycleSlot(s, 1)
	if s.ndjsonArena != nil {
		t.Fatal("oversized ndjsonArena should be released on reset")
	}
	if len(s.batchKeys) != 0 || s.batchSize != 0 || s.batchBytes != 0 || !s.latestEventTime.IsZero() {
		t.Fatalf("slot fields were not reset: %+v", s)
	}

	// Pool holds at most maxInFlight+1 (2) slots; extras are dropped.
	p.recycleSlot(newBatchSlot(1), 1)
	p.recycleSlot(newBatchSlot(1), 1)
	if len(p.freeSlots) != 2 {
		t.Fatalf("expected freeSlots capped at 2, got %d", len(p.freeSlots))
	}

	reused, ok := p.acquireSlot(nil, 1)
	if !ok || reused == nil || len(p.freeSlots) != 1 {
		t.Fatalf("expected acquireSlot to pop from pool, ok=%t remaining=%d", ok, len(p.freeSlots))
	}
}

func TestPipeline_HasKeyConflictLockedBothMapOrders(t *testing.T) {
	p := newBulkPipeline(2)
	if p.hasKeyConflictLocked(map[string]int{"a": 0}) {
		t.Fatal("empty activeKeys must not conflict")
	}
	p.activeKeys["a"] = 1
	p.activeKeys["b"] = 1
	p.activeKeys["c"] = 1

	if p.hasKeyConflictLocked(nil) {
		t.Fatal("empty slotKeys must not conflict")
	}
	// len(slotKeys) <= len(activeKeys): hit and miss
	if !p.hasKeyConflictLocked(map[string]int{"b": 0}) {
		t.Fatal("expected conflict on key b")
	}
	if p.hasKeyConflictLocked(map[string]int{"z": 0}) {
		t.Fatal("unexpected conflict on key z")
	}

	// len(slotKeys) > len(activeKeys): hit and miss
	p.activeKeys = map[string]int{"hit": 1}
	if !p.hasKeyConflictLocked(map[string]int{"x": 0, "y": 1, "hit": 2}) {
		t.Fatal("expected conflict when slotKeys larger than activeKeys")
	}
	if p.hasKeyConflictLocked(map[string]int{"x": 0, "y": 1, "z": 2}) {
		t.Fatal("unexpected conflict when disjoint and slotKeys larger than activeKeys")
	}
}

func TestPipeline_SubmitSkippedIdleAndFatalErrorPaths(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if strings.Contains(string(raw), `"boom"`) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"fail"}`))
			return
		}
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer srv.Close()

	b := newPipelineTestBulk(t, srv.URL, 10, 2)

	// Idle submitSkipped acknowledges immediately without committing in default auto mode.
	var acked, committed atomic.Int32
	b.pipeline.submitSkipped(b, func() { acked.Add(1) }, func() { committed.Add(1) }, false)
	if acked.Load() != 1 || committed.Load() != 0 {
		t.Fatalf("expected immediate ack and 0 commits in auto mode when idle, got ack=%d commit=%d", acked.Load(), committed.Load())
	}

	// In manual mode, idle submitSkipped acknowledges and commits immediately.
	bManual := newPipelineTestBulkWithCheckpoint(t, srv.URL, 10, 2, "manual")
	var mAcked, mCommitted atomic.Int32
	bManual.pipeline.submitSkipped(bManual, func() { mAcked.Add(1) }, func() { mCommitted.Add(1) }, false)
	if mAcked.Load() != 1 || mCommitted.Load() != 1 {
		t.Fatalf("expected immediate ack+commit in manual mode when idle, got ack=%d commit=%d", mAcked.Load(), mCommitted.Load())
	}

	// Trigger fatal error in background slot, then wait until fatalErr is recorded.
	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("boom"), []byte(`{}`), nil),
		}
	}, func() { acked.Add(1) }, nil)

	deadline := time.Now().Add(2 * time.Second)
	for {
		b.pipeline.mu.Lock()
		hasFatal := b.pipeline.fatalErr != nil
		b.pipeline.mu.Unlock()
		if hasFatal {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for fatalErr")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// acquireSlot surfaces fatalErr via waitAndTakeFatalLocked.
	assertBulkPanics(t, func() {
		_, _ = b.pipeline.acquireSlot(b, 1)
	})

	// submit surfaces fatalErr and recycles the slot.
	b.pipeline.mu.Lock()
	b.pipeline.fatalErr = "injected-submit-err"
	b.pipeline.mu.Unlock()
	slot := newBatchSlot(1)
	slot.batchKeys["k"] = 0
	assertBulkPanics(t, func() {
		b.pipeline.submit(b, slot, nil, nil, false)
	})

	// submitSkipped surfaces fatalErr via waitAndTakeFatalLocked.
	b.pipeline.mu.Lock()
	b.pipeline.fatalErr = "injected-skip-err"
	b.pipeline.mu.Unlock()
	assertBulkPanics(t, func() {
		b.pipeline.submitSkipped(b, nil, nil, false)
	})

	// drainNoPanic clears fatalErr without panicking.
	b.pipeline.mu.Lock()
	b.pipeline.fatalErr = "cleared-on-close"
	b.pipeline.mu.Unlock()
	b.drainNoPanic()
}

func TestPipeline_DeduplicationSliceGrowthAndCapacityBound(t *testing.T) {
	var (
		inFlight atomic.Int32
		maxSeen  atomic.Int32
		mu       sync.Mutex
		bodies   []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxSeen.Load()
			if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(raw))
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer srv.Close()

	// Start with small batchSizeLimit=10 and maxInFlight=2; verify in-slot dedup and slice growth.
	b := newPipelineTestBulk(t, srv.URL, 10, 2)
	b.ProcessBatch(3, func(i int) (time.Time, string, []document.ESActionDocument) {
		if i < 2 {
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte("dup"), []byte(fmt.Sprintf(`{"v":%d}`, i+1)), nil),
			}
		}
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("other"), []byte(`{"v":3}`), nil),
		}
	}, nil, nil)
	b.Drain()

	mu.Lock()
	firstBody := bodies[0]
	mu.Unlock()
	if strings.Contains(firstBody, `{"v":1}`) || !strings.Contains(firstBody, `{"v":2}`) || !strings.Contains(firstBody, `"other"`) {
		t.Fatalf("expected deduplicated payload with v=2 and other, got:\n%s", firstBody)
	}

	// Explicit slice reallocation on a 0-cap slot verifies batch pointers are repointed cleanly.
	zeroSlot := &batchSlot{}
	b.appendActionsToSlot(zeroSlot, time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("g1"), []byte(`{"n":1}`), nil),
		document.NewIndexAction([]byte("g2"), []byte(`{"n":2}`), nil),
		document.NewIndexAction([]byte("g3"), []byte(`{"n":3}`), nil),
	}, "_default")
	if zeroSlot.batchSize != 3 || string(zeroSlot.batch[0].Action.ID) != "g1" || string(zeroSlot.batch[2].Action.ID) != "g3" {
		t.Fatalf("unexpected slot after growth: size=%d", zeroSlot.batchSize)
	}

	// Backpressure & strict FIFO ack across 12 batches with maxInFlight=2.
	var ackMu sync.Mutex
	ackOrder := make([]int, 0, 12)
	for i := range 12 {
		id := i
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte(fmt.Sprintf("k-%d", id)), []byte(`{}`), nil),
			}
		}, func() {
			ackMu.Lock()
			ackOrder = append(ackOrder, id)
			ackMu.Unlock()
		}, nil)
	}
	b.Drain()

	if maxSeen.Load() > 2 {
		t.Fatalf("expected in-flight capped at 2, observed %d", maxSeen.Load())
	}
	if len(ackOrder) != 12 {
		t.Fatalf("expected 12 acks, got %d", len(ackOrder))
	}
	for i, v := range ackOrder {
		if v != i {
			t.Fatalf("out-of-order FIFO ack at %d: %v", i, ackOrder)
		}
	}
}
