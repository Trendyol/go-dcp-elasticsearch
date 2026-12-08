package dcpelasticsearch

import (
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
)

type DcpEventHandler struct {
	bulk           *bulk.Bulk
	isShuttingDown func() bool
}

func (h *DcpEventHandler) drainAndCommitSafe() {
	if h == nil || h.bulk == nil {
		return
	}
	if fatal := h.bulk.DrainErr(); fatal == nil {
		h.bulk.FlushPendingCommit()
	}
}

func (h *DcpEventHandler) drainAndCommitRebalance() {
	if h == nil || h.bulk == nil {
		return
	}
	if fatal := h.bulk.DrainErr(); fatal != nil {
		if !h.bulk.IsClosed() && !h.bulk.IsStopping() {
			if taken := h.bulk.TakeFatalErr(); taken != nil {
				panic(taken)
			}
			panic(fatal)
		}
		return
	}
	h.bulk.FlushPendingCommit()
}

func (h *DcpEventHandler) BeforeRebalanceStart() {
	if h == nil || h.bulk == nil {
		return
	}
	// Force synchronous draining during incremental rebalance so no async ES writes
	// remain in flight and all batch.Ack() calls finish before go-dcp saves auto
	// checkpoints or evicts vBuckets (and manual commits are flushed promptly).
	h.bulk.SetForceCommit(true)
	h.drainAndCommitRebalance()
}

func (h *DcpEventHandler) AfterRebalanceStart() {
	h.drainAndCommitRebalance()
}

func (h *DcpEventHandler) BeforeRebalanceEnd() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.SetForceCommit(true)
	h.drainAndCommitRebalance()
}

func (h *DcpEventHandler) AfterRebalanceEnd() {
	if h == nil || h.bulk == nil {
		return
	}
	if !h.bulk.IsShuttingDown() && (h.isShuttingDown == nil || !h.isShuttingDown()) {
		h.bulk.SetForceCommit(false)
	}
}

func (h *DcpEventHandler) BeforeStreamStart() {
	if h == nil || h.bulk == nil {
		return
	}
	if !h.bulk.IsShuttingDown() && (h.isShuttingDown == nil || !h.isShuttingDown()) {
		h.bulk.SetStopping(false)
		h.bulk.SetForceCommit(false)
	}
	h.bulk.PrepareEndRebalancing()
}

func (h *DcpEventHandler) AfterStreamStart() {
}

func (h *DcpEventHandler) BeforeStreamStop() {
	if h == nil || h.bulk == nil {
		return
	}
	// BatchConsumer flushes buffered items prior to this hook and may flush
	// drained stragglers during finalizeBatchConsumerOnClose; force-commit
	// plus non-panicking Drain guarantees in-flight bulk requests complete and
	// call batch.Ack() before checkpoint save without aborting go-dcp cleanupOnce.
	// FlushPendingCommit persists any remaining manual-mode acks (no-op in auto mode).
	// Any latched fatal async error stays available for connector.Start() to re-panic.
	h.bulk.SetStopping(true)
	h.bulk.SetForceCommit(true)
	h.drainAndCommitSafe()
}

func (h *DcpEventHandler) AfterStreamStop() {
}
