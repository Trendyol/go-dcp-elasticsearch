package dcpelasticsearch

import (
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
)

type DcpEventHandler struct {
	bulk *bulk.Bulk
}

func (h *DcpEventHandler) drainAndCommitSafe() {
	if h == nil || h.bulk == nil {
		return
	}
	if fatal := h.bulk.DrainErr(); fatal == nil {
		h.bulk.FlushPendingCommit()
	}
}

func (h *DcpEventHandler) BeforeRebalanceStart() {
	if h == nil || h.bulk == nil {
		return
	}
	// Force synchronous draining and commits during incremental rebalance so no
	// async ES writes remain in flight after vBuckets are released to another pod
	// and manual checkpoints are not dropped before eviction.
	h.bulk.SetForceCommit(true)
	h.drainAndCommitSafe()
}

func (h *DcpEventHandler) AfterRebalanceStart() {
	h.drainAndCommitSafe()
}

func (h *DcpEventHandler) BeforeRebalanceEnd() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.SetForceCommit(true)
	h.drainAndCommitSafe()
}

func (h *DcpEventHandler) AfterRebalanceEnd() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.SetForceCommit(false)
}

func (h *DcpEventHandler) BeforeStreamStart() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.SetForceCommit(false)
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
	// acknowledged offsets are persisted without aborting go-dcp cleanupOnce.
	h.bulk.SetForceCommit(true)
	h.drainAndCommitSafe()
}

func (h *DcpEventHandler) AfterStreamStop() {
}
