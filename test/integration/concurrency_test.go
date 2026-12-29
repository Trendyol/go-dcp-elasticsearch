package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

const occVersionConflictType = "version_conflict_engine_exception"

type occOutcomeKey struct {
	actionType document.EsAction
	id         string
	version    int64
}

type occRecordingHandler struct {
	*recordingHandler
	delegate       dcpElasticsearch.SinkResponseHandler
	mu             sync.Mutex
	conflictCounts map[occOutcomeKey]int
	conflictErrors map[occOutcomeKey]dcpElasticsearch.VersionConflictError
	successCounts  map[occOutcomeKey]int
	errorCounts    map[occOutcomeKey]int
	wireItems      map[occOutcomeKey]string
	bulkItemCounts []int
}

func newOCCRecordingHandler() *occRecordingHandler {
	return newOCCDelegatingHandler(nil)
}

func newOCCDelegatingHandler(delegate dcpElasticsearch.SinkResponseHandler) *occRecordingHandler {
	return &occRecordingHandler{
		recordingHandler: newRecordingHandler(),
		delegate:         delegate,
		conflictCounts:   make(map[occOutcomeKey]int),
		conflictErrors:   make(map[occOutcomeKey]dcpElasticsearch.VersionConflictError),
		successCounts:    make(map[occOutcomeKey]int),
		errorCounts:      make(map[occOutcomeKey]int),
		wireItems:        make(map[occOutcomeKey]string),
	}
}

func occOutcomeKeyForAction(action *document.ESActionDocument) occOutcomeKey {
	if action == nil {
		return occOutcomeKey{}
	}
	key := occOutcomeKey{actionType: action.Type, id: string(action.ID)}
	if version, ok := action.ExternalVersion(); ok {
		key.version = version
	}
	return key
}

func (h *occRecordingHandler) OnInit(ctx *dcpElasticsearch.SinkResponseHandlerInitContext) {
	if h.delegate != nil {
		h.delegate.OnInit(ctx)
	}
	h.recordingHandler.OnInit(ctx)
}

func (h *occRecordingHandler) OnBeforeBulk(ctx *dcpElasticsearch.SinkResponseHandlerBulkContext) {
	if ctx != nil {
		h.mu.Lock()
		h.bulkItemCounts = append(h.bulkItemCounts, len(ctx.BatchItems))
		for _, item := range ctx.BatchItems {
			if item != nil && item.Action != nil {
				h.wireItems[occOutcomeKeyForAction(item.Action)] = string(item.Bytes)
			}
		}
		h.mu.Unlock()
	}
	if h.delegate != nil {
		h.delegate.OnBeforeBulk(ctx)
	}
	h.recordingHandler.OnBeforeBulk(ctx)
}

func (h *occRecordingHandler) OnAfterBulk(ctx *dcpElasticsearch.SinkResponseHandlerBulkContext) {
	if h.delegate != nil {
		h.delegate.OnAfterBulk(ctx)
	}
	h.recordingHandler.OnAfterBulk(ctx)
}

func (h *occRecordingHandler) OnSuccess(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	if ctx == nil || ctx.Action == nil {
		return
	}
	key := occOutcomeKeyForAction(ctx.Action)
	h.mu.Lock()
	h.successCounts[key]++
	h.mu.Unlock()
	if h.delegate != nil {
		h.delegate.OnSuccess(ctx)
	}
	h.recordingHandler.OnSuccess(ctx)
}

func (h *occRecordingHandler) OnError(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	if ctx == nil || ctx.Action == nil {
		return
	}
	key := occOutcomeKeyForAction(ctx.Action)
	h.mu.Lock()
	h.errorCounts[key]++
	h.mu.Unlock()
	if h.delegate != nil {
		h.delegate.OnError(ctx)
	}
	if ctx.Err != nil {
		h.recordingHandler.OnError(ctx)
	}
}

func (h *occRecordingHandler) OnConflict(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	if ctx == nil || ctx.Action == nil {
		return
	}
	var vcErr *dcpElasticsearch.VersionConflictError
	if !errors.As(ctx.Err, &vcErr) || vcErr == nil {
		return
	}
	key := occOutcomeKeyForAction(ctx.Action)
	h.mu.Lock()
	h.conflictCounts[key]++
	h.conflictErrors[key] = *vcErr
	h.mu.Unlock()
	if conflictDelegate, ok := h.delegate.(dcpElasticsearch.VersionConflictHandler); ok {
		conflictDelegate.OnConflict(ctx)
	}
}

func (h *occRecordingHandler) wireFor(actionType document.EsAction, id string, version int64) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.wireItems[occOutcomeKey{actionType: actionType, id: id, version: version}]
}

func (h *occRecordingHandler) errorFor(actionType document.EsAction, id string, version int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.errorCounts[occOutcomeKey{actionType: actionType, id: id, version: version}]
}

func (h *occRecordingHandler) bulkSizes() []int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]int(nil), h.bulkItemCounts...)
}

func (h *occRecordingHandler) conflictFor(
	actionType document.EsAction,
	id string,
	version int64,
) (dcpElasticsearch.VersionConflictError, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	key := occOutcomeKey{actionType: actionType, id: id, version: version}
	return h.conflictErrors[key], h.conflictCounts[key]
}

func (h *occRecordingHandler) successFor(actionType document.EsAction, id string, version int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.successCounts[occOutcomeKey{actionType: actionType, id: id, version: version}]
}

func (h *occRecordingHandler) successTotalFor(actionType document.EsAction, id string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	total := 0
	for key, count := range h.successCounts {
		if key.actionType == actionType && key.id == id {
			total += count
		}
	}
	return total
}

func (h *occRecordingHandler) conflictTotalFor(actionType document.EsAction, id string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	total := 0
	for key, count := range h.conflictCounts {
		if key.actionType == actionType && key.id == id {
			total += count
		}
	}
	return total
}

func (h *occRecordingHandler) errorTotal() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	total := 0
	for _, count := range h.errorCounts {
		total += count
	}
	return total
}

func occSuccessSum(
	actionType document.EsAction,
	id string,
	version int64,
	handlers ...*occRecordingHandler,
) int {
	total := 0
	for _, h := range handlers {
		total += h.successFor(actionType, id, version)
	}
	return total
}

func occConflictSum(
	actionType document.EsAction,
	id string,
	version int64,
	handlers ...*occRecordingHandler,
) int {
	total := 0
	for _, h := range handlers {
		_, count := h.conflictFor(actionType, id, version)
		total += count
	}
	return total
}

func requireOCCConflictsValid(
	t *testing.T,
	actionType document.EsAction,
	id string,
	version int64,
	wantTotal int,
	handlers ...*occRecordingHandler,
) {
	t.Helper()
	total := 0
	for i, h := range handlers {
		vcErr, count := h.conflictFor(actionType, id, version)
		total += count
		if count > 0 && (vcErr.Status != http.StatusConflict || vcErr.Type != occVersionConflictType) {
			t.Fatalf(
				"connector %d: %s conflict for %s@%d = %+v, want 409 %s",
				i, actionType, id, version, vcErr, occVersionConflictType,
			)
		}
	}
	if total != wantTotal {
		t.Fatalf(
			"%s conflicts for %s@%d across %d connectors = %d, want %d",
			actionType, id, version, len(handlers), total, wantTotal,
		)
	}
}

func requireOCCSuccess(t *testing.T, h *occRecordingHandler, actionType document.EsAction, id string, version int64, want int) {
	t.Helper()
	if got := h.successFor(actionType, id, version); got != want {
		t.Fatalf("%s success for %s@%d = %d, want %d", actionType, id, version, got, want)
	}
}

func requireNoOCCErrors(t *testing.T, handlers ...*occRecordingHandler) {
	t.Helper()
	for i, h := range handlers {
		if n := h.errorTotal(); n != 0 {
			_, errs := h.snapshot()
			t.Fatalf("connector %d recorded %d OnError callbacks: %v", i, n, errs)
		}
	}
}

func tryGetRoutedDocVersionAndSource(
	t *testing.T,
	es *client.Client,
	index, id, routing string,
) (int64, map[string]any, bool) {
	t.Helper()
	query := ""
	if routing != "" {
		query = "routing=" + url.QueryEscape(routing)
	}
	st, body := esDo(t, es, http.MethodGet, "/"+url.PathEscape(index)+"/_doc/"+url.PathEscape(id), query, "")
	switch st {
	case http.StatusNotFound:
		return 0, nil, false
	case http.StatusOK:
		var doc struct {
			Version int64          `json:"_version"`
			Source  map[string]any `json:"_source"`
		}
		if err := json.Unmarshal(body, &doc); err != nil {
			t.Fatalf("decode %s/%s: %v (%s)", index, id, err, body)
		}
		return doc.Version, doc.Source, true
	default:
		t.Fatalf("GET %s/%s routing=%q returned %d: %s", index, id, routing, st, body)
		return 0, nil, false
	}
}

func tryGetDocVersionAndSource(
	t *testing.T,
	es *client.Client,
	index, id string,
) (int64, map[string]any, bool) {
	t.Helper()
	return tryGetRoutedDocVersionAndSource(t, es, index, id, "")
}

func getDocVersionAndSource(t *testing.T, es *client.Client, index, id string) (int64, map[string]any) {
	t.Helper()
	version, source, ok := tryGetRoutedDocVersionAndSource(t, es, index, id, "")
	if !ok {
		t.Fatalf("GET %s/%s returned 404, expected existing document", index, id)
	}
	return version, source
}

// requireExternalVersionConflict sends a direct external-version PUT probe and asserts
// Elasticsearch rejects it with 409 version_conflict_engine_exception, proving a live
// document or delete tombstone at >= version exists on the target shard.
func requireExternalVersionConflict(
	t *testing.T,
	es *client.Client,
	index, id, routing string,
	version int64,
) {
	t.Helper()
	params := url.Values{}
	params.Set("version", strconv.FormatInt(version, 10))
	params.Set("version_type", "external")
	if routing != "" {
		params.Set("routing", routing)
	}
	st, body := esDo(
		t, es, http.MethodPut,
		"/"+url.PathEscape(index)+"/_doc/"+url.PathEscape(id),
		params.Encode(),
		`{"probe":true}`,
	)
	if st != http.StatusConflict {
		t.Fatalf("external version probe %s/%s@%d routing=%q returned %d, want 409: %s", index, id, version, routing, st, body)
	}
	var errResp struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &errResp); err != nil || errResp.Error.Type != occVersionConflictType {
		t.Fatalf("external version probe %s/%s@%d returned unexpected conflict payload: %s", index, id, version, body)
	}
}

func esShardForRouting(t *testing.T, es *client.Client, index, routing string) int {
	t.Helper()
	st, body := esDo(
		t, es, http.MethodGet, "/"+url.PathEscape(index)+"/_search_shards",
		"routing="+url.QueryEscape(routing), "",
	)
	if st != http.StatusOK {
		t.Fatalf("GET %s/_search_shards returned %d: %s", index, st, body)
	}
	var resp struct {
		Shards [][]struct {
			Shard int `json:"shard"`
		} `json:"shards"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode search_shards for %s: %v (%s)", index, err, body)
	}
	if len(resp.Shards) != 1 || len(resp.Shards[0]) == 0 {
		t.Fatalf("expected exactly one shard group for routing %q, got %s", routing, body)
	}
	return resp.Shards[0][0].Shard
}

func findRoutingOnDifferentShard(t *testing.T, es *client.Client, index, docID string) string {
	t.Helper()
	// Default document routing uses the document ID, so routing=docID resolves
	// the shard an unrouted write would target.
	defaultShard := esShardForRouting(t, es, index, docID)
	for i := range 100 {
		candidate := fmt.Sprintf("route-%d", i)
		if esShardForRouting(t, es, index, candidate) != defaultShard {
			return candidate
		}
	}
	t.Fatalf("failed to find routing on a shard different from %d for %s", defaultShard, docID)
	return ""
}

type occEventLog struct {
	mu           sync.Mutex
	casByPayload map[string]int64
	deleteCAS    map[string]int64
	expiredCAS   map[string]int64
}

func newOCCEventLog() *occEventLog {
	return &occEventLog{
		casByPayload: make(map[string]int64),
		deleteCAS:    make(map[string]int64),
		expiredCAS:   make(map[string]int64),
	}
}

func (l *occEventLog) observe(event couchbase.Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := string(event.Key)
	if event.IsExpired && event.Value == nil && event.Cas > 0 {
		l.expiredCAS[key] = int64(event.Cas)
	}
	if event.IsDeleted || event.IsExpired {
		l.deleteCAS[key] = int64(event.Cas)
	}
	if event.IsMutated {
		l.casByPayload[string(event.Value)] = int64(event.Cas)
	}
}

func (l *occEventLog) casForPayload(payload string) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cas, ok := l.casByPayload[payload]
	return cas, ok
}

func (l *occEventLog) deleteCASFor(key string) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cas, ok := l.deleteCAS[key]
	return cas, ok
}

func (l *occEventLog) expiredCASFor(key string) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cas, ok := l.expiredCAS[key]
	return cas, ok
}

func newExternalCASMapper(index string, events *occEventLog) dcpelasticsearch.Mapper {
	return func(event couchbase.Event) []document.ESActionDocument {
		if events != nil {
			events.observe(event)
		}
		if event.IsDeleted || event.IsExpired {
			return []document.ESActionDocument{
				document.NewDeleteActionWithIndexName(index, event.Key, nil).
					WithExternalVersionFromCAS(event.Cas),
			}
		}
		if !event.IsMutated {
			return nil
		}
		return []document.ESActionDocument{
			document.NewIndexActionWithIndexName(index, event.Key, event.Value, nil).
				WithExternalVersionFromCAS(event.Cas),
		}
	}
}

func newDualWriterMapper(index, role string, events *occEventLog) dcpelasticsearch.Mapper {
	base := newExternalCASMapper(index, events)
	return func(event couchbase.Event) []document.ESActionDocument {
		if string(event.Key) != "prod-eq-div" || !event.IsMutated {
			return base(event)
		}
		if events != nil {
			events.observe(event)
		}
		source := []byte(`{"price":100,"view":"other","attr":"enriched"}`)
		if role == "critical" {
			source = []byte(`{"price":100,"view":"critical"}`)
		}
		return []document.ESActionDocument{
			document.NewIndexActionWithIndexName(index, event.Key, source, nil).
				WithExternalVersionFromCAS(event.Cas),
		}
	}
}

func occConnectorConfig(
	env testEnv,
	group, index string,
	port int,
	ticker time.Duration,
	urls ...string,
) config.Config {
	policy := config.VersionConflictPolicyIgnoreExternal
	return baseLiveConfig(env, group, port, config.Elasticsearch{
		Urls:                   urls,
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         25,
		BatchTickerDuration:    ticker,
		ConcurrentRequest:      4,
		VersionConflictPolicy:  &policy,
		CollectionIndexMapping: map[string]string{"_default": index},
	})
}

type occBulkGate struct {
	released chan struct{}
	once     sync.Once
}

func (g *occBulkGate) releaseGate() {
	g.once.Do(func() { close(g.released) })
}

type occBulkProxy struct {
	server     *httptest.Server
	proxy      *httputil.ReverseProxy
	mu         sync.Mutex
	gates      map[string]*occBulkGate
	activeHeld map[string]int
	canceled   map[string]int
}

func newOCCBulkProxy(t *testing.T, targetURL string) *occBulkProxy {
	t.Helper()
	target, err := url.Parse(targetURL)
	if err != nil {
		t.Fatalf("parse ES URL %q: %v", targetURL, err)
	}
	p := &occBulkProxy{
		proxy:      httputil.NewSingleHostReverseProxy(target),
		gates:      make(map[string]*occBulkGate),
		activeHeld: make(map[string]int),
		canceled:   make(map[string]int),
	}
	p.server = httptest.NewServer(http.HandlerFunc(p.serveHTTP))
	// Close the listener even if connector Build() fails before later cleanups register.
	t.Cleanup(p.Close)
	return p
}

func (p *occBulkProxy) URL() string {
	return p.server.URL
}

func (p *occBulkProxy) Hold(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if previous, ok := p.gates[key]; ok {
		previous.releaseGate()
	}
	p.gates[key] = &occBulkGate{released: make(chan struct{})}
	p.activeHeld[key] = 0
	p.canceled[key] = 0
}

func (p *occBulkProxy) Release(key string) {
	p.mu.Lock()
	gate := p.gates[key]
	delete(p.gates, key)
	p.mu.Unlock()
	if gate != nil {
		gate.releaseGate()
	}
}

func (p *occBulkProxy) ReleaseAll() {
	p.mu.Lock()
	gates := make([]*occBulkGate, 0, len(p.gates))
	for key, gate := range p.gates {
		gates = append(gates, gate)
		delete(p.gates, key)
	}
	p.mu.Unlock()
	for _, gate := range gates {
		gate.releaseGate()
	}
}

func (p *occBulkProxy) activeHeldCount(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.activeHeld[key]
}

func (p *occBulkProxy) canceledCount(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.canceled[key]
}

func (p *occBulkProxy) Close() {
	p.ReleaseAll()
	p.server.Close()
}

func (p *occBulkProxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/_bulk" {
		p.proxy.ServeHTTP(w, r)
		return
	}
	body, err := readAndCloseBody(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	if key, gate := p.gateForBody(body); gate != nil {
		select {
		case <-gate.released:
			p.mu.Lock()
			p.activeHeld[key]--
			p.mu.Unlock()
		case <-r.Context().Done():
			p.mu.Lock()
			p.activeHeld[key]--
			p.canceled[key]++
			p.mu.Unlock()
			return
		}
	}
	p.proxy.ServeHTTP(w, r)
}

func (p *occBulkProxy) gateForBody(body []byte) (string, *occBulkGate) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for key, gate := range p.gates {
		if bytes.Contains(body, []byte(key)) {
			p.activeHeld[key]++
			return key, gate
		}
	}
	return "", nil
}

func TestElasticsearch_OCC_DualWriterOrdering(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const (
		idx        = "test-occ-dual-writer"
		critGroup  = "grp-occ-dual-crit"
		otherGroup = "grp-occ-dual-other"
	)
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0,"index.gc_deletes":"5m"}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	proxy := newOCCBulkProxy(t, env.esURL)
	events := newOCCEventLog()
	critHandler := newOCCRecordingHandler()
	otherHandler := newOCCRecordingHandler()
	crit := startConnector(t, dcpelasticsearch.NewConnectorBuilder(
		occConnectorConfig(env, critGroup, idx, 0, 50*time.Millisecond),
	).SetMapper(newDualWriterMapper(idx, "critical", events)).SetSinkResponseHandler(critHandler))
	otherPort := pickFreePort(t)
	otherCfg := occConnectorConfig(env, otherGroup, idx, otherPort, 50*time.Millisecond, proxy.URL())
	readTimeout := 60 * time.Second
	otherCfg.Elasticsearch.ReadTimeout = &readTimeout
	other := startConnector(t, dcpelasticsearch.NewConnectorBuilder(otherCfg).
		SetMapper(newDualWriterMapper(idx, "other", events)).
		SetSinkResponseHandler(otherHandler))
	// Registered after startConnector so LIFO cleanup unblocks held requests before connector drain.
	t.Cleanup(proxy.ReleaseAll)

	cb := newCBAgent(t, env, "live-test")

	t.Run("equal_cas_divergent_snapshot", func(t *testing.T) {
		const id = "prod-eq-div"
		payload := `{"stage":"eq-div"}`
		proxy.Hold(id)
		t.Cleanup(func() { proxy.Release(id) })

		cb.upsert(t, "_default", "_default", id, []byte(payload), 0)
		var cas int64
		waitFor(t, 20*time.Second, "critical wins equal-CAS while proxy holds other", func() bool {
			requireNotPanicked(t, crit)
			requireNotPanicked(t, other)
			observed, ok := events.casForPayload(payload)
			if !ok {
				return false
			}
			cas = observed
			return proxy.activeHeldCount(id) > 0 && critHandler.successFor(document.Index, id, cas) == 1
		})
		if n := proxy.canceledCount(id); n != 0 {
			t.Fatalf("held equal-CAS request timed out/canceled %d times before release", n)
		}
		proxy.Release(id)

		waitFor(t, 30*time.Second, "other equal-CAS divergent write conflicts", func() bool {
			requireNotPanicked(t, crit)
			requireNotPanicked(t, other)
			_, count := otherHandler.conflictFor(document.Index, id, cas)
			return count == 1
		})
		requireOCCConflictsValid(t, document.Index, id, cas, 1, otherHandler)
		requireOCCSuccess(t, critHandler, document.Index, id, cas, 1)
		if conflicts := occConflictSum(document.Index, id, cas, critHandler); conflicts != 0 {
			t.Fatalf("critical recorded %d unexpected conflicts for %s", conflicts, id)
		}
		requireNoOCCErrors(t, critHandler, otherHandler)

		version, source := getDocVersionAndSource(t, es, idx, id)
		if version != cas || source["view"] != "critical" {
			t.Fatalf("arrival-order winner changed: version=%d want %d source=%+v", version, cas, source)
		}
		if _, hasAttr := source["attr"]; hasAttr {
			t.Fatalf("partial other snapshot leaked into winner: %+v", source)
		}
	})

	t.Run("recreate_survives_delayed_delete", func(t *testing.T) {
		const id = "prod-recreate"

		// Step 1: Settle baseline C1 across both connectors before holding C2 so we have
		// HTTP-level proof that other actually received and attempted the C2 delete.
		c1Payload := `{"state":"one"}`
		cb.upsert(t, "_default", "_default", id, []byte(c1Payload), 0)
		var c1CAS int64
		waitFor(t, 30*time.Second, "baseline C1 settled by both connectors", func() bool {
			requireNotPanicked(t, crit)
			requireNotPanicked(t, other)
			observed, ok := events.casForPayload(c1Payload)
			if !ok {
				return false
			}
			c1CAS = observed
			return occSuccessSum(document.Index, id, c1CAS, critHandler, otherHandler) == 1 &&
				occConflictSum(document.Index, id, c1CAS, critHandler, otherHandler) == 1
		})
		requireOCCConflictsValid(t, document.Index, id, c1CAS, 1, critHandler, otherHandler)

		// Step 2: Hold other's C2 delete at the proxy while critical deletes the document.
		proxy.Hold(id)
		t.Cleanup(func() { proxy.Release(id) })

		cb.remove(t, "_default", "_default", id)
		var c2CAS int64
		waitFor(t, 20*time.Second, "critical C2 delete applied and other C2 held in flight", func() bool {
			requireNotPanicked(t, crit)
			requireNotPanicked(t, other)
			observed, ok := events.deleteCASFor(id)
			if !ok || observed <= c1CAS {
				return false
			}
			c2CAS = observed
			return critHandler.successFor(document.Delete, id, c2CAS) == 1 && proxy.activeHeldCount(id) > 0
		})
		if st, _ := esGetDoc(t, es, idx, id, ""); st != http.StatusNotFound {
			t.Fatalf("expected 404 after critical C2 delete, got status %d", st)
		}

		// Step 3: Recreate the document at C3 > C2 before releasing other's delayed C2 delete.
		c3Payload := `{"state":"recreated"}`
		cb.upsert(t, "_default", "_default", id, []byte(c3Payload), 0)
		var c3CAS int64
		waitFor(t, 20*time.Second, "critical C3 recreate applied", func() bool {
			requireNotPanicked(t, crit)
			requireNotPanicked(t, other)
			observed, ok := events.casForPayload(c3Payload)
			if !ok || observed <= c2CAS {
				return false
			}
			c3CAS = observed
			return critHandler.successFor(document.Index, id, c3CAS) == 1
		})
		if n := proxy.canceledCount(id); n != 0 {
			t.Fatalf("held C2 delete request timed out/canceled %d times before release", n)
		}

		proxy.Release(id)

		waitFor(t, 30*time.Second, "other conflicts on delayed C2 delete and C3 index", func() bool {
			requireNotPanicked(t, crit)
			requireNotPanicked(t, other)
			_, deleteC2 := otherHandler.conflictFor(document.Delete, id, c2CAS)
			_, indexC3 := otherHandler.conflictFor(document.Index, id, c3CAS)
			return deleteC2 == 1 && indexC3 == 1
		})
		requireOCCConflictsValid(t, document.Delete, id, c2CAS, 1, otherHandler)
		requireOCCConflictsValid(t, document.Index, id, c3CAS, 1, otherHandler)
		requireNoOCCErrors(t, critHandler, otherHandler)

		version, source := getDocVersionAndSource(t, es, idx, id)
		if version != c3CAS || source["state"] != "recreated" {
			t.Fatalf("recreated document overwritten or deleted: version=%d want %d source=%+v", version, c3CAS, source)
		}

		metricsText := scrapeMetrics(t, otherPort)
		for _, actionType := range []string{`action_type="index"`, `action_type="delete"`} {
			if v, ok := metricValue(
				metricsText,
				"cbgo_elasticsearch_connector_action_conflict_ignored_total",
				actionType,
				`index_name="`+idx+`"`,
			); !ok || v < 1 {
				t.Fatalf("missing %s conflict_ignored_total in /metrics:\n%s", actionType, metricsText)
			}
			if v, hasErr := metricValue(
				metricsText,
				"cbgo_elasticsearch_connector_action_total_current",
				actionType,
				`index_name="`+idx+`"`,
				`result="error"`,
			); hasErr && v != 0 {
				t.Fatalf("ignored conflicts must not increment %s action_total_current{result=\"error\"}:\n%s", actionType, metricsText)
			}
		}
	})
}

func TestElasticsearch_OCC_DeleteVersionAndRouting(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	t.Run("missing_external_delete_creates_tombstone", func(t *testing.T) {
		const idx = "test-occ-delete-tombstone"
		esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0,"index.gc_deletes":"5m"}}`)
		t.Cleanup(func() { esDeleteIndex(t, es, idx) })
		cbFlushBucket(t, env, "live-test")
		cbFlushBucket(t, env, "checkpoint")

		recorder := newOCCRecordingHandler()
		targetID := []byte("never-existed")
		mapper := func(event couchbase.Event) []document.ESActionDocument {
			if !event.IsMutated {
				return nil
			}
			switch string(event.Key) {
			case "trigger-missing-del", "trigger-delete-conflict":
				return []document.ESActionDocument{
					document.NewDeleteActionWithIndexName(idx, targetID, nil).WithExternalVersion(500),
				}
			case "trigger-stale-index":
				return []document.ESActionDocument{
					document.NewIndexActionWithIndexName(idx, targetID, []byte(`{"stale":true}`), nil).
						WithExternalVersion(499),
				}
			case "trigger-fresh-index":
				return []document.ESActionDocument{
					document.NewIndexActionWithIndexName(idx, targetID, []byte(`{"fresh":true}`), nil).
						WithExternalVersion(501),
				}
			default:
				return nil
			}
		}
		rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(
			occConnectorConfig(env, "grp-occ-delete-tombstone", idx, 0, 50*time.Millisecond),
		).SetMapper(mapper).SetSinkResponseHandler(recorder))
		cb := newCBAgent(t, env, "live-test")

		cb.upsert(t, "_default", "_default", "trigger-missing-del", []byte(`{"trigger":1}`), 0)
		waitFor(t, 30*time.Second, "missing external delete succeeds as 404 not_found", func() bool {
			requireNotPanicked(t, rc)
			return recorder.successFor(document.Delete, string(targetID), 500) == 1
		})
		if st, _ := esGetDoc(t, es, idx, string(targetID), ""); st != http.StatusNotFound {
			t.Fatalf("expected %s to remain absent (404) after missing delete, got status %d", targetID, st)
		}
		requireExternalVersionConflict(t, es, idx, string(targetID), "", 500)

		cb.upsert(t, "_default", "_default", "trigger-delete-conflict", []byte(`{"trigger":2}`), 0)
		waitFor(t, 30*time.Second, "equal external delete conflicts with tombstone", func() bool {
			requireNotPanicked(t, rc)
			_, count := recorder.conflictFor(document.Delete, string(targetID), 500)
			return count == 1
		})
		requireOCCConflictsValid(t, document.Delete, string(targetID), 500, 1, recorder)

		cb.upsert(t, "_default", "_default", "trigger-stale-index", []byte(`{"trigger":3}`), 0)
		waitFor(t, 30*time.Second, "stale external index conflicts with tombstone", func() bool {
			requireNotPanicked(t, rc)
			_, count := recorder.conflictFor(document.Index, string(targetID), 499)
			return count == 1
		})
		requireOCCConflictsValid(t, document.Index, string(targetID), 499, 1, recorder)

		cb.upsert(t, "_default", "_default", "trigger-fresh-index", []byte(`{"trigger":4}`), 0)
		waitFor(t, 30*time.Second, "newer external index succeeds", func() bool {
			requireNotPanicked(t, rc)
			return recorder.successFor(document.Index, string(targetID), 501) == 1
		})
		requireNoOCCErrors(t, recorder)

		version, source := getDocVersionAndSource(t, es, idx, string(targetID))
		if version != 501 || source["fresh"] != true {
			t.Fatalf("%s version/source mismatch: version=%d source=%+v", targetID, version, source)
		}
	})

	t.Run("routed_ttl_expiry", func(t *testing.T) {
		const (
			idx       = "test-occ-routed-expiry"
			routedKey = "exp-routed"
		)
		esCreateIndex(
			t, es, idx,
			`{"settings":{"number_of_shards":2,"number_of_replicas":0,"index.gc_deletes":"5m"}}`,
		)
		t.Cleanup(func() { esDeleteIndex(t, es, idx) })
		cbFlushBucket(t, env, "live-test")
		cbFlushBucket(t, env, "checkpoint")

		// Pick a routing value that resolves to a shard different from routedKey's
		// unrouted default shard so an unrouted expiry delete would miss the document.
		routeA := findRoutingOnDifferentShard(t, es, idx, routedKey)

		events := newOCCEventLog()
		recorder := newOCCRecordingHandler()
		mapper := func(event couchbase.Event) []document.ESActionDocument {
			if string(event.Key) != routedKey {
				return nil
			}
			events.observe(event)
			routing := routeA
			if event.IsDeleted || event.IsExpired {
				// Expiry events carry nil Value, so routing must be derived from Key.
				return []document.ESActionDocument{
					document.NewDeleteActionWithIndexName(idx, event.Key, &routing).
						WithExternalVersionFromCAS(event.Cas),
				}
			}
			if !event.IsMutated {
				return nil
			}
			return []document.ESActionDocument{
				document.NewIndexActionWithIndexName(idx, event.Key, event.Value, &routing).
					WithExternalVersionFromCAS(event.Cas),
			}
		}
		rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(
			occConnectorConfig(env, "grp-occ-routed-expiry", idx, 0, 50*time.Millisecond),
		).SetMapper(mapper).SetSinkResponseHandler(recorder))
		cb := newCBAgent(t, env, "live-test")

		// Warm up the stream and ensure the document exists on routeA's shard with no TTL race.
		const warmupPayload = `{"phase":"warmup"}`
		cb.upsert(t, "_default", "_default", routedKey, []byte(warmupPayload), 0)
		var warmupCAS int64
		waitFor(t, 30*time.Second, "routed warmup document indexed", func() bool {
			requireNotPanicked(t, rc)
			cas, ok := events.casForPayload(warmupPayload)
			if !ok {
				return false
			}
			warmupCAS = cas
			version, source, found := tryGetRoutedDocVersionAndSource(t, es, idx, routedKey, routeA)
			return found && version == warmupCAS && source["phase"] == "warmup"
		})
		if st, _ := esGetDoc(t, es, idx, routedKey, ""); st != http.StatusNotFound {
			t.Fatalf("expected routed document to be absent on default shard, got status %d", st)
		}

		// Apply a 5s TTL mutation, let it expire in Couchbase, and verify the DCP expiry
		// event deletes the document from routeA's shard with a tombstone at >= expiredCAS.
		const ttlSec = 5
		expiryAt := time.Now().Add(time.Duration(ttlSec)*time.Second + 500*time.Millisecond)
		cb.upsert(t, "_default", "_default", routedKey, []byte(`{"phase":"ttl"}`), ttlSec)
		if wait := time.Until(expiryAt); wait > 0 {
			time.Sleep(wait)
		}

		var expiredCAS int64
		waitFor(t, 30*time.Second, "routed TTL expiry deletes document at expiredCAS", func() bool {
			requireNotPanicked(t, rc)
			cb.touchLazyExpiry("_default", "_default", routedKey)
			cas, ok := events.expiredCASFor(routedKey)
			if !ok || cas <= warmupCAS {
				return false
			}
			expiredCAS = cas
			return recorder.successFor(document.Delete, routedKey, expiredCAS) == 1
		})
		if st, _ := esGetDoc(t, es, idx, routedKey, routeA); st != http.StatusNotFound {
			t.Fatalf("routed document still present on routeA shard after expiry: status=%d", st)
		}
		requireExternalVersionConflict(t, es, idx, routedKey, routeA, expiredCAS)
		requireNoOCCErrors(t, recorder)
	})
}

// TestHelper_OCCUncheckpointedCrash runs a connector in an isolated subprocess
// so the parent can SIGKILL it after an ES commit but before any checkpoint save.
func TestHelper_OCCUncheckpointedCrash(t *testing.T) {
	if os.Getenv("GO_DCP_ES_OCC_REPLAY_HELPER") != "1" {
		t.Skip("helper subprocess invoked by TestElasticsearch_OCC_CommittedBeforeCheckpointReplay")
	}
	idx := os.Getenv("GO_DCP_ES_OCC_REPLAY_INDEX")
	group := os.Getenv("GO_DCP_ES_OCC_REPLAY_GROUP")
	if idx == "" || group == "" {
		t.Fatalf("missing GO_DCP_ES_OCC_REPLAY_INDEX=%q or GO_DCP_ES_OCC_REPLAY_GROUP=%q", idx, group)
	}
	env := loadTestEnv(t)
	cfg := occConnectorConfig(env, group, idx, 0, 50*time.Millisecond)
	cfg.Dcp.Checkpoint.Type = "auto"
	cfg.Dcp.Checkpoint.Interval = time.Hour
	conn, err := dcpelasticsearch.NewConnectorBuilder(cfg).
		SetMapper(newExternalCASMapper(idx, nil)).
		Build()
	if err != nil {
		t.Fatalf("build replay subprocess connector: %v", err)
	}
	defer conn.Close()
	conn.Start()
}

func TestElasticsearch_OCC_CommittedBeforeCheckpointReplay(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const (
		idx     = "test-occ-replay"
		group   = "grp-occ-replay"
		prodKey = "replay-prod"
	)
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0,"index.gc_deletes":"5m"}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")
	cb := newCBAgent(t, env, "live-test")

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmdCtx, cmdCancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cmdCancel()

	cmd := exec.CommandContext(cmdCtx, exe, "-test.run=^TestHelper_OCCUncheckpointedCrash$", "-test.v")
	var subprocessOutput bytes.Buffer
	cmd.Stdout = &subprocessOutput
	cmd.Stderr = &subprocessOutput
	cmd.Env = append(
		os.Environ(),
		"GO_DCP_ES_OCC_REPLAY_HELPER=1",
		"GO_DCP_ES_OCC_REPLAY_INDEX="+idx,
		"GO_DCP_ES_OCC_REPLAY_GROUP="+group,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start replay subprocess: %v", err)
	}

	exitCh := make(chan error, 1)
	go func() {
		exitCh <- cmd.Wait()
	}()
	waited := false
	t.Cleanup(func() {
		if !waited && cmd.Process != nil {
			_ = cmd.Process.Kill()
			<-exitCh
			waited = true
		}
		if t.Failed() {
			t.Logf("replay subprocess output:\n%s", subprocessOutput.String())
		}
	})

	cb.upsert(t, "_default", "_default", prodKey, []byte(`{"step":1}`), 0)
	var cas1 int64
	waitFor(t, 30*time.Second, "subprocess commits replay-prod step 1 to ES", func() bool {
		select {
		case exitErr := <-exitCh:
			waited = true
			t.Fatalf("replay subprocess exited before planned crash: %v\noutput:\n%s", exitErr, subprocessOutput.String())
		default:
		}
		version, source, ok := tryGetDocVersionAndSource(t, es, idx, prodKey)
		if !ok || version <= 0 || source["step"] != float64(1) {
			return false
		}
		cas1 = version
		return true
	})

	// SIGKILL without graceful Close so the checkpoint offset stays unpersisted.
	killErr := cmd.Process.Kill()
	waitErr := <-exitCh
	waited = true
	if killErr != nil {
		t.Fatalf("SIGKILL replay subprocess: %v (waitErr=%v)\noutput:\n%s", killErr, waitErr, subprocessOutput.String())
	}
	if cmdCtx.Err() != nil {
		t.Fatalf("replay subprocess context expired during crash setup: %v", cmdCtx.Err())
	}
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("expected *exec.ExitError from SIGKILL, got %v\noutput:\n%s", waitErr, subprocessOutput.String())
	}
	if ws, ok := exitErr.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL termination, got status=%v err=%v", exitErr.Sys(), waitErr)
	}

	replayEvents := newOCCEventLog()
	recorder2 := newOCCRecordingHandler()
	cfg2 := occConnectorConfig(env, group, idx, 0, 50*time.Millisecond)
	cfg2.Dcp.Checkpoint.Type = "auto"
	rc2 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg2).
		SetMapper(newExternalCASMapper(idx, replayEvents)).
		SetSinkResponseHandler(recorder2))

	waitFor(t, 30*time.Second, "connector 2 replays uncheckpointed CAS and conflicts", func() bool {
		requireNotPanicked(t, rc2)
		_, count := recorder2.conflictFor(document.Index, prodKey, cas1)
		return count >= 1
	})
	if replayedCAS, ok := replayEvents.casForPayload(`{"step":1}`); !ok || replayedCAS != cas1 {
		t.Fatalf("stored ES _version %d did not match replayed Couchbase CAS (%d, ok=%v)", cas1, replayedCAS, ok)
	}
	replayConflict, replayCount := recorder2.conflictFor(document.Index, prodKey, cas1)
	if replayConflict.Status != http.StatusConflict || replayConflict.Type != occVersionConflictType {
		t.Fatalf(
			"connector 2 replay conflict = %+v (count=%d), want 409 %s",
			replayConflict, replayCount, occVersionConflictType,
		)
	}
	requireNoOCCErrors(t, recorder2)

	cb.upsert(t, "_default", "_default", prodKey, []byte(`{"step":2}`), 0)
	waitFor(t, 30*time.Second, "connector 2 indexes replay-prod step 2", func() bool {
		requireNotPanicked(t, rc2)
		version, source, ok := tryGetDocVersionAndSource(t, es, idx, prodKey)
		if !ok || version <= cas1 || source["step"] != float64(2) {
			return false
		}
		return recorder2.successFor(document.Index, prodKey, version) >= 1
	})
	requireNoOCCErrors(t, recorder2)
}

func TestElasticsearch_ExternalGTE(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)
	const index, id = "test-occ-gte", "shared"
	esCreateIndex(t, es, index, `{"settings":{"number_of_shards":1,"number_of_replicas":0,"index.gc_deletes":"5m"}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, index) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")
	cb := newCBAgent(t, env, "live-test")

	// Distinct DCP keys drive writes to the same ES document with controlled versions.
	steps := []struct {
		key      string
		action   document.ESActionDocument
		version  int64
		value    string
		conflict bool
	}{
		{
			key:     "seed",
			action:  document.NewIndexAction([]byte(id), []byte(`{"value":"A"}`), nil).WithExternalVersion(100),
			version: 100,
			value:   "A",
		},
		{
			key:      "strict",
			action:   document.NewIndexAction([]byte(id), []byte(`{"value":"B"}`), nil).WithExternalVersion(100),
			version:  100,
			value:    "A",
			conflict: true,
		},
		{
			key:     "equal",
			action:  document.NewIndexAction([]byte(id), []byte(`{"value":"B"}`), nil).WithExternalGTEVersionFromCAS(100),
			version: 100,
			value:   "B",
		},
		{
			key:      "stale",
			action:   document.NewIndexAction([]byte(id), []byte(`{"value":"C"}`), nil).WithExternalGTEVersion(99),
			version:  100,
			value:    "B",
			conflict: true,
		},
		{
			key:     "delete",
			action:  document.NewDeleteAction([]byte(id), nil).WithExternalGTEVersion(100),
			version: 0,
		},
		{
			key:     "delete_replay",
			action:  document.NewDeleteAction([]byte(id), nil).WithExternalGTEVersion(100),
			version: 0,
		},
		{
			key:      "tombstone_stale",
			action:   document.NewIndexAction([]byte(id), []byte(`{"value":"X"}`), nil).WithExternalGTEVersion(99),
			version:  0,
			conflict: true,
		},
		{
			key:     "restore",
			action:  document.NewIndexAction([]byte(id), []byte(`{"value":"C"}`), nil).WithExternalGTEVersion(100),
			version: 100,
			value:   "C",
		},
	}

	actionsByKey := make(map[string]document.ESActionDocument, len(steps))
	for _, s := range steps {
		actionsByKey[s.key] = s.action
	}
	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated {
			return nil
		}
		action, ok := actionsByKey[string(event.Key)]
		if !ok {
			return nil
		}
		return []document.ESActionDocument{action}
	}

	h := newOCCRecordingHandler()
	cfg := occConnectorConfig(env, "grp-occ-gte", index, 0, 50*time.Millisecond)
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).SetMapper(mapper).SetSinkResponseHandler(h))

	for _, step := range steps {
		count, otherCount := h.successTotalFor, h.conflictTotalFor
		if step.conflict {
			count, otherCount = h.conflictTotalFor, h.successTotalFor
		}
		before := count(step.action.Type, id)
		otherBefore := otherCount(step.action.Type, id)
		cb.upsert(t, "_default", "_default", step.key, []byte(`{}`), 0)
		waitFor(t, 30*time.Second, step.key, func() bool {
			requireNotPanicked(t, rc)
			requireNoOCCErrors(t, h)
			return count(step.action.Type, id) == before+1
		})
		if got := otherCount(step.action.Type, id); got != otherBefore {
			t.Fatalf("%s: unexpected opposite outcome count = %d, want %d", step.key, got, otherBefore)
		}
		if step.version == 0 {
			if status, _ := esGetDoc(t, es, index, id, ""); status != http.StatusNotFound {
				t.Fatalf("%s: got %d, want 404", step.key, status)
			}
			if step.key == "delete_replay" {
				requireExternalVersionConflict(t, es, index, id, "", 100)
			}
			continue
		}
		version, source := getDocVersionAndSource(t, es, index, id)
		if version != step.version || source["value"] != step.value {
			t.Fatalf("%s: got %d/%v, want %d/%s", step.key, version, source, step.version, step.value)
		}
	}
}

func requireRejectEntry(
	t *testing.T,
	rejects []dcpElasticsearch.RejectionLog,
	wantIndex, wantDocID, wantAction, wantSourceSubstr, wantErrSubstr string,
) {
	t.Helper()
	for _, r := range rejects {
		if !strings.Contains(r.Source, wantSourceSubstr) {
			continue
		}
		if r.Index != wantIndex || string(r.DocumentID) != wantDocID || r.Action != wantAction {
			t.Fatalf(
				"rejection log metadata mismatch for %q: got index=%q id=%q action=%q, want index=%q id=%q action=%q",
				wantSourceSubstr, r.Index, string(r.DocumentID), r.Action, wantIndex, wantDocID, wantAction,
			)
		}
		if r.Source == "" || !strings.Contains(r.Error, wantErrSubstr) {
			t.Fatalf(
				"rejection log payload mismatch for %q: source=%q error=%q (want error containing %q)",
				wantSourceSubstr, r.Source, r.Error, wantErrSubstr,
			)
		}
		return
	}
	t.Fatalf("missing rejection log with source containing %q in %+v", wantSourceSubstr, rejects)
}

func TestElasticsearch_OCC_StrictPolicyAndRejectionLog(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const (
		idx       = "test-occ-strict-rejects"
		rejectIdx = "test-occ-cbes-rejects"
	)
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0,"index.gc_deletes":"5m"}}`)
	esDeleteIndex(t, es, rejectIdx)
	t.Cleanup(func() {
		esDeleteIndex(t, es, idx)
		esDeleteIndex(t, es, rejectIdx)
	})
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	// Pre-seed documents so any locally invalid or stale write that accidentally
	// downgraded to an unconditional write would overwrite stored state in ES.
	for _, seed := range []struct {
		id      string
		version int64
		body    string
	}{
		{id: "target-seed", version: 50, body: `{"protected":true}`},
		{id: "conflict-seed", version: 60, body: `{"winner":"v60"}`},
		{id: "conflict-seed-2", version: 60, body: `{"winner":"v60-2"}`},
	} {
		query := fmt.Sprintf("version=%d&version_type=external&refresh=true", seed.version)
		if st, resp := esDo(t, es, http.MethodPut, "/"+idx+"/_doc/"+seed.id, query, seed.body); st != http.StatusCreated && st != http.StatusOK {
			t.Fatalf("seed %s@%d failed (%d): %s", seed.id, seed.version, st, resp)
		}
	}

	apiPort := pickFreePort(t)
	cfg := baseLiveConfig(env, "grp-occ-strict-rejects", apiPort, config.Elasticsearch{
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         25,
		BatchTickerDuration:    50 * time.Millisecond,
		ConcurrentRequest:      4,
		CollectionIndexMapping: map[string]string{"_default": idx},
		RejectionLog: config.RejectionLog{
			Index:         rejectIdx,
			IncludeSource: true,
		},
	})

	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated || string(event.Key) != "mixed-batch" {
			return nil
		}
		// Distinct ES _ids stay in a single bulk flush, exercising local-invalid +
		// ignored-409 + strict-409 + valid-write position remapping against ES filter_path
		// and real RejectionLogSinkResponseHandler persistence.
		return []document.ESActionDocument{
			document.NewIndexActionWithIndexName(idx, []byte("target-seed"), []byte(`{"bad":"mixed-cas0"}`), nil).
				WithExternalVersionFromCAS(0),
			document.NewIndexActionWithIndexName(idx, []byte("conflict-seed"), []byte(`{"attempt":"mixed-ignore"}`), nil).
				WithExternalVersion(45).
				WithConflictPolicy(document.ConflictPolicyIgnore),
			document.NewIndexActionWithIndexName(idx, []byte("conflict-seed-2"), []byte(`{"attempt":"mixed-strict-gte"}`), nil).
				WithExternalGTEVersion(55),
			document.NewIndexActionWithIndexName(idx, []byte("healthy-mixed"), []byte(`{"ok":true,"batch":"mixed"}`), nil).
				WithExternalVersion(201),
		}
	}

	recorder := newOCCDelegatingHandler(dcpElasticsearch.NewRejectionLogSinkResponseHandler())
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
		SetMapper(mapper).
		SetSinkResponseHandler(recorder))
	cb := newCBAgent(t, env, "live-test")

	cb.upsert(t, "_default", "_default", "mixed-batch", []byte(`{}`), 0)
	waitFor(t, 30*time.Second, "mixed-batch outcomes finalized", func() bool {
		requireNotPanicked(t, rc)
		version, source, found := tryGetDocVersionAndSource(t, es, idx, "healthy-mixed")
		if !found || version != 201 || source["ok"] != true || source["batch"] != "mixed" {
			return false
		}
		m, err := tryScrapeMetrics(apiPort)
		if err != nil {
			return false
		}
		ignored, hasIgnored := metricValue(
			m,
			"cbgo_elasticsearch_connector_action_conflict_ignored_total",
			`action_type="index"`,
			`index_name="`+idx+`"`,
		)
		if !hasIgnored || int(ignored) != 1 {
			return false
		}
		errCount, hasErr := metricValue(
			m,
			"cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`,
			`index_name="`+idx+`"`,
			`result="error"`,
		)
		if !hasErr || int(errCount) != 2 {
			return false
		}
		return len(esSearchRejects(t, es, rejectIdx)) == 2
	})

	// Drain connector before checking negative rejection assertions so no late write can slip past.
	rc.stop(t)

	// Verify exact per-action callback attribution and one logical batch with three encoded actions.
	// OnBeforeBulk observes all mapped actions, including the locally invalid target-seed CAS=0; its
	// empty Bytes mark it as excluded from the outgoing _bulk payload.
	requireOCCSuccess(t, recorder, document.Index, "healthy-mixed", 201, 1)
	requireOCCConflictsValid(t, document.Index, "conflict-seed", 45, 1, recorder)
	if got := recorder.errorFor(document.Index, "target-seed", 0); got != 1 {
		t.Fatalf("expected 1 local OnError for target-seed, got %d", got)
	}
	if got := recorder.errorFor(document.Index, "conflict-seed-2", 55); got != 1 {
		t.Fatalf("expected 1 strict OnError for conflict-seed-2@55, got %d", got)
	}
	if sizes := recorder.bulkSizes(); len(sizes) != 1 || sizes[0] != 4 {
		t.Fatalf("expected 4 mapped actions in 1 logical batch, got sizes=%v", sizes)
	}
	if got := recorder.wireFor(document.Index, "target-seed", 0); got != "" {
		t.Fatalf("locally invalid target-seed must not be serialized, got %q", got)
	}
	for _, tc := range []struct {
		id      string
		version int64
	}{
		{id: "conflict-seed", version: 45},
		{id: "conflict-seed-2", version: 55},
		{id: "healthy-mixed", version: 201},
	} {
		if got := recorder.wireFor(document.Index, tc.id, tc.version); got == "" {
			t.Fatalf("expected encoded bulk bytes for %s@%d", tc.id, tc.version)
		}
	}

	rejects := esSearchRejects(t, es, rejectIdx)
	if len(rejects) != 2 {
		t.Fatalf("expected exactly 2 rejection log entries, got %d: %+v", len(rejects), rejects)
	}
	for _, r := range rejects {
		if strings.Contains(r.Source, "mixed-ignore") {
			t.Fatalf("ignored conflict leaked into rejection log: %+v", r)
		}
	}
	requireRejectEntry(t, rejects, idx, "target-seed", string(document.Index), `"mixed-cas0"`, document.ErrCASVersionOverflow.Error())
	requireRejectEntry(t, rejects, idx, "conflict-seed-2", string(document.Index), `"mixed-strict-gte"`, occVersionConflictType)

	if version, source := getDocVersionAndSource(t, es, idx, "target-seed"); version != 50 || source["protected"] != true {
		t.Fatalf("target-seed mutated after mixed-batch: version=%d source=%+v", version, source)
	}
	if version, source := getDocVersionAndSource(t, es, idx, "conflict-seed"); version != 60 || source["winner"] != "v60" {
		t.Fatalf("conflict-seed mutated after mixed-batch: version=%d source=%+v", version, source)
	}
	if version, source := getDocVersionAndSource(t, es, idx, "conflict-seed-2"); version != 60 || source["winner"] != "v60-2" {
		t.Fatalf("conflict-seed-2 mutated after mixed-batch: version=%d source=%+v", version, source)
	}
}
