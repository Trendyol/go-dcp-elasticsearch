package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/config"
	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/couchbase/gocbcore/v10"
)

type testEnv struct {
	esURL           string
	esUser          string
	esPass          string
	cbHost          string
	cbUser          string
	cbPass          string
	expectedESMajor int
}

func loadTestEnv(t *testing.T) testEnv {
	t.Helper()
	envOr := func(k, def string) string {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
		return def
	}
	var major int
	if raw := strings.TrimSpace(os.Getenv("EXPECTED_ES_MAJOR")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("invalid EXPECTED_ES_MAJOR=%q: %v", raw, err)
		}
		major = v
	}
	return testEnv{
		esURL:           strings.TrimRight(envOr("ES_URL", "http://localhost:9200"), "/"),
		esUser:          envOr("ES_USERNAME", "elastic"),
		esPass:          envOr("ES_PASSWORD", "elasticpass"),
		cbHost:          envOr("CB_HOST", "localhost:8091"),
		cbUser:          envOr("CB_USERNAME", "user"),
		cbPass:          envOr("CB_PASSWORD", "123456"),
		expectedESMajor: major,
	}
}

func newAdminESClient(t *testing.T, env testEnv) *client.Client {
	t.Helper()
	c, err := client.NewClient(client.Config{
		Addresses: []string{env.esURL},
		Username:  env.esUser,
		Password:  env.esPass,
	})
	if err != nil {
		t.Fatalf("create admin ES client: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func esDo(t *testing.T, es *client.Client, method, path, query, body string) (int, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var r io.Reader
	var ct string
	if body != "" {
		r = strings.NewReader(body)
		ct = "application/json"
	}
	resp, err := es.Do(ctx, method, path, query, r, ct)
	if err != nil {
		t.Fatalf("ES %s %s failed: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := resp.Bytes()
	if err != nil {
		t.Fatalf("read ES %s %s body: %v", method, path, err)
	}
	return resp.StatusCode, data
}

func esServerMajorVersion(t *testing.T, es *client.Client) (major int, full string) {
	t.Helper()
	status, data := esDo(t, es, http.MethodGet, "/", "", "")
	if status != http.StatusOK {
		t.Fatalf("GET / returned %d: %s", status, data)
	}
	var info struct {
		Version struct {
			Number string `json:"number"`
		} `json:"version"`
	}
	if err := json.Unmarshal(data, &info); err != nil {
		t.Fatalf("decode ES root info: %v (%s)", err, data)
	}
	parts := strings.Split(info.Version.Number, ".")
	if len(parts) == 0 {
		t.Fatalf("unexpected ES version %q", info.Version.Number)
	}
	m, err := strconv.Atoi(parts[0])
	if err != nil {
		t.Fatalf("parse ES major from %q: %v", info.Version.Number, err)
	}
	return m, info.Version.Number
}

func esDeleteIndex(t *testing.T, es *client.Client, index string) {
	t.Helper()
	status, data := esDo(t, es, http.MethodDelete, "/"+url.PathEscape(index), "", "")
	if status != http.StatusOK && status != http.StatusNotFound {
		t.Fatalf("DELETE /%s returned %d: %s", index, status, data)
	}
}

func esCreateIndex(t *testing.T, es *client.Client, index, body string) {
	t.Helper()
	esDeleteIndex(t, es, index)
	status, data := esDo(t, es, http.MethodPut, "/"+url.PathEscape(index), "", body)
	if status != http.StatusOK {
		t.Fatalf("PUT /%s returned %d: %s", index, status, data)
	}
}

func esRefresh(t *testing.T, es *client.Client, index string) {
	t.Helper()
	status, data := esDo(t, es, http.MethodPost, "/"+url.PathEscape(index)+"/_refresh", "", "")
	if status != http.StatusOK && status != http.StatusNotFound {
		t.Fatalf("POST /%s/_refresh returned %d: %s", index, status, data)
	}
}

func esCount(t *testing.T, es *client.Client, index string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := es.Count(ctx, index, nil)
	if err != nil {
		t.Fatalf("ES Count(%s): %v", index, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return 0
	}
	data, err := resp.Bytes()
	if err != nil {
		t.Fatalf("read Count body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Count(%s) returned %d: %s", index, resp.StatusCode, data)
	}
	var out struct {
		Count int64 `json:"count"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decode Count(%s): %v (%s)", index, err, data)
	}
	return out.Count
}

func esGetDoc(t *testing.T, es *client.Client, index, id, routing string) (int, map[string]any) {
	t.Helper()
	q := ""
	if routing != "" {
		q = "routing=" + url.QueryEscape(routing)
	}
	path := "/" + url.PathEscape(index) + "/_doc/" + url.PathEscape(id)
	status, data := esDo(t, es, http.MethodGet, path, q, "")
	if status != http.StatusOK {
		return status, nil
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decode doc %s/%s: %v (%s)", index, id, err, data)
	}
	return status, out
}

func esCreateReadOnlyUser(t *testing.T, es *client.Client, role, user, pass, indexPattern string) {
	t.Helper()
	rolePayload, err := json.Marshal(map[string]any{
		"indices": []map[string]any{
			{"names": []string{indexPattern}, "privileges": []string{"read"}},
		},
	})
	if err != nil {
		t.Fatalf("marshal role %s: %v", role, err)
	}
	status, data := esDo(t, es, http.MethodPost, "/_security/role/"+url.PathEscape(role), "", string(rolePayload))
	if status != http.StatusOK {
		t.Fatalf("create role %s returned %d: %s", role, status, data)
	}
	userPayload, err := json.Marshal(map[string]any{
		"password": pass,
		"roles":    []string{role},
	})
	if err != nil {
		t.Fatalf("marshal user %s: %v", user, err)
	}
	status, data = esDo(t, es, http.MethodPost, "/_security/user/"+url.PathEscape(user), "", string(userPayload))
	if status != http.StatusOK {
		t.Fatalf("create user %s returned %d: %s", user, status, data)
	}
	t.Cleanup(func() {
		esDeleteIgnoreError(es, "/_security/user/"+url.PathEscape(user))
		esDeleteIgnoreError(es, "/_security/role/"+url.PathEscape(role))
	})
}

func esDeleteIgnoreError(es *client.Client, path string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := es.Do(ctx, http.MethodDelete, path, "", nil, "")
	if err != nil {
		return
	}
	_ = resp.Body.Close()
}

type cbAgent struct {
	agent *gocbcore.Agent
}

func newCBAgent(t *testing.T, env testEnv, bucket string) *cbAgent {
	t.Helper()
	agent, err := gocbcore.CreateAgent(&gocbcore.AgentConfig{
		SeedConfig: gocbcore.SeedConfig{
			HTTPAddrs: []string{env.cbHost},
		},
		BucketName: bucket,
		SecurityConfig: gocbcore.SecurityConfig{
			Auth: gocbcore.PasswordAuthProvider{
				Username: env.cbUser,
				Password: env.cbPass,
			},
		},
		IoConfig: gocbcore.IoConfig{
			UseCollections: true,
		},
	})
	if err != nil {
		t.Fatalf("create gocbcore agent for %s: %v", bucket, err)
	}
	t.Cleanup(func() { _ = agent.Close() })

	readyCh := make(chan error, 1)
	_, err = agent.WaitUntilReady(
		time.Now().Add(30*time.Second),
		gocbcore.WaitUntilReadyOptions{},
		func(_ *gocbcore.WaitUntilReadyResult, e error) {
			readyCh <- e
		},
	)
	if err != nil {
		t.Fatalf("WaitUntilReady(%s): %v", bucket, err)
	}
	if err := <-readyCh; err != nil {
		t.Fatalf("WaitUntilReady(%s) cb: %v", bucket, err)
	}
	return &cbAgent{agent: agent}
}

func (c *cbAgent) upsert(t *testing.T, scope, col, key string, value []byte, expiry uint32) {
	t.Helper()
	errCh := make(chan error, 1)
	_, err := c.agent.Set(gocbcore.SetOptions{
		Key:            []byte(key),
		Value:          value,
		Expiry:         expiry,
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(_ *gocbcore.StoreResult, e error) {
		errCh <- e
	})
	if err != nil {
		t.Fatalf("Set(%s): %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Set(%s) cb: %v", key, err)
	}
}

func (c *cbAgent) remove(t *testing.T, scope, col, key string) {
	t.Helper()
	errCh := make(chan error, 1)
	_, err := c.agent.Delete(gocbcore.DeleteOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(_ *gocbcore.DeleteResult, e error) {
		errCh <- e
	})
	if err != nil {
		t.Fatalf("Delete(%s): %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Delete(%s) cb: %v", key, err)
	}
}

func (c *cbAgent) touchLazyExpiry(scope, col, key string) {
	done := make(chan struct{})
	_, err := c.agent.Get(gocbcore.GetOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(5 * time.Second),
	}, func(_ *gocbcore.GetResult, _ error) {
		close(done)
	})
	if err == nil {
		<-done
	}
}

func cbFlushBucket(t *testing.T, env testEnv, bucket string) {
	t.Helper()
	flushURL := fmt.Sprintf("http://%s/pools/default/buckets/%s/controller/doFlush", env.cbHost, url.PathEscape(bucket))
	hc := &http.Client{Timeout: 30 * time.Second}
	waitFor(t, 45*time.Second, "flush bucket "+bucket, func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, flushURL, nil)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	// Wait until Couchbase reports bucket itemCount == 0 and healthy.
	statsURL := fmt.Sprintf("http://%s/pools/default/buckets/%s", env.cbHost, url.PathEscape(bucket))
	waitFor(t, 30*time.Second, "bucket "+bucket+" empty", func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, statsURL, nil)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var info struct {
			BasicStats struct {
				ItemCount int64 `json:"itemCount"`
			} `json:"basicStats"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
			return false
		}
		return info.BasicStats.ItemCount == 0
	})
}

func pickFreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick free port: %v", err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

func baseLiveConfig(env testEnv, groupName string, port int, esCfg config.Elasticsearch) config.Config {
	commitZero := time.Duration(0)
	if esCfg.BatchSizeLimit == 0 {
		esCfg.BatchSizeLimit = 50
	}
	if esCfg.BatchTickerDuration == 0 {
		esCfg.BatchTickerDuration = 100 * time.Millisecond
	}
	if esCfg.BatchCommitTickerDuration == nil {
		esCfg.BatchCommitTickerDuration = &commitZero
	}
	if esCfg.ConcurrentRequest == 0 {
		esCfg.ConcurrentRequest = 4
	}
	if len(esCfg.Urls) == 0 {
		esCfg.Urls = []string{env.esURL}
	}
	if esCfg.MaxRetries == 0 {
		esCfg.MaxRetries = 1
	}
	esCfg.DisableDiscoverNodesOnStart = true
	return config.Config{
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{env.cbHost},
			Username:   env.cbUser,
			Password:   env.cbPass,
			BucketName: "live-test",
			RollbackMitigation: dcpConfig.RollbackMitigation{
				Disabled: true,
			},
			Checkpoint: dcpConfig.Checkpoint{
				AutoReset: "earliest",
			},
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{
					Name: groupName,
					Membership: dcpConfig.DCPGroupMembership{
						Type:         "static",
						MemberNumber: 1,
						TotalMembers: 1,
					},
				},
			},
			Metadata: dcpConfig.Metadata{
				Type: "couchbase",
				Config: map[string]string{
					"bucket":     "checkpoint",
					"scope":      "_default",
					"collection": "_default",
				},
			},
			API: dcpConfig.API{
				Disabled: port <= 0,
				Port:     port,
			},
		},
		Elasticsearch: esCfg,
	}
}

type runningConnector struct {
	conn      dcpelasticsearch.Connector
	done      chan struct{}
	panicCh   chan any
	closeOnce sync.Once
}

func startConnector(t *testing.T, builder *dcpelasticsearch.ConnectorBuilder) *runningConnector {
	t.Helper()
	conn, err := builder.Build()
	if err != nil {
		t.Fatalf("Build connector: %v", err)
	}
	rc := &runningConnector{
		conn:    conn,
		done:    make(chan struct{}),
		panicCh: make(chan any, 1),
	}
	go func() {
		defer close(rc.done)
		defer func() {
			if r := recover(); r != nil {
				rc.panicCh <- r
			}
		}()
		conn.Start()
	}()
	t.Cleanup(func() { rc.stop(t) })
	return rc
}

func (rc *runningConnector) stop(t *testing.T) {
	t.Helper()
	rc.closeOnce.Do(func() {
		rc.conn.Close()
		select {
		case <-rc.done:
		case <-time.After(25 * time.Second):
			t.Errorf("timed out waiting for connector shutdown")
			return
		}
		select {
		case p := <-rc.panicCh:
			t.Errorf("connector panicked during run/shutdown: %v", p)
		default:
		}
	})
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, desc)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func tryScrapeMetrics(port int) (string, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/metrics", port), nil)
	if err != nil {
		return "", err
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("scrape /metrics on port %d: %w", port, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /metrics returned %d: %s", resp.StatusCode, raw)
	}
	return string(raw), nil
}

func scrapeMetrics(t *testing.T, port int) string {
	t.Helper()
	var (
		out     string
		lastErr error
	)
	deadline := time.Now().Add(10 * time.Second)
	for {
		out, lastErr = tryScrapeMetrics(port)
		if lastErr == nil {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("%v", lastErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func metricValue(metricsText, name string, wantLabels ...string) (float64, bool) {
	for _, line := range strings.Split(metricsText, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, name) {
			continue
		}
		rest := line[len(name):]
		if rest == "" || (rest[0] != '{' && rest[0] != ' ') {
			continue
		}
		matched := true
		for _, lbl := range wantLabels {
			if !strings.Contains(rest, lbl) {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err == nil {
			return v, true
		}
	}
	return 0, false
}

type recordingHandler struct {
	mu      sync.Mutex
	skipIDs map[string]bool
	success map[string]int
	errs    map[string]string
	before  int
	after   int
}

func newRecordingHandler(skipIDs ...string) *recordingHandler {
	sk := make(map[string]bool, len(skipIDs))
	for _, id := range skipIDs {
		sk[id] = true
	}
	return &recordingHandler{
		skipIDs: sk,
		success: make(map[string]int),
		errs:    make(map[string]string),
	}
}

func (h *recordingHandler) OnInit(_ *dcpElasticsearch.SinkResponseHandlerInitContext) {}

func (h *recordingHandler) OnBeforeBulk(ctx *dcpElasticsearch.SinkResponseHandlerBulkContext) {
	h.mu.Lock()
	h.before++
	for _, item := range ctx.BatchItems {
		if item.Action != nil && h.skipIDs[string(item.Action.ID)] {
			item.MarkSkipped()
		}
	}
	h.mu.Unlock()
}

func (h *recordingHandler) OnAfterBulk(_ *dcpElasticsearch.SinkResponseHandlerBulkContext) {
	h.mu.Lock()
	h.after++
	h.mu.Unlock()
}

func (h *recordingHandler) OnSuccess(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	h.success[string(ctx.Action.ID)]++
	h.mu.Unlock()
}

func (h *recordingHandler) OnError(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	h.errs[string(ctx.Action.ID)] = ctx.Err.Error()
	h.mu.Unlock()
}

func (h *recordingHandler) counts() (successTotal, errTotal int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, n := range h.success {
		successTotal += n
	}
	return successTotal, len(h.errs)
}

func (h *recordingHandler) snapshot() (succ map[string]int, errs map[string]string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	succ = make(map[string]int, len(h.success))
	for k, v := range h.success {
		succ[k] = v
	}
	errs = make(map[string]string, len(h.errs))
	for k, v := range h.errs {
		errs[k] = v
	}
	return succ, errs
}

func urlWithCredentials(t *testing.T, rawURL, user, pass string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url %q: %v", rawURL, err)
	}
	u.User = url.UserPassword(user, pass)
	return u.String()
}

func requireNotPanicked(t *testing.T, rc *runningConnector) {
	t.Helper()
	select {
	case p := <-rc.panicCh:
		t.Fatalf("unexpected connector panic: %v", p)
	default:
	}
}

func esSearchRejects(t *testing.T, es *client.Client, index string) []dcpElasticsearch.RejectionLog {
	t.Helper()
	esRefresh(t, es, index)
	status, data := esDo(t, es, http.MethodPost, "/"+url.PathEscape(index)+"/_search", "", `{"size":100,"query":{"match_all":{}}}`)
	if status == http.StatusNotFound {
		return nil
	}
	if status != http.StatusOK {
		t.Fatalf("search %s returned %d: %s", index, status, data)
	}
	var resp struct {
		Hits struct {
			Hits []struct {
				Source dcpElasticsearch.RejectionLog `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		t.Fatalf("decode search %s: %v (%s)", index, err, data)
	}
	out := make([]dcpElasticsearch.RejectionLog, 0, len(resp.Hits.Hits))
	for _, h := range resp.Hits.Hits {
		out = append(out, h.Source)
	}
	return out
}

func readAndCloseBody(body io.ReadCloser) ([]byte, error) {
	if body == nil {
		return nil, errors.New("nil body")
	}
	defer func() { _ = body.Close() }()
	return io.ReadAll(body)
}
