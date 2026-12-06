package client

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	jsoniter "github.com/json-iterator/go"
	"github.com/valyala/fasthttp"
)

const (
	initialDeadTimeout = time.Minute
	maxDeadTimeout     = 30 * time.Minute
	discoveryTimeout   = 10 * time.Second
	discoveryPath      = "/_nodes/http"
	discoveryQuery     = "filter_path=nodes.*.roles,nodes.*.http.publish_address"
	schemeHTTP         = "http"
	schemeHTTPS        = "https"
)

// nonServingRoles are roles that should not receive bulk/indexing traffic when
// a node holds exclusively roles from this set (covers ES 7.x, 8.x, and 9.x).
var nonServingRoles = map[string]struct{}{
	"master":      {},
	"voting_only": {},
	"ml":          {},
	"data_frozen": {},
}

type node struct {
	baseURL    string // scheme://host[:port][basePath] without trailing slash or userinfo
	scheme     string
	basePath   string
	authHeader string // optional per-node Authorization header derived from URL userinfo
	deadUntil  time.Time
	failures   int
}

type nodePool struct {
	mu               sync.Mutex
	nodes            []*node
	next             int
	now              func() time.Time
	requireHTTPS     bool
	allowLinkLocal   bool
	hasDistinctAuths bool
}

func newNodePool(addresses []string, defaultAuth string, requireTLS bool) (*nodePool, error) {
	if len(addresses) == 0 {
		return nil, errors.New("elasticsearch client: at least one address is required")
	}
	nodes := make([]*node, 0, len(addresses))
	seen := make(map[string]struct{}, len(addresses))
	var (
		hasHTTPS       bool
		allowLinkLocal bool
		firstAuth      string
		distinctAuths  bool
	)
	for _, raw := range addresses {
		n, hostIP, err := parseSeedURL(raw, defaultAuth, requireTLS)
		if err != nil {
			return nil, err
		}
		if n.scheme == schemeHTTPS {
			hasHTTPS = true
		}
		if hostIP != nil && isLinkLocalIP(hostIP) {
			allowLinkLocal = true
		}
		if len(nodes) == 0 {
			firstAuth = n.authHeader
		} else if n.authHeader != firstAuth {
			distinctAuths = true
		}
		if _, dup := seen[n.baseURL]; dup {
			continue
		}
		seen[n.baseURL] = struct{}{}
		nodes = append(nodes, n)
	}
	return &nodePool{
		nodes:            nodes,
		now:              time.Now,
		requireHTTPS:     requireTLS || hasHTTPS,
		allowLinkLocal:   allowLinkLocal,
		hasDistinctAuths: distinctAuths,
	}, nil
}

func isLinkLocalIP(ip net.IP) bool {
	return ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast()
}

func sanitizeURLParseError(raw string, err error) error {
	sanitized := dcpConfig.SanitizeURLCredentials(raw)
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("elasticsearch client: invalid address %q: %w", sanitized, urlErr.Err)
	}
	return fmt.Errorf("elasticsearch client: invalid address %q", sanitized)
}

func hasControlChar(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func validateSeedHostPort(u *url.URL, sanitized string) (normalizedHost string, hostIP net.IP, err error) {
	if u.Host == "" || strings.ContainsAny(u.Host, ", \t\r\n") {
		return "", nil, fmt.Errorf("elasticsearch client: invalid host in address %q", sanitized)
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", nil, errors.New("elasticsearch client: address missing host")
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", nil, fmt.Errorf("elasticsearch client: empty port in address %q", sanitized)
	}
	portStr := u.Port()
	if portStr != "" {
		port, pErr := strconv.Atoi(portStr)
		if pErr != nil || port < 1 || port > 65535 {
			return "", nil, fmt.Errorf("elasticsearch client: invalid port in address %q", sanitized)
		}
		return net.JoinHostPort(host, portStr), net.ParseIP(host), nil
	}
	if strings.Contains(host, ":") {
		return "[" + host + "]", net.ParseIP(host), nil
	}
	return host, net.ParseIP(host), nil
}

func parseSeedURL(raw, defaultAuth string, requireTLS bool) (*node, net.IP, error) {
	if hasControlChar(raw) {
		sanitized := dcpConfig.SanitizeURLCredentials(raw)
		return nil, nil, fmt.Errorf("elasticsearch client: invalid address %q: contains control character", sanitized)
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil, errors.New("elasticsearch client: empty address")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, nil, sanitizeURLParseError(trimmed, err)
	}
	sanitized := dcpConfig.SanitizeURLCredentials(trimmed)
	scheme := strings.ToLower(u.Scheme)
	if scheme != schemeHTTP && scheme != schemeHTTPS {
		return nil, nil, fmt.Errorf("elasticsearch client: unsupported URL scheme %q", u.Scheme)
	}
	if requireTLS && scheme != schemeHTTPS {
		return nil, nil, fmt.Errorf("elasticsearch client: TLS configuration requires https scheme (got %q)", sanitized)
	}
	normalizedHost, hostIP, err := validateSeedHostPort(u, sanitized)
	if err != nil {
		return nil, nil, err
	}
	if strings.Contains(u.Path, "@") {
		return nil, nil, fmt.Errorf("elasticsearch client: unexpected '@' in path of %q", sanitized)
	}

	auth := defaultAuth
	if auth == "" && u.User != nil {
		pass, _ := u.User.Password()
		auth = encodeBasicAuth(u.User.Username(), pass)
	}
	basePath := strings.TrimRight(u.EscapedPath(), "/")
	baseURL := scheme + "://" + normalizedHost + basePath
	return &node{
		baseURL:    baseURL,
		scheme:     scheme,
		basePath:   basePath,
		authHeader: auth,
	}, hostIP, nil
}

func encodeBasicAuth(username, password string) string {
	if username == "" && password == "" {
		return ""
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))
}

func (p *nodePool) pick() *node {
	return p.pickExcluding(nil)
}

func (p *nodePool) pickExcluding(tried map[*node]struct{}) *node {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := len(p.nodes)
	if total == 0 {
		return nil
	}
	now := p.now()
	var fallback *node
	fallbackIdx := -1
	for i := range total {
		idx := (p.next + i) % total
		candidate := p.nodes[idx]
		if tried != nil {
			if _, seen := tried[candidate]; seen {
				continue
			}
		}
		if candidate.deadUntil.IsZero() || !now.Before(candidate.deadUntil) {
			p.next = (idx + 1) % total
			return candidate
		}
		if fallback == nil {
			fallback = candidate
			fallbackIdx = idx
		}
	}
	if fallback != nil {
		p.next = (fallbackIdx + 1) % total
		return fallback
	}
	return nil
}

func (p *nodePool) markSuccess(target *node) {
	if target == nil {
		return
	}
	p.mu.Lock()
	target.failures = 0
	target.deadUntil = time.Time{}
	p.mu.Unlock()
}

func (p *nodePool) markFailure(target *node) {
	if target == nil {
		return
	}
	p.mu.Lock()
	target.failures++
	backoff := initialDeadTimeout
	for i := 1; i < target.failures; i++ {
		if backoff > maxDeadTimeout/2 {
			backoff = maxDeadTimeout
			break
		}
		backoff *= 2
	}
	if backoff > maxDeadTimeout {
		backoff = maxDeadTimeout
	}
	target.deadUntil = p.now().Add(backoff)
	p.mu.Unlock()
}

func (p *nodePool) replace(discovered []*node) bool {
	if len(discovered) == 0 {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	existing := make(map[string]*node, len(p.nodes))
	for _, n := range p.nodes {
		existing[n.baseURL] = n
	}
	kept := 0
	nextNodes := make([]*node, 0, len(discovered))
	for _, d := range discovered {
		if prev, ok := existing[d.baseURL]; ok {
			nextNodes = append(nextNodes, prev)
			kept++
		} else {
			nextNodes = append(nextNodes, d)
		}
	}
	removed := kept < len(p.nodes)
	p.nodes = nextNodes
	if p.next >= len(p.nodes) {
		p.next = 0
	}
	return removed
}

func (p *nodePool) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.nodes)
}

func (p *nodePool) urls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.nodes))
	for i, n := range p.nodes {
		out[i] = dcpConfig.SanitizeURLCredentials(n.baseURL)
	}
	return out
}

type nodesHTTPResponse struct {
	Nodes map[string]discoveredNodeInfo `json:"nodes"`
}

type discoveredNodeInfo struct {
	Roles []string `json:"roles"`
	HTTP  struct {
		PublishAddress string `json:"publish_address"`
	} `json:"http"`
}

// DiscoverNodes queries GET /_nodes/http (compatible with Elasticsearch 7.x, 8.x, and 9.x)
// and updates the active connection pool with eligible serving nodes. When discovery fails
// or yields no eligible nodes, existing active nodes are preserved.
func (c *Client) DiscoverNodes(ctx context.Context) error {
	if c == nil || c.pool == nil {
		return errors.New("elasticsearch client: uninitialized client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, discoveryTimeout)
		defer cancel()
	}

	attempts := c.pool.count()
	if attempts == 0 {
		return errors.New("elasticsearch client: no available nodes")
	}

	tried := make(map[*node]struct{}, attempts)
	var lastErr error
	for i := range attempts {
		if err := c.checkCanceled(ctx); err != nil {
			return err
		}
		seed := c.pool.pickExcluding(tried)
		if seed == nil {
			break
		}
		tried[seed] = struct{}{}

		attemptCtx, attemptCancel := perNodeDiscoveryContext(ctx, attempts-i)
		discovered, err := c.discoverFromNode(attemptCtx, ctx, seed)
		attemptCancel()
		if err != nil {
			lastErr = err
			continue
		}
		c.pool.markSuccess(seed)
		if c.pool.replace(discovered) && c.fastClient != nil {
			c.fastClient.CloseIdleConnections()
		}
		return nil
	}
	return lastErr
}

func perNodeDiscoveryContext(parent context.Context, remaining int) (context.Context, context.CancelFunc) {
	if remaining <= 1 {
		return parent, func() {}
	}
	deadline, ok := parent.Deadline()
	if !ok {
		return parent, func() {}
	}
	left := time.Until(deadline)
	if left <= 0 {
		return parent, func() {}
	}
	share := left / time.Duration(remaining)
	if share < time.Second && left >= time.Second {
		share = time.Second
	}
	if share >= left {
		return parent, func() {}
	}
	return context.WithTimeout(parent, share)
}

func (c *Client) discoverFromNode(attemptCtx, parentCtx context.Context, seed *node) ([]*node, error) {
	resp, err := c.doWithNode(attemptCtx, seed, http.MethodGet, discoveryPath, discoveryQuery, nil, "", false)
	if err != nil {
		if c.checkCanceled(parentCtx) == nil && !errors.Is(err, fasthttp.ErrNoFreeConns) {
			c.pool.markFailure(seed)
		}
		return nil, sanitizeError(err)
	}
	defer closeResponse(resp)
	if resp.IsError() {
		if isClientRetryableStatus(resp.StatusCode) {
			c.pool.markFailure(seed)
		}
		return nil, fmt.Errorf("node discovery returned %s", formatResponsePreview(resp))
	}

	var parsed nodesHTTPResponse
	if err := jsoniter.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode node discovery response: %w", err)
	}

	if c.pool.requireHTTPS && seed != nil && seed.scheme != schemeHTTPS {
		return nil, fmt.Errorf("node discovery refused to downgrade https pool via %s seed", seed.scheme)
	}

	discovered := buildDiscoveredNodes(
		parsed.Nodes,
		seed,
		c.defaultAuth,
		c.pool.allowLinkLocal,
		c.pool.hasDistinctAuths,
	)
	if len(discovered) == 0 {
		return nil, errors.New("node discovery returned no eligible HTTP nodes")
	}
	return discovered, nil
}

func buildDiscoveredNodes(
	entries map[string]discoveredNodeInfo,
	seed *node,
	defaultAuth string,
	allowLinkLocal bool,
	hasDistinctAuths bool,
) []*node {
	scheme := schemeHTTP
	basePath := ""
	sharedAuth := defaultAuth
	if seed != nil {
		scheme = seed.scheme
		basePath = seed.basePath
		if sharedAuth == "" && !hasDistinctAuths {
			sharedAuth = seed.authHeader
		}
	}

	seen := make(map[string]struct{}, len(entries))
	out := make([]*node, 0, len(entries))
	for _, info := range entries {
		if !isEligibleNode(info.Roles) {
			continue
		}
		hostPort := parsePublishAddress(info.HTTP.PublishAddress, allowLinkLocal)
		if hostPort == "" {
			continue
		}
		candidateURL := scheme + "://" + hostPort + basePath
		u, err := url.Parse(candidateURL)
		if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			continue
		}
		if _, dup := seen[candidateURL]; dup {
			continue
		}
		seen[candidateURL] = struct{}{}
		nodeAuth := sharedAuth
		if nodeAuth == "" && seed != nil && candidateURL == seed.baseURL {
			nodeAuth = seed.authHeader
		}
		out = append(out, &node{
			baseURL:    candidateURL,
			scheme:     scheme,
			basePath:   basePath,
			authHeader: nodeAuth,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].baseURL < out[j].baseURL })
	return out
}

func parsePublishAddress(raw string, allowLinkLocal bool) string {
	if hasControlChar(raw) {
		return ""
	}
	addr := strings.TrimSpace(raw)
	if addr == "" {
		return ""
	}
	// Elasticsearch formats InetAddress as "hostname/ip:port" when a publish
	// hostname resolves to an IP; allow at most one '/' separator.
	if slashCount := strings.Count(addr, "/"); slashCount > 1 {
		return ""
	} else if slashCount == 1 {
		idx := strings.IndexByte(addr, '/')
		addr = strings.TrimSpace(addr[idx+1:])
	}
	if addr == "" || strings.ContainsAny(addr, " \t\r\n,@?#\\") {
		return ""
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || host == "" || portStr == "" {
		return ""
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return ""
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsUnspecified() {
			return ""
		}
		if !allowLinkLocal && isLinkLocalIP(ip) {
			return ""
		}
	}
	return net.JoinHostPort(strings.ToLower(host), strconv.Itoa(port))
}

func isEligibleNode(roles []string) bool {
	if len(roles) == 0 {
		return true // coordinating-only node
	}
	for _, role := range roles {
		if _, excluded := nonServingRoles[strings.TrimSpace(role)]; !excluded {
			return true
		}
	}
	return false
}

func jitteredDiscoveryDelay(interval time.Duration) time.Duration {
	if interval <= 0 {
		return 0
	}
	maxJitter := interval / 10
	if maxJitter <= 0 {
		return interval
	}
	return interval + time.Duration(rand.Int64N(int64(maxJitter)+1)) //nolint:gosec // Non-cryptographic jitter for discovery scheduling.
}

func (c *Client) startDiscoveryLoop(interval time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	c.discoveryCancel = cancel
	go func() {
		defer close(c.discoveryDone)
		timer := time.NewTimer(jitteredDiscoveryDelay(interval))
		defer timer.Stop()
		for {
			select {
			case <-c.stopCh:
				return
			case <-timer.C:
				if err := c.DiscoverNodes(ctx); err != nil && ctx.Err() == nil {
					logger.Log.Warn("elasticsearch node discovery failed; keeping existing nodes", "error", sanitizeError(err))
				}
				timer.Reset(jitteredDiscoveryDelay(interval))
			}
		}
	}()
}
