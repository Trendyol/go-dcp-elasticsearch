package client

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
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

var (
	ipv4BroadcastAddr   = netip.AddrFrom4([4]byte{255, 255, 255, 255})
	alibabaMetadataAddr = netip.AddrFrom4([4]byte{100, 100, 100, 200})
	awsIMDSv6Addr       = netip.MustParseAddr("fd00:ec2::254")
)

type nodePool struct {
	mu               sync.Mutex
	nodes            []*node
	seeds            []*node
	seedHosts        map[string]string // lowercased dialHostPort -> original case-preserved dialHostPort
	seedAuths        map[string]string
	next             int
	now              func() time.Time
	requireHTTPS     bool
	allowLinkLocal   bool
	allowLoopback    bool
	hasDistinctAuths bool
}

func newNodePool(addresses []string, defaultAuth string, requireTLS bool) (*nodePool, error) {
	if len(addresses) == 0 {
		return nil, errors.New("elasticsearch client: at least one address is required")
	}
	nodes := make([]*node, 0, len(addresses))
	seen := make(map[string]struct{}, len(addresses))
	seedHosts := make(map[string]string, len(addresses))
	seedAuths := make(map[string]string, len(addresses)*2)
	var (
		hasHTTP        bool
		hasHTTPS       bool
		allowLinkLocal bool
		allowLoopback  bool
		firstAuth      string
		distinctAuths  bool
	)
	for _, raw := range addresses {
		parsed, err := parseSeedURL(raw, defaultAuth, requireTLS)
		if err != nil {
			return nil, err
		}
		if parsed.node.scheme == schemeHTTPS {
			hasHTTPS = true
		} else {
			hasHTTP = true
		}
		if hasHTTP && hasHTTPS {
			return nil, errors.New("elasticsearch client: mixed http and https seed URLs are not allowed")
		}
		if parsed.addr.IsValid() {
			unmapped := parsed.addr.Unmap()
			if isLinkLocalAddr(unmapped) {
				allowLinkLocal = true
			}
			if unmapped.IsLoopback() {
				allowLoopback = true
			}
		} else if isLocalhostName(parsed.hostLower) {
			allowLoopback = true
		}
		if len(nodes) == 0 {
			firstAuth = parsed.node.authHeader
		} else if parsed.node.authHeader != firstAuth {
			distinctAuths = true
		}
		lowerDial := strings.ToLower(parsed.dialHostPort)
		if _, exists := seedHosts[lowerDial]; !exists {
			seedHosts[lowerDial] = parsed.dialHostPort
		}
		if _, dup := seen[parsed.node.baseURL]; dup {
			continue
		}
		seen[parsed.node.baseURL] = struct{}{}
		seedAuths[parsed.node.baseURL] = parsed.node.authHeader
		if parsed.canonicalURL != "" {
			if _, exists := seedAuths[parsed.canonicalURL]; !exists {
				seedAuths[parsed.canonicalURL] = parsed.node.authHeader
			}
		}
		nodes = append(nodes, parsed.node)
	}
	seeds := make([]*node, len(nodes))
	copy(seeds, nodes)
	return &nodePool{
		nodes:            nodes,
		seeds:            seeds,
		seedHosts:        seedHosts,
		seedAuths:        seedAuths,
		now:              time.Now,
		requireHTTPS:     requireTLS || hasHTTPS,
		allowLinkLocal:   allowLinkLocal,
		allowLoopback:    allowLoopback,
		hasDistinctAuths: distinctAuths,
	}, nil
}

func (p *nodePool) resolveSeedHostPort(addr string) (string, bool) {
	if p == nil || len(p.seedHosts) == 0 {
		return "", false
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", false
	}
	resolved, ok := p.seedHosts[strings.ToLower(net.JoinHostPort(host, port))]
	return resolved, ok
}

func (p *nodePool) countPendingFallbackSeeds() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.seeds) == 0 {
		return 0
	}
	active := make(map[string]struct{}, len(p.nodes))
	for _, n := range p.nodes {
		active[n.baseURL] = struct{}{}
	}
	pending := 0
	for _, s := range p.seeds {
		if _, ok := active[s.baseURL]; !ok {
			pending++
		}
	}
	return pending
}

func (p *nodePool) discoveredDialControl(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("elasticsearch client: refused invalid resolved address %q", address)
	}
	if !isAllowedDiscoveredAddr(ap.Addr(), p.allowLinkLocal, p.allowLoopback) {
		return fmt.Errorf("elasticsearch client: refused connection to restricted discovered address %s", ap.Addr().Unmap())
	}
	return nil
}

func isLinkLocalAddr(addr netip.Addr) bool {
	return addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast()
}

func isAllowedDiscoveredAddr(addr netip.Addr, allowLinkLocal, allowLoopback bool) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	u := addr.Unmap()
	if u.IsUnspecified() || u.IsMulticast() || u == ipv4BroadcastAddr {
		return false
	}
	// Reject RFC 1122 "this network" 0.0.0.0/8 and non-link-local cloud IMDS endpoints unconditionally.
	if (u.Is4() && u.As4()[0] == 0) || u == awsIMDSv6Addr || u == alibabaMetadataAddr {
		return false
	}
	if !allowLinkLocal && isLinkLocalAddr(u) {
		return false
	}
	if !allowLoopback && u.IsLoopback() {
		return false
	}
	return true
}

func isLocalhostName(hostLower string) bool {
	trimmed := strings.TrimSuffix(hostLower, ".")
	return trimmed == "localhost" || strings.HasSuffix(trimmed, ".localhost")
}

func isCloudMetadataHost(hostLower string) bool {
	trimmed := strings.TrimSuffix(hostLower, ".")
	return trimmed == "metadata.google.internal" ||
		strings.HasSuffix(trimmed, ".metadata.google.internal") ||
		trimmed == "metadata.goog"
}

func sanitizeURLParseError(raw string, _ error) error {
	// Never echo raw url.Error.Err: unencoded '/', '?', '#', or '%' inside a password
	// can leak via stdlib "invalid port \":secret\" after host" or url.EscapeError.
	sanitized := dcpConfig.SanitizeURLCredentials(raw)
	return fmt.Errorf("elasticsearch client: invalid address %q", sanitized)
}

func hasControlChar(s string) bool {
	return config.HasControlChar(s)
}

type parsedSeed struct {
	node         *node
	addr         netip.Addr
	hostLower    string
	dialHostPort string
	canonicalURL string
}

func validateSeedHostPort(u *url.URL, scheme, sanitized string) (
	normalizedHost, dialHostPort, hostLower string,
	addr netip.Addr,
	err error,
) {
	if u.Host == "" || strings.ContainsAny(u.Host, ", \t\r\n") {
		return "", "", "", netip.Addr{}, fmt.Errorf("elasticsearch client: invalid host in address %q", sanitized)
	}
	rawHost := u.Hostname()
	if rawHost == "" {
		return "", "", "", netip.Addr{}, errors.New("elasticsearch client: address missing host")
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", "", "", netip.Addr{}, fmt.Errorf("elasticsearch client: empty port in address %q", sanitized)
	}

	ipPart, zone, hasZone := strings.Cut(rawHost, "%")
	hostLower = strings.ToLower(ipPart)
	urlHost := hostLower
	dialHost := hostLower
	if hasZone {
		parsed, pErr := netip.ParseAddr(ipPart)
		if pErr != nil || !parsed.Is6() || zone == "" || strings.ContainsRune(zone, '%') {
			return "", "", "", netip.Addr{}, fmt.Errorf("elasticsearch client: invalid IPv6 zone host in address %q", sanitized)
		}
		addr = parsed.WithZone(zone)
		// RFC 6874 requires %25 inside URI host literals while net.Dial expects raw '%'.
		urlHost = hostLower + "%25" + zone
		dialHost = hostLower + "%" + zone
	} else if parsed, pErr := netip.ParseAddr(ipPart); pErr == nil {
		addr = parsed
	}

	defaultPort := "80"
	if scheme == schemeHTTPS {
		defaultPort = "443"
	}
	portStr := u.Port()
	if portStr != "" {
		port, pErr := strconv.Atoi(portStr)
		if pErr != nil || strings.HasPrefix(portStr, "+") || port < 1 || port > 65535 {
			return "", "", "", netip.Addr{}, fmt.Errorf("elasticsearch client: invalid port in address %q", sanitized)
		}
		normPort := strconv.Itoa(port)
		return net.JoinHostPort(urlHost, normPort), net.JoinHostPort(dialHost, normPort), hostLower, addr, nil
	}
	dialHostPort = net.JoinHostPort(dialHost, defaultPort)
	if strings.Contains(urlHost, ":") {
		return "[" + urlHost + "]", dialHostPort, hostLower, addr, nil
	}
	return urlHost, dialHostPort, hostLower, addr, nil
}

func parseSeedURL(raw, defaultAuth string, requireTLS bool) (parsedSeed, error) {
	if hasControlChar(raw) {
		sanitized := dcpConfig.SanitizeURLCredentials(raw)
		return parsedSeed{}, fmt.Errorf("elasticsearch client: invalid address %q: contains control character", sanitized)
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return parsedSeed{}, errors.New("elasticsearch client: empty address")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return parsedSeed{}, sanitizeURLParseError(trimmed, err)
	}
	sanitized := dcpConfig.SanitizeURLCredentials(trimmed)
	scheme := strings.ToLower(u.Scheme)
	if scheme != schemeHTTP && scheme != schemeHTTPS {
		return parsedSeed{}, fmt.Errorf("elasticsearch client: unsupported URL scheme %q", u.Scheme)
	}
	if requireTLS && scheme != schemeHTTPS {
		return parsedSeed{}, fmt.Errorf("elasticsearch client: TLS configuration requires https scheme (got %q)", sanitized)
	}
	normalizedHost, dialHostPort, hostLower, hostAddr, err := validateSeedHostPort(u, scheme, sanitized)
	if err != nil {
		return parsedSeed{}, err
	}
	if strings.Contains(u.Path, "@") {
		return parsedSeed{}, fmt.Errorf("elasticsearch client: unexpected '@' in path of %q", sanitized)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsRune(trimmed, '#') {
		return parsedSeed{}, fmt.Errorf("elasticsearch client: query strings and fragments are not supported in address %q", sanitized)
	}

	auth := defaultAuth
	if auth == "" && u.User != nil {
		pass, _ := u.User.Password()
		auth = encodeBasicAuth(u.User.Username(), pass)
	}
	basePath := strings.TrimRight(u.EscapedPath(), "/")
	baseURL := scheme + "://" + normalizedHost + basePath
	canonicalURL := baseURL
	if _, port, sErr := net.SplitHostPort(dialHostPort); sErr == nil {
		canonHost := hostLower
		if hostAddr.IsValid() && hostAddr.Zone() == "" {
			canonHost = hostAddr.Unmap().String()
		}
		if hostAddr.Zone() == "" {
			canonicalURL = scheme + "://" + net.JoinHostPort(canonHost, port) + basePath
		}
	}
	return parsedSeed{
		node: &node{
			baseURL:    baseURL,
			scheme:     scheme,
			basePath:   basePath,
			authHeader: auth,
		},
		addr:         hostAddr,
		hostLower:    hostLower,
		dialHostPort: dialHostPort,
		canonicalURL: canonicalURL,
	}, nil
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
	triedURLs := make(map[string]struct{}, attempts)
	// Account for untried initial seeds when budgeting per-node timeouts so
	// blackholed or stalling discovered nodes cannot starve seed fallback.
	pendingFallbacks := c.pool.countPendingFallbackSeeds()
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
		triedURLs[seed.baseURL] = struct{}{}

		attemptCtx, attemptCancel := perNodeDiscoveryContext(ctx, (attempts-i)+pendingFallbacks)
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

	// Fall back to untried initial seed URLs so the client can recover after a
	// full cluster IP rotation or unroutable publish_address replacement.
	var fallbackSeeds []*node
	for _, s := range c.pool.seeds {
		if _, already := triedURLs[s.baseURL]; !already {
			fallbackSeeds = append(fallbackSeeds, s)
		}
	}
	for i, seed := range fallbackSeeds {
		if err := c.checkCanceled(ctx); err != nil {
			return err
		}
		attemptCtx, attemptCancel := perNodeDiscoveryContext(ctx, len(fallbackSeeds)-i)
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
	if share <= 0 || share >= left {
		return parent, func() {}
	}
	return context.WithTimeout(parent, share)
}

func (c *Client) discoverFromNode(attemptCtx, parentCtx context.Context, seed *node) ([]*node, error) {
	if c.pool.requireHTTPS && seed != nil && seed.scheme != schemeHTTPS {
		return nil, fmt.Errorf("node discovery refused to downgrade https pool via %s seed", seed.scheme)
	}
	resp, err := c.doWithNode(attemptCtx, seed, http.MethodGet, discoveryPath, discoveryQuery, nil, "", false)
	if err != nil {
		if c.checkCanceled(parentCtx) == nil && !errors.Is(err, fasthttp.ErrNoFreeConns) && !isNonRetryableResponseError(err) {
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

	discovered := buildDiscoveredNodes(
		parsed.Nodes,
		seed,
		c.defaultAuth,
		c.pool.allowLinkLocal,
		c.pool.allowLoopback,
		c.pool.hasDistinctAuths,
		c.pool.seedAuths,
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
	allowLoopback bool,
	hasDistinctAuths bool,
	seedAuths map[string]string,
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
		hostPort := parsePublishAddress(info.HTTP.PublishAddress, allowLinkLocal, allowLoopback)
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
		if nodeAuth == "" && seedAuths != nil {
			nodeAuth = seedAuths[candidateURL]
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

func isValidRFC1123Hostname(host string) bool {
	trimmed := strings.TrimSuffix(host, ".")
	if trimmed == "" || len(trimmed) > 253 {
		return false
	}
	var lastLabel string
	for label := range strings.SplitSeq(trimmed, ".") {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := range len(label) {
			c := label[i]
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
				return false
			}
		}
		lastLabel = label
	}
	// Reject non-canonical numeric IPv4 encodings (e.g. 0xa9fea9fe, 2852039166,
	// 0251.0376.0251.0376, 127.1) which some OS resolvers interpret as IPv4 literals.
	if isNumericOrHexLabel(lastLabel) {
		return false
	}
	return true
}

func isNumericOrHexLabel(label string) bool {
	if label == "" {
		return false
	}
	if strings.HasPrefix(label, "0x") && len(label) > 2 {
		for i := 2; i < len(label); i++ {
			c := label[i]
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
		return true
	}
	for i := range len(label) {
		if label[i] < '0' || label[i] > '9' {
			return false
		}
	}
	return true
}

func extractPublishHostPort(raw string) (host string, port int, ok bool) {
	if hasControlChar(raw) {
		return "", 0, false
	}
	addr := strings.TrimSpace(raw)
	if addr == "" {
		return "", 0, false
	}
	// Elasticsearch formats InetAddress as "hostname/ip:port" when a publish
	// hostname resolves to an IP; allow at most one '/' separator.
	if slashCount := strings.Count(addr, "/"); slashCount > 1 {
		return "", 0, false
	} else if slashCount == 1 {
		addr = strings.TrimSpace(addr[strings.IndexByte(addr, '/')+1:])
	}
	// Reject '%' to block IPv6 zone-ID SSRF bypasses (RFC 6874) in discovered addresses.
	if addr == "" || strings.ContainsAny(addr, " \t\r\n,@?#\\%") {
		return "", 0, false
	}
	h, portStr, err := net.SplitHostPort(addr)
	if err != nil || h == "" || portStr == "" || strings.HasPrefix(portStr, "+") {
		return "", 0, false
	}
	p, err := strconv.Atoi(portStr)
	if err != nil || p < 1 || p > 65535 {
		return "", 0, false
	}
	return h, p, true
}

func parsePublishAddress(raw string, allowLinkLocal, allowLoopback bool) string {
	host, port, ok := extractPublishHostPort(raw)
	if !ok {
		return ""
	}
	if parsed, pErr := netip.ParseAddr(host); pErr == nil {
		if !isAllowedDiscoveredAddr(parsed, allowLinkLocal, allowLoopback) {
			return ""
		}
		return net.JoinHostPort(parsed.Unmap().String(), strconv.Itoa(port))
	}
	if strings.ContainsRune(host, ':') {
		return ""
	}
	hostLower := strings.ToLower(host)
	if !isValidRFC1123Hostname(hostLower) {
		return ""
	}
	if (!allowLoopback && isLocalhostName(hostLower)) || isCloudMetadataHost(hostLower) {
		return ""
	}
	return net.JoinHostPort(hostLower, strconv.Itoa(port))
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
	if maxJitter > math.MaxInt64-interval {
		maxJitter = math.MaxInt64 - interval
	}
	if maxJitter <= 0 {
		return interval
	}
	return interval + randomDurationUpTo(maxJitter)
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
