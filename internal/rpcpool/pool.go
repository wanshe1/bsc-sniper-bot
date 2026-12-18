package rpcpool

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var DefaultBSCHTTPRPCs = []string{
	"https://bsc-rpc.publicnode.com",
	"https://bsc.publicnode.com",
	"https://bsc.rpc.blxrbdn.com",
	"https://bsc-dataseed.bnbchain.org",
	"https://bsc-dataseed1.bnbchain.org",
	"https://bsc-dataseed2.bnbchain.org",
	"https://bsc-dataseed3.bnbchain.org",
	"https://bsc-dataseed4.bnbchain.org",
	"https://1rpc.io/bnb",
	"https://bsc-dataseed1.defibit.io",
	"https://bsc-dataseed1.ninicoin.io",
}

var DefaultBSCWSSRPCs = []string{
	"wss://bsc-rpc.publicnode.com",
	"wss://bsc.publicnode.com",
}

var DefaultBSCAntiMEVRPCs = []string{
	"https://puissant-bsc.48.club",
	"https://bsc.rpc.blxrbdn.com",
}

type NodeStatus struct {
	URL          string `json:"url"`
	Healthy      bool   `json:"healthy"`
	InCooldown   bool   `json:"in_cooldown"`
	LatencyMs    int64  `json:"latency_ms"`
	HeadBlock    uint64 `json:"head_block"`
	SuccessCount uint64 `json:"success_count"`
	FailCount    uint64 `json:"fail_count"`
}

type PoolSnapshot struct {
	TotalNodes   int          `json:"total_nodes"`
	HealthyNodes int          `json:"healthy_nodes"`
	BestURL      string       `json:"best_url"`
	BestLatency  int64        `json:"best_latency_ms"`
	Nodes        []NodeStatus `json:"nodes"`
}

type endpoint struct {
	rawURL           string
	parsed           *url.URL
	mu               sync.RWMutex
	healthy          bool
	latencyMs        int64
	headBlock        uint64
	cooldownTill     time.Time
	logsCooldownTill time.Time
	successCnt       atomic.Uint64
	failCnt          atomic.Uint64
}

type Pool struct {
	mu            sync.RWMutex
	endpoints     []*endpoint
	baseTransport *http.Transport
	attemptTimout time.Duration
	rrCounter     atomic.Uint64
}

func mergeEndpoints(urls, defaults []string) []string {
	if len(urls) == 0 {
		out := make([]string, len(defaults))
		copy(out, defaults)
		return UniqueNonEmpty(out)
	}
	// Never mutate caller's backing slice; honor explicitly curated endpoint list.
	out := make([]string, len(urls))
	copy(out, urls)
	return UniqueNonEmpty(out)
}

func NewPool(urls []string, perAttemptTimeoutMs int) (*Pool, error) {
	merged := mergeEndpoints(urls, DefaultBSCHTTPRPCs)
	var eps []*endpoint
	for _, u := range merged {
		parsed, err := url.Parse(u)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			continue
		}
		eps = append(eps, &endpoint{
			rawURL:    u,
			parsed:    parsed,
			healthy:   true,
			latencyMs: 500,
		})
	}
	if len(eps) == 0 {
		return nil, fmt.Errorf("no valid HTTP RPC URLs configured")
	}
	if perAttemptTimeoutMs <= 300 {
		perAttemptTimeoutMs = 1800
	}

	tr := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     60 * time.Second,
	}
	return &Pool{
		endpoints:     eps,
		baseTransport: tr,
		attemptTimout: time.Duration(perAttemptTimeoutMs) * time.Millisecond,
	}, nil
}

func (p *Pool) UpdateEndpoints(urls []string) {
	merged := mergeEndpoints(urls, DefaultBSCHTTPRPCs)
	p.mu.Lock()
	existing := make(map[string]*endpoint, len(p.endpoints))
	for _, ep := range p.endpoints {
		existing[ep.rawURL] = ep
	}
	var next []*endpoint
	for _, u := range merged {
		if ep, ok := existing[u]; ok {
			next = append(next, ep)
			continue
		}
		if parsed, err := url.Parse(u); err == nil && parsed.Host != "" {
			next = append(next, &endpoint{
				rawURL:    u,
				parsed:    parsed,
				healthy:   true,
				latencyMs: 500,
			})
		}
	}
	if len(next) > 0 {
		p.endpoints = next
	}
	p.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		p.ProbeAll(ctx)
	}()
}

func (p *Pool) HTTPClient() *http.Client {
	return &http.Client{
		Transport: p,
		Timeout:   10 * time.Second,
	}
}

func (p *Pool) PrimaryPlaceholderURL() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.endpoints[0].rawURL
}

func (p *Pool) StartHealthMonitor(ctx context.Context) {
	p.ProbeAll(ctx)
	snap := p.Snapshot()
	log.Printf("[RPCPool] Initialized %d/%d healthy BSC RPC nodes | Fastest: %s (%dms)",
		snap.HealthyNodes, snap.TotalNodes, snap.BestURL, snap.BestLatency)

	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.ProbeAll(ctx)
			}
		}
	}()
}

func (p *Pool) ProbeAll(ctx context.Context) {
	p.mu.RLock()
	eps := make([]*endpoint, len(p.endpoints))
	copy(eps, p.endpoints)
	p.mu.RUnlock()

	type probeRes struct {
		ep    *endpoint
		ok    bool
		latMs int64
		block uint64
	}
	results := make([]probeRes, len(eps))
	var wg sync.WaitGroup

	payload := []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`)
	client := &http.Client{
		Transport: p.baseTransport,
		Timeout:   2200 * time.Millisecond,
	}

	for i, ep := range eps {
		wg.Add(1)
		go func(idx int, e *endpoint) {
			defer wg.Done()
			t0 := time.Now()
			pctx, cancel := context.WithTimeout(ctx, 2000*time.Millisecond)
			defer cancel()

			req, err := http.NewRequestWithContext(pctx, http.MethodPost, e.rawURL, bytes.NewReader(payload))
			if err != nil {
				results[idx] = probeRes{ep: e, ok: false}
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("User-Agent", "Mozilla/5.0")

			resp, err := client.Do(req)
			if err != nil {
				results[idx] = probeRes{ep: e, ok: false}
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				results[idx] = probeRes{ep: e, ok: false}
				return
			}
			var rpcResp struct {
				Result string `json:"result"`
			}
			if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&rpcResp); err != nil || !strings.HasPrefix(rpcResp.Result, "0x") {
				results[idx] = probeRes{ep: e, ok: false}
				return
			}
			bn, err := strconv.ParseUint(strings.TrimPrefix(rpcResp.Result, "0x"), 16, 64)
			if err != nil || bn == 0 {
				results[idx] = probeRes{ep: e, ok: false}
				return
			}
			results[idx] = probeRes{
				ep:    e,
				ok:    true,
				latMs: time.Since(t0).Milliseconds(),
				block: bn,
			}
		}(i, ep)
	}
	wg.Wait()

	var maxBlock uint64
	for _, r := range results {
		if r.ok && r.block > maxBlock {
			maxBlock = r.block
		}
	}

	for _, r := range results {
		r.ep.mu.Lock()
		// Node must respond AND not lag > 8 blocks behind cluster head
		if r.ok && (maxBlock == 0 || r.block+8 >= maxBlock) {
			r.ep.healthy = true
			r.ep.latencyMs = r.latMs
			r.ep.headBlock = r.block
		} else {
			r.ep.healthy = false
			if r.latMs > 0 {
				r.ep.latencyMs = r.latMs
			}
		}
		r.ep.mu.Unlock()
	}

	// Sort endpoints using a consistent snapshot so comparator is transitive and race-free.
	type sortItem struct {
		ep      *endpoint
		healthy bool
		latMs   int64
	}
	p.mu.Lock()
	items := make([]sortItem, len(p.endpoints))
	for i, ep := range p.endpoints {
		ep.mu.RLock()
		items[i] = sortItem{ep: ep, healthy: ep.healthy, latMs: ep.latencyMs}
		ep.mu.RUnlock()
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].healthy != items[j].healthy {
			return items[i].healthy
		}
		return items[i].latMs < items[j].latMs
	})
	for i, it := range items {
		p.endpoints[i] = it.ep
	}
	p.mu.Unlock()
}

// RoundTrip implements http.RoundTripper with automatic per-attempt timeout & instant multi-node failover.
func (p *Pool) RoundTrip(req *http.Request) (*http.Response, error) {
	var bodyBytes []byte
	if req.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
	}

	isLogQuery := isEthGetLogsBody(bodyBytes)
	isSendRawTx := isSendRawTxBody(bodyBytes)
	var candidates []*endpoint
	if isLogQuery {
		candidates = p.pickLogCandidates(5)
	} else if isSendRawTx {
		candidates = p.pickCandidates(1) // never silently cross-retry eth_sendRawTransaction after ambiguous send
	} else {
		candidates = p.pickCandidates(3)
	}
	perAttempt := p.attemptTimout
	if isLogQuery && perAttempt < 3500*time.Millisecond {
		perAttempt = 3500 * time.Millisecond
	}
	var lastErr error

	for attempt, ep := range candidates {
		t0 := time.Now()
		attCtx, cancel := context.WithTimeout(req.Context(), perAttempt)

		cloned := req.Clone(attCtx)
		cloned.URL.Scheme = ep.parsed.Scheme
		cloned.URL.Host = ep.parsed.Host
		cloned.URL.Path = ep.parsed.Path
		cloned.URL.RawQuery = ep.parsed.RawQuery
		cloned.Host = ep.parsed.Host
		cloned.Header.Set("User-Agent", "Mozilla/5.0")
		if bodyBytes != nil {
			cloned.Body = io.NopCloser(bytes.NewReader(bodyBytes))
			cloned.ContentLength = int64(len(bodyBytes))
		}

		resp, err := p.baseTransport.RoundTrip(cloned)
		if err != nil {
			cancel()
			if isLogQuery {
				ep.markLogsFailure(2 * time.Minute)
			} else {
				ep.markFailure(15 * time.Second)
			}
			lastErr = fmt.Errorf("rpc %s err: %w", ep.rawURL, err)
			if req.Context().Err() != nil {
				return nil, req.Context().Err()
			}
			continue
		}

		respBody, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		cancel()

		if readErr != nil {
			if isLogQuery {
				ep.markLogsFailure(2 * time.Minute)
			} else {
				ep.markFailure(15 * time.Second)
			}
			lastErr = fmt.Errorf("rpc %s read body: %w", ep.rawURL, readErr)
			if req.Context().Err() != nil {
				return nil, req.Context().Err()
			}
			continue
		}

		badHTTP := resp.StatusCode != http.StatusOK
		retryRPC := isRetryableRPCError(respBody)
		if (badHTTP && resp.StatusCode != http.StatusBadRequest) || retryRPC {
			if isLogQuery {
				// Fast nodes like bsc.rpc.blxrbdn.com (403) and bsc-dataseed (-32005) block eth_getLogs
				// while remaining great for eth_call; only bench them for log queries.
				ep.markLogsFailure(10 * time.Minute)
			} else {
				ep.markFailure(20 * time.Second)
			}
			lastErr = fmt.Errorf("rpc %s rejected/degraded (HTTP %d)", ep.rawURL, resp.StatusCode)
			if attempt < len(candidates)-1 {
				continue
			}
			// Final attempt failed: return response without marking endpoint healthy.
			resp.Body = io.NopCloser(bytes.NewReader(respBody))
			resp.ContentLength = int64(len(respBody))
			return resp, nil
		}

		lat := time.Since(t0).Milliseconds()
		ep.markSuccess(lat, !isLogQuery)

		resp.Body = io.NopCloser(bytes.NewReader(respBody))
		resp.ContentLength = int64(len(respBody))
		return resp, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("all RPC endpoints exhausted")
	}
	return nil, lastErr
}

func (p *Pool) pickCandidates(maxCount int) []*endpoint {
	now := time.Now()
	p.mu.RLock()
	defer p.mu.RUnlock()

	var ready []*endpoint
	var fallback []*endpoint
	for _, ep := range p.endpoints {
		ep.mu.RLock()
		ok := ep.healthy && now.After(ep.cooldownTill)
		ep.mu.RUnlock()
		if ok {
			ready = append(ready, ep)
		} else {
			fallback = append(fallback, ep)
		}
	}

	// Light load-spreading between top 2 fastest nodes if within 90ms of each other
	if len(ready) >= 2 {
		ready[0].mu.RLock()
		l0 := ready[0].latencyMs
		ready[0].mu.RUnlock()
		ready[1].mu.RLock()
		l1 := ready[1].latencyMs
		ready[1].mu.RUnlock()
		if l1-l0 <= 90 && p.rrCounter.Add(1)%3 == 0 {
			ready[0], ready[1] = ready[1], ready[0]
		}
	}

	out := append(ready, fallback...)
	if len(out) > maxCount {
		out = out[:maxCount]
	}
	return out
}

// pickLogCandidates orders endpoints for eth_getLogs queries: known log-capable nodes (e.g. publicnode / private RPCs)
// go first, avoiding bsc-dataseed (-32005 limit exceeded) and blxrbdn (HTTP 403) without hurting eth_call speed.
func (p *Pool) pickLogCandidates(maxCount int) []*endpoint {
	now := time.Now()
	p.mu.RLock()
	defer p.mu.RUnlock()

	var preferred, secondary, fallback []*endpoint
	for _, ep := range p.endpoints {
		ep.mu.RLock()
		ok := ep.healthy && now.After(ep.cooldownTill) && now.After(ep.logsCooldownTill)
		ep.mu.RUnlock()
		if ok {
			if isKnownLogFriendlyURL(ep.rawURL) {
				preferred = append(preferred, ep)
			} else {
				secondary = append(secondary, ep)
			}
		} else {
			fallback = append(fallback, ep)
		}
	}
	out := make([]*endpoint, 0, len(preferred)+len(secondary)+len(fallback))
	out = append(out, preferred...)
	out = append(out, secondary...)
	out = append(out, fallback...)
	if len(out) > maxCount {
		out = out[:maxCount]
	}
	return out
}

func isEthGetLogsBody(body []byte) bool {
	return bytes.Contains(body, []byte(`"eth_getLogs"`))
}

func isSendRawTxBody(body []byte) bool {
	return bytes.Contains(body, []byte(`"eth_sendRawTransaction"`))
}

func isKnownLogFriendlyURL(rawURL string) bool {
	low := strings.ToLower(rawURL)
	if strings.Contains(low, "publicnode.com") {
		return true
	}
	// Known public nodes that block or severely throttle eth_getLogs
	for _, blocked := range []string{"blxrbdn.com", "dataseed", "1rpc.io"} {
		if strings.Contains(low, blocked) {
			return false
		}
	}
	// Custom/paid user RPCs (QuickNode, Alchemy, NodeReal, localhost, etc.) are treated as log-friendly
	return true
}

func (p *Pool) Snapshot() PoolSnapshot {
	now := time.Now()
	p.mu.RLock()
	defer p.mu.RUnlock()

	snap := PoolSnapshot{
		TotalNodes: len(p.endpoints),
		Nodes:      make([]NodeStatus, 0, len(p.endpoints)),
	}
	for _, ep := range p.endpoints {
		ep.mu.RLock()
		inCD := now.Before(ep.cooldownTill)
		healthy := ep.healthy && !inCD
		st := NodeStatus{
			URL:          ep.rawURL,
			Healthy:      healthy,
			InCooldown:   inCD,
			LatencyMs:    ep.latencyMs,
			HeadBlock:    ep.headBlock,
			SuccessCount: ep.successCnt.Load(),
			FailCount:    ep.failCnt.Load(),
		}
		ep.mu.RUnlock()

		if healthy {
			snap.HealthyNodes++
			if snap.BestURL == "" || st.LatencyMs < snap.BestLatency {
				snap.BestURL = st.URL
				snap.BestLatency = st.LatencyMs
			}
		}
		snap.Nodes = append(snap.Nodes, st)
	}
	return snap
}

func (e *endpoint) markFailure(cooldown time.Duration) {
	e.failCnt.Add(1)
	e.mu.Lock()
	e.cooldownTill = time.Now().Add(cooldown)
	e.mu.Unlock()
}

func (e *endpoint) markLogsFailure(cooldown time.Duration) {
	e.mu.Lock()
	e.logsCooldownTill = time.Now().Add(cooldown)
	e.mu.Unlock()
}

func (e *endpoint) markSuccess(latMs int64, updateLatency bool) {
	e.successCnt.Add(1)
	e.mu.Lock()
	if updateLatency {
		if e.latencyMs > 0 {
			e.latencyMs = (e.latencyMs*7 + latMs*3) / 10
		} else {
			e.latencyMs = latMs
		}
	}
	e.healthy = true
	e.mu.Unlock()
}

func isRetryableRPCError(body []byte) bool {
	if !bytes.Contains(body, []byte(`"error"`)) {
		return false
	}
	low := strings.ToLower(string(body))
	// Never retry legitimate EVM execution reverts
	if strings.Contains(low, "revert") || strings.Contains(low, "insufficient") {
		return false
	}
	for _, kw := range []string{
		"limit exceeded",
		"rate limit",
		"too many requests",
		"-32005",
		"timeout",
		"header not found",
		"internal error",
		"service unavailable",
	} {
		if strings.Contains(low, kw) {
			return true
		}
	}
	return false
}

func UniqueNonEmpty(items []string) []string {
	seen := make(map[string]struct{}, len(items))
	var out []string
	for _, raw := range items {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
