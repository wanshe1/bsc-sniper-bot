package rpcpool

import (
	"context"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

func TestPoolFailoverOnHTTP403AndLogRouting(t *testing.T) {
	var srv1Logs, srv1Blocks, srv2Logs atomic.Int32

	// srv1 simulates bsc.rpc.blxrbdn.com: fast for eth_blockNumber, HTTP 403 Forbidden for eth_getLogs.
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"eth_getLogs"`) {
			srv1Logs.Add(1)
			http.Error(w, "403 Forbidden: Request forbidden by administrative rules.", http.StatusForbidden)
			return
		}
		srv1Blocks.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1000"}`))
	}))
	defer srv1.Close()

	// srv2 simulates publicnode: supports both eth_blockNumber and eth_getLogs.
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), `"eth_getLogs"`) {
			srv2Logs.Add(1)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":[]}`))
			return
		}
		time.Sleep(15 * time.Millisecond) // slightly slower so srv1 stays #1 for regular calls
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1000"}`))
	}))
	defer srv2.Close()

	pool, err := NewPool([]string{srv1.URL, srv2.URL}, 1500)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	// Strip default public endpoints so test is completely isolated
	pool.mu.Lock()
	pool.endpoints = pool.endpoints[:2]
	pool.mu.Unlock()

	ctx := context.Background()
	pool.ProbeAll(ctx)

	raw, err := rpc.DialHTTPWithClient(pool.PrimaryPlaceholderURL(), pool.HTTPClient())
	if err != nil {
		t.Fatalf("DialHTTPWithClient: %v", err)
	}
	defer raw.Close()
	cli := ethclient.NewClient(raw)

	// 1st eth_getLogs: srv1 returns 403 -> pool must failover to srv2 and bench srv1 for logs only.
	if _, err := cli.FilterLogs(ctx, ethereum.FilterQuery{FromBlock: big.NewInt(1), ToBlock: big.NewInt(10)}); err != nil {
		t.Fatalf("1st FilterLogs failed: %v", err)
	}
	if srv2Logs.Load() != 1 {
		t.Fatalf("expected srv2 to handle 1st eth_getLogs, got %d", srv2Logs.Load())
	}

	// 2nd eth_getLogs: must go straight to srv2 without hitting srv1 again.
	beforeSrv1Logs := srv1Logs.Load()
	if _, err := cli.FilterLogs(ctx, ethereum.FilterQuery{FromBlock: big.NewInt(1), ToBlock: big.NewInt(10)}); err != nil {
		t.Fatalf("2nd FilterLogs failed: %v", err)
	}
	if srv1Logs.Load() != beforeSrv1Logs {
		t.Fatalf("expected srv1 to stay benched for logs, hit count %d -> %d", beforeSrv1Logs, srv1Logs.Load())
	}

	// Regular eth_blockNumber should still use fast srv1 (not poisoned by log failure).
	beforeSrv1Blocks := srv1Blocks.Load()
	if _, err := cli.BlockNumber(ctx); err != nil {
		t.Fatalf("BlockNumber failed: %v", err)
	}
	if srv1Blocks.Load() <= beforeSrv1Blocks {
		t.Fatalf("expected fast srv1 to still handle eth_blockNumber")
	}
}

// TestPoolLiveEthGetLogs verifies real BSC Mainnet eth_getLogs succeeds through rpcpool even when
// bsc-dataseed / blxrbdn are faster on eth_blockNumber.
func TestPoolLiveEthGetLogs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := NewPool(nil, 1800)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	pool.ProbeAll(ctx)
	raw, err := rpc.DialHTTPWithClient(pool.PrimaryPlaceholderURL(), pool.HTTPClient())
	if err != nil {
		t.Fatalf("DialHTTPWithClient: %v", err)
	}
	defer raw.Close()
	cli := ethclient.NewClient(raw)
	head, err := cli.BlockNumber(ctx)
	if err != nil {
		t.Skipf("live BSC RPC unavailable: %v", err)
	}
	logs, err := cli.FilterLogs(ctx, ethereum.FilterQuery{
		FromBlock: new(big.Int).SetUint64(head - 300),
		ToBlock:   new(big.Int).SetUint64(head),
		Addresses: []common.Address{common.HexToAddress("0x6f81aad86ea1022c46dbd474cf8aa231637875ea")},
	})
	if err != nil {
		t.Fatalf("live rpcpool FilterLogs(300 blocks) failed: %v", err)
	}
	t.Logf("live rpcpool FilterLogs OK (head=%d, logs=%d, bestRegular=%s)", head, len(logs), pool.Snapshot().BestURL)
}

func TestMergeEndpointsNoAliasAndCurated(t *testing.T) {
	orig := make([]string, 1, 4)
	orig[0] = "https://custom.example"
	merged := mergeEndpoints(orig, DefaultBSCHTTPRPCs)
	if len(merged) != 1 || merged[0] != "https://custom.example" {
		t.Fatalf("expected curated list without defaults, got %v", merged)
	}
	if len(orig) != 1 || cap(orig) != 4 {
		t.Fatalf("caller slice mutated unexpectedly")
	}
	def := mergeEndpoints(nil, DefaultBSCHTTPRPCs)
	if len(def) != len(DefaultBSCHTTPRPCs) {
		t.Fatalf("expected defaults when urls empty, got %d", len(def))
	}
}
