package risk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"bsc-sniper-bot/internal/config"
)

func TestFlapIPFSCacheAnd429Backoff(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if r.URL.Path == "/cid-429" {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if n == 1 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"twitter":"https://x.com/test_coin"}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	ev := NewFlapEvaluator(nil, config.DefaultConfig().Flap, srv.URL+"/")

	// First fetch caches result; second fetch hits memory cache without another HTTP call.
	links := ev.fetchIPFSSocials(context.Background(), "cid-ok")
	if len(links) != 1 || hits.Load() != 1 {
		t.Fatalf("expected 1 cached link & 1 hit, got %v hits=%d", links, hits.Load())
	}
	links2 := ev.fetchIPFSSocials(context.Background(), "cid-ok")
	if len(links2) != 1 || hits.Load() != 1 {
		t.Fatalf("expected cache hit with no extra request, got %v hits=%d", links2, hits.Load())
	}

	// HTTP 429 enters 5m cooldown so subsequent CIDs don't hammer the gateway.
	_ = ev.fetchIPFSSocials(context.Background(), "cid-429")
	after429 := hits.Load()
	_ = ev.fetchIPFSSocials(context.Background(), "cid-another")
	if hits.Load() != after429 {
		t.Fatalf("expected 429 backoff to suppress subsequent request (hits %d -> %d)", after429, hits.Load())
	}
}
