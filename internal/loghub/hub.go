package loghub

import (
	"bytes"
	"os"
	"strings"
	"sync"
	"time"

	"bsc-sniper-bot/internal/types"
)

type SignalFeedItem struct {
	Timestamp time.Time          `json:"timestamp"`
	Signal    *types.TokenSignal `json:"signal"`
	Report    *types.RiskReport  `json:"report"`
	Action    string             `json:"action"` // BOUGHT | REJECTED | SKIPPED | DISCOVERED
}

type Hub struct {
	mu          sync.RWMutex
	logs        []string
	maxLogs     int
	signals     []SignalFeedItem
	maxSignals  int
	totalSigs   int
	passedSigs  int
	rejectedSig int
	subscribers map[chan string]struct{}
}

func NewHub(maxLogs, maxSignals int) *Hub {
	if maxLogs <= 0 {
		maxLogs = 300
	}
	if maxSignals <= 0 {
		maxSignals = 150
	}
	return &Hub{
		logs:        make([]string, 0, maxLogs),
		maxLogs:     maxLogs,
		signals:     make([]SignalFeedItem, 0, maxSignals),
		maxSignals:  maxSignals,
		subscribers: make(map[chan string]struct{}),
	}
}

// Write implements io.Writer so standard Go log package streams to both stdout and WebUI.
func (h *Hub) Write(p []byte) (n int, err error) {
	_, _ = os.Stdout.Write(p)
	lines := strings.Split(string(bytes.TrimRight(p, "\r\n")), "\n")

	h.mu.Lock()
	for _, ln := range lines {
		ln = strings.TrimSpace(ln)
		if ln == "" {
			continue
		}
		if len(h.logs) >= h.maxLogs {
			copy(h.logs, h.logs[1:])
			h.logs[len(h.logs)-1] = ln
		} else {
			h.logs = append(h.logs, ln)
		}
		for ch := range h.subscribers {
			select {
			case ch <- ln:
			default:
			}
		}
	}
	h.mu.Unlock()
	return len(p), nil
}

func (h *Hub) RecentLogs(limit int) []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if limit <= 0 || limit > len(h.logs) {
		limit = len(h.logs)
	}
	out := make([]string, limit)
	copy(out, h.logs[len(h.logs)-limit:])
	return out
}

func (h *Hub) ClearLogs() {
	h.mu.Lock()
	h.logs = h.logs[:0]
	h.mu.Unlock()
}

func (h *Hub) PushSignalFeed(sig *types.TokenSignal, rep *types.RiskReport, action string) {
	item := SignalFeedItem{
		Timestamp: time.Now(),
		Signal:    sig,
		Report:    rep,
		Action:    action,
	}
	h.mu.Lock()
	h.totalSigs++
	if action == "BOUGHT" {
		h.passedSigs++
	} else if action == "REJECTED" {
		h.rejectedSig++
	}
	if len(h.signals) >= h.maxSignals {
		copy(h.signals, h.signals[1:])
		h.signals[len(h.signals)-1] = item
	} else {
		h.signals = append(h.signals, item)
	}
	h.mu.Unlock()
}

func (h *Hub) RecentSignals(limit int) []SignalFeedItem {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if limit <= 0 || limit > len(h.signals) {
		limit = len(h.signals)
	}
	// Return newest first for UI display
	out := make([]SignalFeedItem, 0, limit)
	for i := len(h.signals) - 1; i >= len(h.signals)-limit; i-- {
		out = append(out, h.signals[i])
	}
	return out
}

func (h *Hub) SignalStats() (total, passed, rejected int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.totalSigs, h.passedSigs, h.rejectedSig
}

func (h *Hub) SubscribeLogs() chan string {
	ch := make(chan string, 64)
	h.mu.Lock()
	h.subscribers[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *Hub) UnsubscribeLogs(ch chan string) {
	h.mu.Lock()
	delete(h.subscribers, ch)
	close(ch)
	h.mu.Unlock()
}
