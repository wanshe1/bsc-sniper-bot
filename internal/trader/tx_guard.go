package trader

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	DefaultMaxDailyGasBNB     = 0.005 // hard daily gas cap across ALL live txs (~15 normal roundtrips at 0.4 Gwei)
	DefaultMaxConsecReverts   = 3     // trip global live circuit breaker after 3 consecutive reverts within 10m
	DefaultMaxLiveTxPerMinute = 6     // hard broadcast rate limit per 60s sliding window

	revertWindow    = 10 * time.Minute
	rateLimitWindow = 60 * time.Second
	txGuardFileName = "tx_guard.json"
)

var guardCST = time.FixedZone("CST", 8*3600)

// TxGuardStatus is the JSON snapshot exposed in /api/overview.
type TxGuardStatus struct {
	DayKey           string     `json:"day_key"`
	DailyGasSpentBNB float64    `json:"daily_gas_spent_bnb"`
	MaxDailyGasBNB   float64    `json:"max_daily_gas_bnb"`
	DailyTxCount     int        `json:"daily_tx_count"`
	DailyRevertCount int        `json:"daily_revert_count"`
	ConsecReverts    int        `json:"consec_reverts"`
	MaxConsecReverts int        `json:"max_consec_reverts"`
	RecentTxLast60s  int        `json:"recent_tx_last_60s"`
	MaxTxPerMinute   int        `json:"max_tx_per_minute"`
	CircuitTripped   bool       `json:"circuit_tripped"`
	TripReason       string     `json:"trip_reason,omitempty"`
	TrippedAt        *time.Time `json:"tripped_at,omitempty"`
}

type txGuardState struct {
	DayKey           string     `json:"day_key"`
	DailyGasSpentBNB float64    `json:"daily_gas_spent_bnb"`
	DailyTxCount     int        `json:"daily_tx_count"`
	DailyRevertCount int        `json:"daily_revert_count"`
	ConsecReverts    int        `json:"consec_reverts"`
	CircuitTripped   bool       `json:"circuit_tripped"`
	TripReason       string     `json:"trip_reason,omitempty"`
	TrippedAt        *time.Time `json:"tripped_at,omitempty"`
	RecentBroadcasts []int64    `json:"recent_broadcasts,omitempty"` // unix ms (last 60s)
	RecentReverts    []int64    `json:"recent_reverts,omitempty"`    // unix ms (last 10m)
}

// txGuard is a persistent, fail-safe global safety gate seated directly inside Executor.sendAndConfirm.
// No live transaction (buy, sell, approve, or unwrap) can be signed or broadcast without passing it.
type txGuard struct {
	mu        sync.Mutex
	statePath string
	state     txGuardState
	onTrip    func(reason string)
}

func (g *txGuard) SetOnTrip(fn func(reason string)) {
	g.mu.Lock()
	g.onTrip = fn
	g.mu.Unlock()
}

func newTxGuard(dataDir string) *txGuard {
	g := &txGuard{}
	if dataDir != "" {
		g.SetDataDir(dataDir)
	}
	return g
}

func (g *txGuard) SetDataDir(dataDir string) {
	if dataDir == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.statePath = filepath.Join(dataDir, txGuardFileName)
	raw, err := os.ReadFile(g.statePath)
	if err != nil {
		return
	}
	var st txGuardState
	if err := json.Unmarshal(raw, &st); err != nil {
		log.Printf("[WARN] Could not parse %s: %v", g.statePath, err)
		return
	}
	g.state = st
	if g.state.CircuitTripped {
		log.Printf("[CRITICAL] Restored TRIPPED tx_guard from disk: %s (live broadcasts blocked until reset)", g.state.TripReason)
	}
}

func effectiveGuardLimits(maxDailyGas float64, maxConsecReverts, maxPerMin int) (float64, int, int) {
	if maxDailyGas <= 0 {
		maxDailyGas = DefaultMaxDailyGasBNB
	}
	if maxConsecReverts <= 0 {
		maxConsecReverts = DefaultMaxConsecReverts
	}
	if maxPerMin <= 0 {
		maxPerMin = DefaultMaxLiveTxPerMinute
	}
	return maxDailyGas, maxConsecReverts, maxPerMin
}

func (g *txGuard) rotateAndPruneLocked(now time.Time) {
	day := now.In(guardCST).Format("2006-01-02")
	if g.state.DayKey != day {
		g.state.DayKey = day
		g.state.DailyGasSpentBNB = 0
		g.state.DailyTxCount = 0
		g.state.DailyRevertCount = 0
		// Note: a revert-triggered circuit breaker remains sticky across midnight until explicitly reset.
	}
	rateCut := now.Add(-rateLimitWindow).UnixMilli()
	keptB := g.state.RecentBroadcasts[:0]
	for _, ts := range g.state.RecentBroadcasts {
		if ts >= rateCut {
			keptB = append(keptB, ts)
		}
	}
	g.state.RecentBroadcasts = keptB

	revCut := now.Add(-revertWindow).UnixMilli()
	keptR := g.state.RecentReverts[:0]
	for _, ts := range g.state.RecentReverts {
		if ts >= revCut {
			keptR = append(keptR, ts)
		}
	}
	g.state.RecentReverts = keptR
}

func (g *txGuard) saveLocked() {
	if g.statePath == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(g.statePath), 0o755); err != nil {
		return
	}
	raw, err := json.MarshalIndent(g.state, "", "  ")
	if err != nil {
		return
	}
	tmp := g.statePath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, g.statePath)
}

// Reserve atomically verifies all global safety limits and tentatively reserves reservedGasBNB.
// Call Settle once broadcast/receipt finishes.
func (g *txGuard) Reserve(now time.Time, reservedGasBNB, cfgMaxDailyGas float64, cfgMaxConsecReverts, cfgMaxPerMin int) error {
	if reservedGasBNB < 0 {
		reservedGasBNB = 0
	}
	maxDailyGas, _, maxPerMin := effectiveGuardLimits(cfgMaxDailyGas, cfgMaxConsecReverts, cfgMaxPerMin)

	g.mu.Lock()
	defer g.mu.Unlock()
	g.rotateAndPruneLocked(now)

	if g.state.CircuitTripped {
		return fmt.Errorf("TX_GUARD_TRIPPED(%s)", g.state.TripReason)
	}
	if g.state.DailyGasSpentBNB+reservedGasBNB > maxDailyGas {
		return fmt.Errorf("TX_GUARD_DAILY_GAS_CAP(spent=%.5f + est=%.5f > cap=%.5f BNB)",
			g.state.DailyGasSpentBNB, reservedGasBNB, maxDailyGas)
	}
	if len(g.state.RecentBroadcasts) >= maxPerMin {
		return fmt.Errorf("TX_GUARD_RATE_LIMIT(%d/%d live txs in 60s)", len(g.state.RecentBroadcasts), maxPerMin)
	}

	g.state.DailyGasSpentBNB += reservedGasBNB
	g.state.DailyTxCount++
	g.state.RecentBroadcasts = append(g.state.RecentBroadcasts, now.UnixMilli())
	g.saveLocked()
	return nil
}

// Settle reconciles reserved gas against actual receipt gas and trips the global breaker on repeated reverts.
func (g *txGuard) Settle(now time.Time, reservedGasBNB, actualGasBNB float64, broadcasted, gotReceipt, reverted bool, cfgMaxConsecReverts int) {
	_, maxConsec, _ := effectiveGuardLimits(0, cfgMaxConsecReverts, 0)
	dailyRevertCap := maxConsec * 2

	g.mu.Lock()
	var tripAlert string
	g.rotateAndPruneLocked(now)

	if !broadcasted {
		g.state.DailyGasSpentBNB -= reservedGasBNB
		if g.state.DailyGasSpentBNB < 0 {
			g.state.DailyGasSpentBNB = 0
		}
		if g.state.DailyTxCount > 0 {
			g.state.DailyTxCount--
		}
	} else if gotReceipt {
		g.state.DailyGasSpentBNB += (actualGasBNB - reservedGasBNB)
		if g.state.DailyGasSpentBNB < 0 {
			g.state.DailyGasSpentBNB = 0
		}
	}
	// If broadcasted && !gotReceipt (timeout), keep reservedGasBNB counted conservatively.

	if reverted {
		g.state.DailyRevertCount++
		g.state.ConsecReverts++
		g.state.RecentReverts = append(g.state.RecentReverts, now.UnixMilli())
		if !g.state.CircuitTripped {
			if g.state.ConsecReverts >= maxConsec && len(g.state.RecentReverts) >= maxConsec {
				t := now
				g.state.CircuitTripped = true
				g.state.TripReason = fmt.Sprintf("CONSEC_REVERTS(%d consecutive on-chain reverts within 10m)", g.state.ConsecReverts)
				g.state.TrippedAt = &t
				tripAlert = g.state.TripReason
				log.Printf("[CRITICAL] [TxGuard] Global live circuit breaker TRIPPED: %s", g.state.TripReason)
			} else if g.state.DailyRevertCount >= dailyRevertCap {
				t := now
				g.state.CircuitTripped = true
				g.state.TripReason = fmt.Sprintf("DAILY_REVERT_CAP(%d on-chain reverts today >= %d)", g.state.DailyRevertCount, dailyRevertCap)
				g.state.TrippedAt = &t
				tripAlert = g.state.TripReason
				log.Printf("[CRITICAL] [TxGuard] Global live circuit breaker TRIPPED: %s", g.state.TripReason)
			}
		}
	} else if gotReceipt {
		g.state.ConsecReverts = 0
	}

	onTrip := g.onTrip
	g.saveLocked()
	g.mu.Unlock()
	if tripAlert != "" && onTrip != nil {
		onTrip(tripAlert)
	}
}

// ReconcileDelayed updates a previously timed-out broadcast (where reservedGasBNB was held conservatively)
// once its on-chain receipt finally arrives.
func (g *txGuard) ReconcileDelayed(now time.Time, reservedGasBNB, actualGasBNB float64, reverted bool, cfgMaxConsecReverts int) {
	_, maxConsec, _ := effectiveGuardLimits(0, cfgMaxConsecReverts, 0)
	dailyRevertCap := maxConsec * 2

	g.mu.Lock()
	var tripAlert string
	g.rotateAndPruneLocked(now)

	g.state.DailyGasSpentBNB += (actualGasBNB - reservedGasBNB)
	if g.state.DailyGasSpentBNB < 0 {
		g.state.DailyGasSpentBNB = 0
	}
	if reverted {
		g.state.DailyRevertCount++
		g.state.ConsecReverts++
		g.state.RecentReverts = append(g.state.RecentReverts, now.UnixMilli())
		if !g.state.CircuitTripped {
			if g.state.ConsecReverts >= maxConsec && len(g.state.RecentReverts) >= maxConsec {
				t := now
				g.state.CircuitTripped = true
				g.state.TripReason = fmt.Sprintf("CONSEC_REVERTS(%d consecutive on-chain reverts within 10m)", g.state.ConsecReverts)
				g.state.TrippedAt = &t
				tripAlert = g.state.TripReason
				log.Printf("[CRITICAL] [TxGuard] Global live circuit breaker TRIPPED (delayed receipt): %s", g.state.TripReason)
			} else if g.state.DailyRevertCount >= dailyRevertCap {
				t := now
				g.state.CircuitTripped = true
				g.state.TripReason = fmt.Sprintf("DAILY_REVERT_CAP(%d on-chain reverts today >= %d)", g.state.DailyRevertCount, dailyRevertCap)
				g.state.TrippedAt = &t
				tripAlert = g.state.TripReason
				log.Printf("[CRITICAL] [TxGuard] Global live circuit breaker TRIPPED (delayed receipt): %s", g.state.TripReason)
			}
		}
	} else {
		g.state.ConsecReverts = 0
	}

	onTrip := g.onTrip
	g.saveLocked()
	g.mu.Unlock()
	if tripAlert != "" && onTrip != nil {
		onTrip(tripAlert)
	}
}

func (g *txGuard) Reset(resetDailyGas bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.state.CircuitTripped = false
	g.state.TripReason = ""
	g.state.TrippedAt = nil
	g.state.ConsecReverts = 0
	g.state.RecentReverts = nil
	g.state.RecentBroadcasts = nil
	if resetDailyGas {
		g.state.DailyGasSpentBNB = 0
		g.state.DailyTxCount = 0
		g.state.DailyRevertCount = 0
		g.state.DayKey = time.Now().In(guardCST).Format("2006-01-02")
	}
	g.saveLocked()
	log.Printf("[TxGuard] Reset executed (resetDailyGas=%v)", resetDailyGas)
}

func (g *txGuard) Status(now time.Time, cfgMaxDailyGas float64, cfgMaxConsecReverts, cfgMaxPerMin int) TxGuardStatus {
	maxDailyGas, maxConsec, maxPerMin := effectiveGuardLimits(cfgMaxDailyGas, cfgMaxConsecReverts, cfgMaxPerMin)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.rotateAndPruneLocked(now)
	var trippedAt *time.Time
	if g.state.TrippedAt != nil {
		t := *g.state.TrippedAt
		trippedAt = &t
	}
	return TxGuardStatus{
		DayKey:           g.state.DayKey,
		DailyGasSpentBNB: g.state.DailyGasSpentBNB,
		MaxDailyGasBNB:   maxDailyGas,
		DailyTxCount:     g.state.DailyTxCount,
		DailyRevertCount: g.state.DailyRevertCount,
		ConsecReverts:    g.state.ConsecReverts,
		MaxConsecReverts: maxConsec,
		RecentTxLast60s:  len(g.state.RecentBroadcasts),
		MaxTxPerMinute:   maxPerMin,
		CircuitTripped:   g.state.CircuitTripped,
		TripReason:       g.state.TripReason,
		TrippedAt:        trippedAt,
	}
}
