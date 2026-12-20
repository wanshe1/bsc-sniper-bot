package trader

import (
	"math"
	"strings"
	"testing"
	"time"
)

func TestTxGuardDailyGasCapAndRefund(t *testing.T) {
	dir := t.TempDir()
	g := newTxGuard(dir)
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	// 1. Reserve 0.002 BNB (within 0.005 default cap when config is 0 -> fail-safe!)
	if err := g.Reserve(t0, 0.002, 0, 0, 0); err != nil {
		t.Fatalf("reserve 1 failed: %v", err)
	}
	// Failed broadcast refunds reservation AND rolls back DailyTxCount
	g.Settle(t0.Add(time.Second), 0.002, 0, false, false, false, 0)
	if st := g.Status(t0.Add(time.Second), 0, 0, 0); st.DailyGasSpentBNB != 0 || st.DailyTxCount != 0 {
		t.Fatalf("expected 0 spent and 0 tx count after failed broadcast refund, got spent=%f count=%d", st.DailyGasSpentBNB, st.DailyTxCount)
	}

	// 2. Confirmed tx settles to actual gas (0.003 actual vs 0.004 reserved)
	if err := g.Reserve(t0.Add(2*time.Second), 0.004, 0.005, 3, 6); err != nil {
		t.Fatalf("reserve 2 failed: %v", err)
	}
	g.Settle(t0.Add(3*time.Second), 0.004, 0.003, true, true, false, 3)
	if st := g.Status(t0.Add(3*time.Second), 0.005, 3, 6); math.Abs(st.DailyGasSpentBNB-0.003) > 1e-9 {
		t.Fatalf("expected 0.003 spent, got %f", st.DailyGasSpentBNB)
	}

	// 3. Another 0.0025 exceeds 0.005 cap -> blocked
	err := g.Reserve(t0.Add(4*time.Second), 0.0025, 0.005, 3, 6)
	if err == nil || !strings.HasPrefix(err.Error(), "TX_GUARD_DAILY_GAS_CAP") {
		t.Fatalf("expected TX_GUARD_DAILY_GAS_CAP, got %v", err)
	}

	// 4. Reload from disk on same day -> cap still enforced!
	g2 := newTxGuard(dir)
	err = g2.Reserve(t0.Add(5*time.Second), 0.0025, 0.005, 3, 6)
	if err == nil || !strings.HasPrefix(err.Error(), "TX_GUARD_DAILY_GAS_CAP") {
		t.Fatalf("expected persisted daily gas cap after reload, got %v", err)
	}

	// 5. Next day -> daily gas resets
	nextDay := t0.Add(24 * time.Hour)
	if err := g2.Reserve(nextDay, 0.0025, 0.005, 3, 6); err != nil {
		t.Fatalf("expected next day gas reset, got %v", err)
	}
}

func TestTxGuardRateLimit(t *testing.T) {
	g := newTxGuard(t.TempDir())
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	for i := 0; i < 6; i++ {
		if err := g.Reserve(t0.Add(time.Duration(i)*time.Second), 0.0001, 0.05, 3, 6); err != nil {
			t.Fatalf("tx %d unexpected error: %v", i, err)
		}
		g.Settle(t0.Add(time.Duration(i)*time.Second), 0.0001, 0.0001, true, true, false, 3)
	}
	if err := g.Reserve(t0.Add(10*time.Second), 0.0001, 0.05, 3, 6); err == nil || !strings.HasPrefix(err.Error(), "TX_GUARD_RATE_LIMIT") {
		t.Fatalf("expected TX_GUARD_RATE_LIMIT, got %v", err)
	}
	// After 61s the first slot expires
	if err := g.Reserve(t0.Add(61*time.Second), 0.0001, 0.05, 3, 6); err != nil {
		t.Fatalf("expected rate limit to clear after 60s, got %v", err)
	}
}

func TestTxGuardConsecRevertsStickyAcrossRestartAndMidnight(t *testing.T) {
	dir := t.TempDir()
	g := newTxGuard(dir)
	t0 := time.Date(2026, 12, 18, 23, 55, 0, 0, time.UTC)

	// 2 reverts, then 1 success -> resets consecutive counter
	for i := 0; i < 2; i++ {
		_ = g.Reserve(t0.Add(time.Duration(i)*time.Second), 0.0001, 0.05, 3, 10)
		g.Settle(t0.Add(time.Duration(i)*time.Second), 0.0001, 0.0001, true, true, true, 3)
	}
	_ = g.Reserve(t0.Add(2*time.Second), 0.0001, 0.05, 3, 10)
	g.Settle(t0.Add(2*time.Second), 0.0001, 0.0001, true, true, false, 3)
	if g.Status(t0.Add(2*time.Second), 0.05, 3, 10).CircuitTripped {
		t.Fatal("should not trip after success broke revert streak")
	}

	// 3 consecutive reverts within 10m -> trips global breaker
	for i := 3; i < 6; i++ {
		if err := g.Reserve(t0.Add(time.Duration(i)*time.Second), 0.0001, 0.05, 3, 10); err != nil {
			t.Fatalf("reserve %d failed early: %v", i, err)
		}
		g.Settle(t0.Add(time.Duration(i)*time.Second), 0.0001, 0.0001, true, true, true, 3)
	}
	err := g.Reserve(t0.Add(10*time.Second), 0.0001, 0.05, 3, 10)
	if err == nil || !strings.HasPrefix(err.Error(), "TX_GUARD_TRIPPED") {
		t.Fatalf("expected TX_GUARD_TRIPPED, got %v", err)
	}

	// Reload from disk after midnight -> still tripped!
	g2 := newTxGuard(dir)
	nextDay := t0.Add(20 * time.Minute)
	err = g2.Reserve(nextDay, 0.0001, 0.05, 3, 10)
	if err == nil || !strings.HasPrefix(err.Error(), "TX_GUARD_TRIPPED") {
		t.Fatalf("expected tripped breaker to survive restart & midnight, got %v", err)
	}

	// Explicit reset clears it
	g2.Reset(false)
	if err := g2.Reserve(nextDay.Add(time.Second), 0.0001, 0.05, 3, 10); err != nil {
		t.Fatalf("expected reserve OK after reset, got %v", err)
	}
}

func TestTxGuardCSTDayBoundaryAndOnTrip(t *testing.T) {
	g := newTxGuard(t.TempDir())
	var trippedReason string
	g.SetOnTrip(func(r string) { trippedReason = r })
	// 2026-12-18 15:59 UTC == 2026-12-18 23:59 CST (UTC+8)
	tBefore := time.Date(2026, 12, 18, 15, 59, 0, 0, time.UTC)
	if err := g.Reserve(tBefore, 0.001, 0.005, 1, 10); err != nil {
		t.Fatalf("reserve failed: %v", err)
	}
	g.Settle(tBefore, 0.001, 0.001, true, true, true, 1)
	if trippedReason == "" {
		t.Fatal("expected onTrip callback to fire")
	}
	// 2 minutes later = 2026-12-19 00:01 CST -> DayKey rotates cleanly to 2026-12-19 while breaker stays sticky
	tAfter := tBefore.Add(2 * time.Minute)
	st := g.Status(tAfter, 0.005, 1, 10)
	if st.DayKey != "2026-12-19" || st.DailyGasSpentBNB != 0 || !st.CircuitTripped {
		t.Fatalf("unexpected CST rollover state: %+v", st)
	}
}

func TestTxGuardReconcileDelayed(t *testing.T) {
	g := newTxGuard(t.TempDir())
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	// Broadcasted but timed out -> reserved 0.002 BNB held conservatively
	if err := g.Reserve(t0, 0.002, 0.005, 2, 6); err != nil {
		t.Fatalf("reserve failed: %v", err)
	}
	g.Settle(t0, 0.002, 0, true, false, false, 2)
	if st := g.Status(t0, 0.005, 2, 6); math.Abs(st.DailyGasSpentBNB-0.002) > 1e-9 || st.ConsecReverts != 0 {
		t.Fatalf("expected held reserve 0.002 and 0 reverts, got %+v", st)
	}

	// Delayed receipt confirms actual gas=0.0005, success
	g.ReconcileDelayed(t0.Add(30*time.Second), 0.002, 0.0005, false, 2)
	if st := g.Status(t0.Add(30*time.Second), 0.005, 2, 6); math.Abs(st.DailyGasSpentBNB-0.0005) > 1e-9 || st.ConsecReverts != 0 {
		t.Fatalf("expected reconciled gas 0.0005, got %+v", st)
	}

	// Delayed revert counts toward ConsecReverts and trips breaker when threshold hit
	var tripped bool
	g.SetOnTrip(func(string) { tripped = true })
	_ = g.Reserve(t0.Add(time.Minute), 0.001, 0.005, 1, 6)
	g.Settle(t0.Add(time.Minute), 0.001, 0, true, false, false, 1)
	g.ReconcileDelayed(t0.Add(90*time.Second), 0.001, 0.0004, true, 1)
	if !tripped || !g.Status(t0.Add(90*time.Second), 0.005, 1, 6).CircuitTripped {
		t.Fatal("expected delayed revert to trip circuit breaker")
	}
}
