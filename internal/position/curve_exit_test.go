package position

import (
	"strings"
	"testing"
	"time"

	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
)

func newTestManager(cfg config.PositionConfig, pos *types.Position) *Manager {
	return &Manager{
		cfg:            cfg,
		positions:      map[string]*types.Position{pos.ID: pos},
		sellingIDs:     make(map[string]bool),
		lastUrgentEval: make(map[common.Address]time.Time),
		urgentEvalCh:   make(chan common.Address, 32),
		forceExit:      make(map[common.Address]string),
		sellWin:        make(map[common.Address][]sellTick),
	}
}

// TestCurveBurstDumpTurkeyCoin replays the exact on-chain sell sequence of TurkeyCoin (2026-11-27,
// blocks #135960063-#135960066, peak reserve 3.62 BNB) and expects a forced exit after the 5th sell.
func TestCurveBurstDumpTurkeyCoin(t *testing.T) {
	token := common.HexToAddress("0xc1e79e107e6300cbfd26a9dd1cd06f900e287777")
	pos := &types.Position{ID: "p1", Token: token, Platform: types.PlatformFlap, Status: types.PositionOpen,
		InitialPoolBNB: 3.42, PeakPoolBNB: 3.62}
	m := newTestManager(config.PositionConfig{CurveSingleSellExitPct: 15, CurveBurstSellExitPct: 18}, pos)

	sells := []float64{0.2099, 0.2145, 0.0870, 0.1044, 0.0800, 0.0180}
	triggeredAt := -1
	for i, s := range sells {
		m.NotifyFlapTrade(token, false, s)
		if _, ok := m.forceExit[token]; ok && triggeredAt < 0 {
			triggeredAt = i
		}
	}
	if triggeredAt != 4 {
		t.Fatalf("expected burst exit at 5th sell (idx 4), got %d (%v)", triggeredAt, m.forceExit)
	}
	if !strings.HasPrefix(m.forceExit[token], "CURVE_BURST_DUMP") {
		t.Fatalf("unexpected reason %q", m.forceExit[token])
	}
}

func TestCurveSingleWhaleSell(t *testing.T) {
	token := common.HexToAddress("0x1111111111111111111111111111111111111111")
	pos := &types.Position{ID: "p2", Token: token, Platform: types.PlatformFlap, Status: types.PositionOpen,
		InitialPoolBNB: 4.0, PeakPoolBNB: 5.0}
	m := newTestManager(config.PositionConfig{CurveSingleSellExitPct: 15, CurveBurstSellExitPct: 18}, pos)
	m.NotifyFlapTrade(token, false, 0.40) // 8%: no exit
	if _, ok := m.forceExit[token]; ok {
		t.Fatal("8% sell should not force exit")
	}
	m.sellWin[token] = nil
	m.NotifyFlapTrade(token, false, 0.80) // 16%: whale exit
	if !strings.HasPrefix(m.forceExit[token], "CURVE_WHALE_SELL") {
		t.Fatalf("expected CURVE_WHALE_SELL, got %q", m.forceExit[token])
	}
}

func TestHardTimeCapAndPrincipalRecovery(t *testing.T) {
	entry := time.Date(2026, 12, 4, 5, 30, 0, 0, time.UTC)
	if shouldHardTimeCap(entry, 20, entry.Add(19*time.Minute+59*time.Second)) {
		t.Fatal("should not trigger before 20m")
	}
	if !shouldHardTimeCap(entry, 20, entry.Add(20*time.Minute)) {
		t.Fatal("should trigger at 20m")
	}
	if shouldHardTimeCap(entry, 0, entry.Add(60*time.Minute)) {
		t.Fatal("0 should disable hard time cap")
	}
	// Verify default TP0 (10%, 30%) + TP1 (38%, 80% of remaining) recovers > 105% of cost before moonbag exposure.
	cfg := config.DefaultConfig().Position
	recovered := cfg.TP0SellRatio*(1+cfg.TP0Pct/100.0) + (1-cfg.TP0SellRatio)*cfg.TP1SellRatio*(1+cfg.TP1Pct/100.0)
	if recovered < 1.05 {
		t.Fatalf("TP0+TP1 recovered only %.3f of cost, want >= 1.05", recovered)
	}
}
