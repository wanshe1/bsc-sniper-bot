package position

import (
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/notify"
	"bsc-sniper-bot/internal/trader"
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
		sellFailCount:  make(map[string]int),
		sellNextTryAt:  make(map[string]time.Time),
		notifier:       notify.New(config.TelegramConfig{}),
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

func TestSellFailureAutoCloseAndBackoff(t *testing.T) {
	token := common.HexToAddress("0x92697ef6dad07c9f82ec4e2864e84901e9feac17")
	pos := &types.Position{
		ID:             "catlife-test",
		Token:          token,
		Symbol:         "CATLIFE",
		Platform:       types.PlatformPancakeV2,
		Status:         types.PositionOpen,
		InitialCostBNB: 0.03,
	}
	pos.SetTokenBalance(big.NewInt(1000))
	m := newTestManager(config.PositionConfig{}, pos)
	m.dataDir = t.TempDir()

	// 1st failure -> backoff 5s, stays OPEN
	m.handleSellFailure(pos, big.NewInt(1000), "TIME_STOP", errors.New("SELL_SIM_REVERTED(execution reverted)"))
	if pos.Status != types.PositionOpen {
		t.Fatalf("expected OPEN after 1st failure, got %s", pos.Status)
	}
	if m.sellFailCount[pos.ID] != 1 || m.sellNextTryAt[pos.ID].IsZero() {
		t.Fatalf("expected failCount=1 and backoff set")
	}

	// 2nd failure -> backoff 15s, stays OPEN
	m.handleSellFailure(pos, big.NewInt(1000), "TIME_STOP", errors.New("SELL_SIM_REVERTED(execution reverted)"))
	if pos.Status != types.PositionOpen || m.sellFailCount[pos.ID] != 2 {
		t.Fatalf("expected OPEN + failCount=2 after 2nd failure")
	}

	// 3rd failure -> auto-closed permanently so infinite gas drain is impossible
	m.handleSellFailure(pos, big.NewInt(1000), "TIME_STOP", errors.New("SELL_SIM_REVERTED(execution reverted)"))
	if pos.Status != types.PositionClosed {
		t.Fatalf("expected CLOSED after 3rd failure, got %s", pos.Status)
	}
	if !strings.HasPrefix(pos.CloseReason, "UNSELLABLE_AUTO_CLOSE(3 fails:") {
		t.Fatalf("unexpected close reason: %q", pos.CloseReason)
	}

	// Immediate HONEYPOT_TRAPPED closes on attempt #1
	pos2 := &types.Position{ID: "hp-test", Token: token, Symbol: "HP", Status: types.PositionOpen, InitialCostBNB: 0.03}
	pos2.SetTokenBalance(big.NewInt(1000))
	m.positions[pos2.ID] = pos2
	m.handleSellFailure(pos2, big.NewInt(1000), "EMERGENCY_LP_DROP", errors.New("HONEYPOT_TRAPPED(live sell pre-sim reverted)"))
	if pos2.Status != types.PositionClosed {
		t.Fatalf("expected immediate close on HONEYPOT_TRAPPED, got %s", pos2.Status)
	}

	// Wrapped HONEYPOT_TRAPPED (e.g. from approve before sell) also closes immediately
	pos3 := &types.Position{ID: "hp-wrap", Token: token, Symbol: "HPW", Status: types.PositionOpen, InitialCostBNB: 0.03}
	pos3.SetTokenBalance(big.NewInt(1000))
	m.positions[pos3.ID] = pos3
	m.handleSellFailure(pos3, big.NewInt(1000), "TIME_STOP", errors.New("approve before sell: HONEYPOT_TRAPPED(approve pre-sim reverted)"))
	if pos3.Status != types.PositionClosed {
		t.Fatalf("expected immediate close on wrapped HONEYPOT_TRAPPED, got %s", pos3.Status)
	}
}

func TestSellFailCountPersistenceAndTxGuardBackoff(t *testing.T) {
	dir := t.TempDir()
	token := common.HexToAddress("0x2222222222222222222222222222222222222222")
	pos := &types.Position{ID: "persist-1", Token: token, Symbol: "TST", Status: types.PositionOpen, InitialCostBNB: 0.02}
	pos.SetTokenBalance(big.NewInt(1000))
	m := newTestManager(config.PositionConfig{}, pos)
	m.dataDir = dir

	// TX_GUARD block must NOT increment sellFailCount or close position
	m.handleSellFailure(pos, big.NewInt(1000), "TP1", errors.New("TX_GUARD_DAILY_GAS_CAP(spent=0.005)"))
	if pos.Status != types.PositionOpen || m.sellFailCount[pos.ID] != 0 || pos.SellFailCount != 0 {
		t.Fatalf("TX_GUARD should not count as sell failure or close position")
	}

	// 2 real failures saved to disk
	m.handleSellFailure(pos, big.NewInt(1000), "TP1", errors.New("SELL_SIM_REVERTED(x)"))
	m.handleSellFailure(pos, big.NewInt(1000), "TP1", errors.New("SELL_SIM_REVERTED(x)"))

	// Simulate restart -> loadPositions must restore sellFailCount=2, so 1 more closes it
	m2 := &Manager{
		positions:     make(map[string]*types.Position),
		sellFailCount: make(map[string]int),
		sellNextTryAt: make(map[string]time.Time),
		notifier:      notify.New(config.TelegramConfig{}),
		dataDir:       dir,
	}
	m2.loadPositions()
	if m2.sellFailCount["persist-1"] != 2 {
		t.Fatalf("expected restored sellFailCount=2, got %d", m2.sellFailCount["persist-1"])
	}
	m2.handleSellFailure(m2.positions["persist-1"], big.NewInt(1000), "TP1", errors.New("SELL_SIM_REVERTED(x)"))
	if m2.positions["persist-1"].Status != types.PositionClosed {
		t.Fatalf("expected 3rd failure after restart to auto-close position")
	}
}

func TestCleanupClosedLockedClearsMaps(t *testing.T) {
	token := common.HexToAddress("0x3333333333333333333333333333333333333333")
	pos := &types.Position{ID: "cl-1", Token: token, Symbol: "CL", Status: types.PositionOpen, InitialCostBNB: 0.02}
	m := newTestManager(config.PositionConfig{}, pos)
	m.dataDir = t.TempDir()
	m.lpDropCount = map[string]int{"cl-1": 1}
	m.sellWin[token] = []sellTick{{ts: time.Now(), bnb: 0.1}}
	m.lastUrgentEval[token] = time.Now()
	m.forceExit[token] = "TEST"
	m.markClosed(pos, "DONE")
	if len(m.sellWin) != 0 || len(m.lastUrgentEval) != 0 || len(m.forceExit) != 0 || len(m.lpDropCount) != 0 {
		t.Fatalf("expected closed position tracking maps cleaned up")
	}
}

func TestRegisterBuyDedupsByTxHash(t *testing.T) {
	token := common.HexToAddress("0x4444444444444444444444444444444444444444")
	m := &Manager{
		positions:       make(map[string]*types.Position),
		sellingIDs:      make(map[string]bool),
		pendingSellIDs:  make(map[string]bool),
		lastUrgentEval:  make(map[common.Address]time.Time),
		forceExit:       make(map[common.Address]string),
		sellWin:         make(map[common.Address][]sellTick),
		sellFailCount:   make(map[string]int),
		sellNextTryAt:   make(map[string]time.Time),
		lpDropCount:     make(map[string]int),
		notifier:        notify.New(config.TelegramConfig{}),
		dataDir:         t.TempDir(),
	}
	sig := &types.TokenSignal{Token: token, Symbol: "DEDUP", Platform: types.PlatformFlap, Strategy: types.StrategyFlapHotLeader}
	rep := &types.RiskReport{Score: 85, LiquidityBNB: 6.0}
	buyRes := &trader.BuyResult{TokensReceived: big.NewInt(1000), CostBNB: 0.03, GasBNB: 0.0001, TxHash: "0xabc123"}

	p1 := m.RegisterBuy(sig, rep, buyRes, false)
	p2 := m.RegisterBuy(sig, rep, buyRes, false)
	if p1.ID != p2.ID || len(m.positions) != 1 {
		t.Fatalf("expected deduplicated position on same BuyTxHash, got %d positions", len(m.positions))
	}
}
