package position

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/notify"
	"bsc-sniper-bot/internal/risk"
	"bsc-sniper-bot/internal/trader"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
)

var cstZone = time.FixedZone("CST", 8*3600)

type PortfolioStats struct {
	OpenCount         int     `json:"open_count"`
	MaxOpenPositions  int     `json:"max_open_positions"`
	ClosedCount       int     `json:"closed_count"`
	WinCount          int     `json:"win_count"`
	WinRatePct        float64 `json:"win_rate_pct"`
	RealizedNetBNB    float64 `json:"realized_net_bnb"`
	TodayRealizedBNB  float64 `json:"today_realized_bnb"`
	UnrealizedNetBNB  float64 `json:"unrealized_net_bnb"`
	DailyTargetBNB    float64 `json:"daily_target_bnb"`
	DailyMaxLossBNB   float64 `json:"daily_max_loss_bnb"`
	DailyCircuitState string  `json:"daily_circuit_state"` // ACTIVE | DAILY_TP_REACHED | DAILY_SL_TRIGGERED
}

type PortfolioSnapshot struct {
	Stats           PortfolioStats      `json:"stats"`
	OpenPositions   []*types.Position   `json:"open_positions"`
	ClosedPositions []*types.Position   `json:"closed_positions"`
	RecentTrades    []types.TradeRecord `json:"recent_trades"`
}

type Manager struct {
	cfgMu        sync.RWMutex
	cfg          config.PositionConfig
	hotExit      config.HotExitConfig
	dataDir      string
	executor     *trader.Executor
	flapEval     *risk.FlapEvaluator
	fourMemeEval *risk.FourMemeEvaluator
	pancakeEval  *risk.PancakeEvaluator
	notifier     *notify.Notifier
	gradCh       <-chan types.FlapGraduationEvent

	mu                 sync.RWMutex
	positions          map[string]*types.Position
	inFlightTokens     map[common.Address]bool
	inFlightSymbols    map[string]bool
	sellingIDs         map[string]bool
	pendingSellIDs     map[string]bool // sells broadcast whose receipt timed out and are reconciling asynchronously
	lastNotifiedDayKey string
	lastUrgentEval     map[common.Address]time.Time
	urgentEvalCh       chan common.Address
	forceExit          map[common.Address]string // token -> reason (single whale sell on inner curve)
	sellWin            map[common.Address][]sellTick
	sellFailCount      map[string]int       // posID -> consecutive failed sell attempts (hard cap prevents infinite gas drain)
	sellNextTryAt      map[string]time.Time // posID -> earliest next automatic sell attempt
	lpDropCount        map[string]int       // posID -> consecutive confirmed low-LP reads
}

type sellTick struct {
	ts  time.Time
	bnb float64
}

func NewManager(
	cfg config.PositionConfig,
	dataDir string,
	executor *trader.Executor,
	flapEval *risk.FlapEvaluator,
	fourMemeEval *risk.FourMemeEvaluator,
	pancakeEval *risk.PancakeEvaluator,
	notifier *notify.Notifier,
	gradCh <-chan types.FlapGraduationEvent,
) (*Manager, error) {
	if dataDir == "" {
		dataDir = "./data"
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir data_dir: %w", err)
	}
	m := &Manager{
		cfg:             cfg,
		dataDir:         dataDir,
		executor:        executor,
		flapEval:        flapEval,
		fourMemeEval:    fourMemeEval,
		pancakeEval:     pancakeEval,
		notifier:        notifier,
		gradCh:          gradCh,
		positions:       make(map[string]*types.Position),
		inFlightTokens:  make(map[common.Address]bool),
		inFlightSymbols: make(map[string]bool),
		sellingIDs:      make(map[string]bool),
		pendingSellIDs:  make(map[string]bool),
		lastUrgentEval:  make(map[common.Address]time.Time),
		urgentEvalCh:    make(chan common.Address, 32),
		forceExit:       make(map[common.Address]string),
		sellWin:         make(map[common.Address][]sellTick),
		sellFailCount:   make(map[string]int),
		sellNextTryAt:   make(map[string]time.Time),
		lpDropCount:     make(map[string]int),
	}
	m.loadPositions()
	return m, nil
}

func (m *Manager) UpdateConfig(cfg config.PositionConfig) {
	m.cfgMu.Lock()
	m.cfg = cfg
	m.cfgMu.Unlock()
}

func (m *Manager) UpdateHotExitConfig(cfg config.HotExitConfig) {
	m.cfgMu.Lock()
	m.hotExit = cfg
	m.cfgMu.Unlock()
}

func (m *Manager) getConfig() config.PositionConfig {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.cfg
}

// effectiveConfigFor returns the dedicated fast +30%~50% scalp exit profile for hot-chase positions,
// or the standard position config for early-momentum / new-pool positions.
func (m *Manager) effectiveConfigFor(strategy types.StrategyType) config.PositionConfig {
	m.cfgMu.RLock()
	base := m.cfg
	hot := m.hotExit
	m.cfgMu.RUnlock()
	if !strategy.IsHotChase() || hot.TP2Pct <= 0 {
		return base
	}
	base.TP0Pct = 0 // hot-chase uses TP1(+25% sell 50%) + TP2(+45% full exit)
	base.TP0SellRatio = 0
	base.TP1Pct = hot.TP1Pct
	base.TP1SellRatio = hot.TP1SellRatio
	base.TP2Pct = hot.TP2Pct
	base.HardStopLossPct = hot.HardStopLossPct
	base.BreakevenActivatePct = hot.BreakevenActivatePct
	base.BreakevenFloorPct = hot.BreakevenFloorPct
	base.TrailingActivatePct = hot.TrailingActivatePct
	base.TrailingDrawdownPct = hot.TrailingDrawdownPct
	base.MaxHoldMinutes = hot.MaxHoldMinutes
	return base
}

func (m *Manager) Start(ctx context.Context) {
	cfg := m.getConfig()
	pollMs := cfg.PollIntervalMs
	if pollMs < 350 {
		pollMs = 750
	}
	go m.graduationListener(ctx)
	go m.monitorLoop(ctx, time.Duration(pollMs)*time.Millisecond)
}

// NotifyFlapTrade wakes up position monitoring immediately when a live WSS trade hits an open Flap position
// (any sell >= 0.12 BNB or big buy >= 0.50 BNB), cutting exit reaction latency from 1.5s to <200ms.
func (m *Manager) NotifyFlapTrade(token common.Address, isBuy bool, bnb float64) {
	if !isBuy && bnb >= 0.01 {
		m.trackCurveSell(token, bnb)
	}
	if isBuy && bnb < 0.50 {
		return
	}
	if !isBuy && bnb < 0.12 {
		return
	}
	now := time.Now()
	m.mu.Lock()
	var isOpenFlap bool
	for _, p := range m.positions {
		if p.Status != types.PositionClosed && p.Token == token && (p.Platform == types.PlatformFlap || p.Platform == types.PlatformFourMeme) && !m.sellingIDs[p.ID] {
			isOpenFlap = true
			break
		}
	}
	if !isOpenFlap {
		m.mu.Unlock()
		return
	}
	if last, ok := m.lastUrgentEval[token]; ok && now.Sub(last) < 350*time.Millisecond {
		m.mu.Unlock()
		return
	}
	m.lastUrgentEval[token] = now
	m.mu.Unlock()

	select {
	case m.urgentEvalCh <- token:
	default:
	}
}

// trackCurveSell records every inner-curve sell against an open Flap / Four.meme position and forces an
// immediate full exit on (a) one whale sell >= CurveSingleSellExitPct of peak reserve, or (b) a coordinated
// multi-wallet dump totalling >= CurveBurstSellExitPct within 3 seconds (TurkeyCoin: 6 sells / 0.71 BNB = 19.6% in 1.4s).
func (m *Manager) trackCurveSell(token common.Address, bnb float64) {
	cfg := m.getConfig()
	if cfg.CurveSingleSellExitPct <= 0 && cfg.CurveBurstSellExitPct <= 0 {
		return
	}
	now := time.Now()
	forced := false
	m.mu.Lock()
	for _, p := range m.positions {
		if p.Status == types.PositionClosed || p.Token != token || m.sellingIDs[p.ID] ||
			(p.Platform != types.PlatformFlap && p.Platform != types.PlatformFourMeme) {
			continue
		}
		ref := p.PeakPoolBNB
		if p.InitialPoolBNB > ref {
			ref = p.InitialPoolBNB
		}
		if ref <= 0 {
			break
		}
		win := m.sellWin[token][:0]
		for _, s := range m.sellWin[token] {
			if now.Sub(s.ts) <= 3*time.Second {
				win = append(win, s)
			}
		}
		win = append(win, sellTick{ts: now, bnb: bnb})
		m.sellWin[token] = win
		var sum float64
		for _, s := range win {
			sum += s.bnb
		}
		if _, exists := m.forceExit[token]; !exists {
			if cfg.CurveSingleSellExitPct > 0 && bnb/ref*100.0 >= cfg.CurveSingleSellExitPct {
				m.forceExit[token] = fmt.Sprintf("CURVE_WHALE_SELL(%.2f BNB = %.1f%% of %.2f peak res)", bnb, bnb/ref*100.0, ref)
				forced = true
			} else if cfg.CurveBurstSellExitPct > 0 && len(win) >= 2 && sum/ref*100.0 >= cfg.CurveBurstSellExitPct {
				m.forceExit[token] = fmt.Sprintf("CURVE_BURST_DUMP(%d sells %.2f BNB = %.1f%% of %.2f peak res in 3s)", len(win), sum, sum/ref*100.0, ref)
				forced = true
			}
		}
		if forced {
			m.lastUrgentEval[token] = now
		}
		break
	}
	m.mu.Unlock()
	if forced {
		select {
		case m.urgentEvalCh <- token:
		default:
		}
	}
}

// TryReserveOpen atomically checks limits/cooldowns/circuit-breakers and reserves an in-flight buy slot
// so concurrent signalWorkers cannot over-buy past MaxOpenPositions or buy duplicate symbols simultaneously.
func (m *Manager) TryReserveOpen(token common.Address, symbol string) (func(), bool, string) {
	cfg := m.getConfig()
	normSym := strings.ToUpper(strings.TrimSpace(symbol))
	cooldownDur := time.Duration(cfg.SymbolCooldownMinutes) * time.Minute
	todayKey := time.Now().In(cstZone).Format("2006-01-02")

	m.mu.Lock()
	if m.inFlightTokens[token] {
		m.mu.Unlock()
		return nil, false, "BUY_ALREADY_IN_FLIGHT"
	}
	if normSym != "" && m.inFlightSymbols[normSym] {
		m.mu.Unlock()
		return nil, false, fmt.Sprintf("SYMBOL_BUY_IN_FLIGHT(%s)", symbol)
	}

	openCnt := len(m.inFlightTokens)
	var todayRealized float64
	for _, p := range m.positions {
		pSym := strings.ToUpper(strings.TrimSpace(p.Symbol))
		if p.Status == types.PositionClosed {
			if p.ClosedAt != nil && p.ClosedAt.In(cstZone).Format("2006-01-02") == todayKey {
				todayRealized += (p.RealizedBNB - p.InitialCostBNB)
			}
			refTime := p.EntryTime
			if p.ClosedAt != nil {
				refTime = *p.ClosedAt
			}
			if normSym != "" && pSym == normSym && cooldownDur > 0 && time.Since(refTime) < cooldownDur {
				m.mu.Unlock()
				return nil, false, fmt.Sprintf("COPYCAT_SYMBOL_COOLDOWN(%s)", symbol)
			}
			continue
		}
		openCnt++
		if p.Token == token {
			m.mu.Unlock()
			return nil, false, "ALREADY_HOLDING_TOKEN"
		}
		if normSym != "" && pSym == normSym {
			m.mu.Unlock()
			return nil, false, fmt.Sprintf("DUPLICATE_ACTIVE_SYMBOL(%s)", symbol)
		}
	}

	notifiedKey := m.lastNotifiedDayKey
	if cfg.DailyTakeProfitBNB > 0 && todayRealized >= cfg.DailyTakeProfitBNB {
		alertKey := todayKey + ":TP"
		shouldNotify := notifiedKey != alertKey
		if shouldNotify {
			m.lastNotifiedDayKey = alertKey
		}
		m.mu.Unlock()
		if shouldNotify {
			m.notifier.Send(
				"🎉 今日盈利目标已达成，自动止盈收工！",
				fmt.Sprintf("今日已落袋净赚 +%.4f BNB (>= 目标 %.4f BNB)，已自动暂停开新仓保护果实！", todayRealized, cfg.DailyTakeProfitBNB),
			)
		}
		return nil, false, fmt.Sprintf("DAILY_TP_REACHED(+%.4f >= %.4f BNB)", todayRealized, cfg.DailyTakeProfitBNB)
	}

	if cfg.DailyMaxLossBNB > 0 && todayRealized <= -cfg.DailyMaxLossBNB {
		alertKey := todayKey + ":SL"
		shouldNotify := notifiedKey != alertKey
		if shouldNotify {
			m.lastNotifiedDayKey = alertKey
		}
		m.mu.Unlock()
		if shouldNotify {
			m.notifier.Send(
				"🛡️ 今日最大回撤熔断已触发！",
				fmt.Sprintf("今日累计净回撤 %.4f BNB (触及熔断线 -%.4f BNB)，今日自动停手休整！", todayRealized, cfg.DailyMaxLossBNB),
			)
		}
		return nil, false, fmt.Sprintf("DAILY_MAX_LOSS_BREAKER(%.4f <= -%.4f BNB)", todayRealized, cfg.DailyMaxLossBNB)
	}

	if cfg.MaxOpenPositions > 0 && openCnt >= cfg.MaxOpenPositions {
		m.mu.Unlock()
		return nil, false, fmt.Sprintf("MAX_OPEN_POSITIONS_REACHED(%d)", cfg.MaxOpenPositions)
	}

	m.inFlightTokens[token] = true
	if normSym != "" {
		m.inFlightSymbols[normSym] = true
	}
	m.mu.Unlock()

	var once sync.Once
	release := func() {
		once.Do(func() {
			m.mu.Lock()
			delete(m.inFlightTokens, token)
			if normSym != "" {
				delete(m.inFlightSymbols, normSym)
			}
			m.mu.Unlock()
		})
	}
	return release, true, ""
}

func (m *Manager) RegisterBuy(sig *types.TokenSignal, rep *types.RiskReport, buyRes *trader.BuyResult, dryRun bool) *types.Position {
	if buyRes != nil && buyRes.TxHash != "" {
		m.mu.RLock()
		for _, existing := range m.positions {
			if existing.BuyTxHash == buyRes.TxHash {
				m.mu.RUnlock()
				return existing
			}
		}
		m.mu.RUnlock()
	}
	now := time.Now()
	pos := &types.Position{
		ID:               fmt.Sprintf("pos-%s-%d", sig.Token.Hex()[2:8], now.UnixMilli()),
		Token:            sig.Token,
		Name:             sig.Name,
		Symbol:           sig.Symbol,
		Platform:         sig.Platform,
		Strategy:         sig.Strategy,
		Pool:             sig.Pool,
		V3Fee:            sig.V3Fee,
		Status:           types.PositionOpen,
		DryRun:           dryRun,
		EntryTime:        now,
		InitialCostBNB:   buyRes.CostBNB,
		RemainingCostBNB: buyRes.CostBNB,
		InitialTokensStr: buyRes.TokensReceived.String(),
		TokenBalanceStr:  buyRes.TokensReceived.String(),
		LastValueBNB:     buyRes.CostBNB - buyRes.GasBNB,
		InitialPoolBNB:   rep.LiquidityBNB,
		PeakPoolBNB:      rep.LiquidityBNB,
		BuyTaxBps:        rep.BuyTaxBps,
		SellTaxBps:       rep.SellTaxBps,
		BuyGas:           rep.BuyGas,
		SellGas:          rep.SellGas,
		IsFlapGraduated:  sig.IsFlapGraduated,
		LastSimCheckUnix: now.Unix(),
		BuyTxHash:        buyRes.TxHash,
	}

	m.mu.Lock()
	m.positions[pos.ID] = pos
	delete(m.forceExit, pos.Token) // never inherit a stale whale-sell flag from a previous position
	delete(m.sellWin, pos.Token)
	m.savePositionsLocked()
	m.mu.Unlock()

	m.appendTradeLog(types.TradeRecord{
		Timestamp:   now,
		PositionID:  pos.ID,
		Side:        "BUY",
		DryRun:      dryRun,
		Platform:    sig.Platform,
		Strategy:    sig.Strategy,
		Token:       sig.Token,
		Symbol:      sig.Symbol,
		AmountBNB:   buyRes.CostBNB,
		TokenAmount: buyRes.TokensReceived.String(),
		TxHash:      buyRes.TxHash,
		Reason:      string(sig.Strategy),
		RiskScore:   rep.Score,
	})

	modeTag := "LIVE"
	if dryRun {
		modeTag = "STRICT-SIM"
	}
	m.notifier.Send(
		fmt.Sprintf("BUY [%s] %s (%s)", modeTag, sig.Symbol, sig.Platform),
		fmt.Sprintf("Strategy: %s | Cost: %.4f BNB | Score: %d | Tax: %d/%d bps | LPBurn: %.0f%% | Token: %s",
			sig.Strategy, buyRes.CostBNB, rep.Score, rep.BuyTaxBps, rep.SellTaxBps, rep.LPBurnedPct, sig.Token.Hex()),
	)
	return pos
}

// ReconcilePendingBuy keeps the reserved slot open & monitors a timed-out buy tx in the background.
// If the tx later confirms on-chain, the position is automatically registered and managed by TP/SL.
func (m *Manager) ReconcilePendingBuy(
	sig *types.TokenSignal,
	rep *types.RiskReport,
	te *trader.ReceiptTimeoutError,
	releaseSlot func(),
	onConfirmed func(*types.Position),
	onFailed func(string),
) {
	log.Printf("[CRITICAL] Buy receipt timeout for %s (%s) tx=%s — holding slot & reconciling for up to 3m (will NOT duplicate-buy)",
		sig.Symbol, sig.Token.Hex(), te.TxHash)
	go func() {
		defer releaseSlot()
		rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer rcancel()
		status, buyRes, rErr := m.executor.ReconcileBuyReceipt(rctx, te)
		switch status {
		case "confirmed":
			pos := m.RegisterBuy(sig, rep, buyRes, false)
			log.Printf("[Position] Reconciled late buy %s tx=%s cost=%.4f BNB — now managed by TP/SL!",
				sig.Symbol, te.TxHash, buyRes.CostBNB)
			if onConfirmed != nil {
				onConfirmed(pos)
			}
		case "reverted":
			log.Printf("[Position] Late buy receipt REVERTED on-chain for %s tx=%s", sig.Symbol, te.TxHash)
			if onFailed != nil {
				onFailed(fmt.Sprintf("late buy reverted on-chain: %s", te.TxHash))
			}
		default:
			msg := fmt.Sprintf("buy receipt still unknown after 3m: %s (%v)", te.TxHash, rErr)
			log.Printf("[CRITICAL] Manual check required for %s (%s): %s", sig.Symbol, sig.Token.Hex(), msg)
			m.notifier.Send(
				fmt.Sprintf("BUY RECEIPT TIMEOUT [%s]", sig.Symbol),
				fmt.Sprintf("Tx %s 广播后 3 分钟仍未查到回执，已保留防重锁并释放槽位，请立即链上核对是否成交！Token: %s", te.TxHash, sig.Token.Hex()),
			)
			if onFailed != nil {
				onFailed(msg)
			}
		}
	}()
}

func (m *Manager) ManualSell(ctx context.Context, posID string, ratio float64, emergency bool) (*trader.SellResult, error) {
	if ratio <= 0 || ratio > 1.0 {
		ratio = 1.0
	}
	m.mu.RLock()
	pos, ok := m.positions[posID]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("未找到持仓 ID: %s", posID)
	}
	if pos.Status == types.PositionClosed {
		return nil, errors.New("该持仓已平仓")
	}

	tokBal := pos.TokenBalance()
	if tokBal.Sign() <= 0 {
		return nil, errors.New("当前代币余额为 0")
	}

	closeAll := ratio >= 0.999
	sellAmt := new(big.Int).Set(tokBal)
	if !closeAll {
		bps := int64(ratio * 10000)
		sellAmt.Mul(sellAmt, big.NewInt(bps))
		sellAmt.Div(sellAmt, big.NewInt(10000))
	}
	reason := fmt.Sprintf("MANUAL_SELL(%.0f%%)", ratio*100)
	if emergency {
		reason = "MANUAL_EMERGENCY_EXIT"
	}
	m.mu.Lock()
	delete(m.sellNextTryAt, pos.ID)
	m.mu.Unlock()
	return m.executeExitWithResult(ctx, pos, sellAmt, closeAll, reason, emergency)
}

func (m *Manager) Snapshot(tradeLimit int) PortfolioSnapshot {
	cfg := m.getConfig()
	todayKey := time.Now().In(cstZone).Format("2006-01-02")

	m.mu.RLock()
	openList := make([]*types.Position, 0)
	closedList := make([]*types.Position, 0)
	var stats PortfolioStats
	stats.MaxOpenPositions = cfg.MaxOpenPositions
	stats.DailyTargetBNB = cfg.DailyTakeProfitBNB
	stats.DailyMaxLossBNB = cfg.DailyMaxLossBNB
	stats.DailyCircuitState = "ACTIVE"

	for _, p := range m.positions {
		cp := *p
		if p.Status == types.PositionClosed {
			closedList = append(closedList, &cp)
			stats.ClosedCount++
			net := p.RealizedBNB - p.InitialCostBNB
			stats.RealizedNetBNB += net
			if p.ClosedAt != nil && p.ClosedAt.In(cstZone).Format("2006-01-02") == todayKey {
				stats.TodayRealizedBNB += net
			}
			if net > 0 {
				stats.WinCount++
			}
		} else {
			openList = append(openList, &cp)
			stats.OpenCount++
			stats.UnrealizedNetBNB += (p.RealizedBNB + p.LastValueBNB - p.InitialCostBNB)
		}
	}
	m.mu.RUnlock()

	if cfg.DailyTakeProfitBNB > 0 && stats.TodayRealizedBNB >= cfg.DailyTakeProfitBNB {
		stats.DailyCircuitState = "DAILY_TP_REACHED"
	} else if cfg.DailyMaxLossBNB > 0 && stats.TodayRealizedBNB <= -cfg.DailyMaxLossBNB {
		stats.DailyCircuitState = "DAILY_SL_TRIGGERED"
	}

	if stats.ClosedCount > 0 {
		stats.WinRatePct = (float64(stats.WinCount) / float64(stats.ClosedCount)) * 100.0
	}

	sort.Slice(openList, func(i, j int) bool {
		return openList[i].EntryTime.After(openList[j].EntryTime)
	})
	sort.Slice(closedList, func(i, j int) bool {
		return closedList[i].EntryTime.After(closedList[j].EntryTime)
	})
	if len(closedList) > 60 {
		closedList = closedList[:60]
	}

	return PortfolioSnapshot{
		Stats:           stats,
		OpenPositions:   openList,
		ClosedPositions: closedList,
		RecentTrades:    m.readRecentTrades(tradeLimit),
	}
}

func (m *Manager) ResetDryRunData() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, p := range m.positions {
		if p.DryRun {
			delete(m.positions, id)
		}
	}
	m.savePositionsLocked()

	existing := m.readRecentTrades(5000)
	f, err := os.OpenFile(m.tradesFilePath(), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	for i := len(existing) - 1; i >= 0; i-- {
		if !existing[i].DryRun {
			if line, err := json.Marshal(existing[i]); err == nil {
				_, _ = f.Write(append(line, '\n'))
			}
		}
	}
	log.Println("[Position] Cleared all DRY-RUN paper trading positions & trade logs")
	return nil
}

func (m *Manager) graduationListener(ctx context.Context) {
	if m.gradCh == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-m.gradCh:
			poolAddr := ev.Pool
			if poolAddr == chainabi.ZeroAddr && m.fourMemeEval != nil {
				pctx, pcancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				poolAddr = m.fourMemeEval.QueryPancakeV2Pair(pctx, ev.Token)
				pcancel()
			}
			type gradAlert struct{ title, body string }
			var alerts []gradAlert
			m.mu.Lock()
			for _, pos := range m.positions {
				if pos.Status != types.PositionClosed && pos.Token == ev.Token {
					platName := string(pos.Platform)
					pos.Platform = types.PlatformPancakeV2
					if poolAddr != chainabi.ZeroAddr {
						pos.Pool = poolAddr
					}
					pos.IsFlapGraduated = true
					pos.InitialPoolBNB = chainabi.WeiToBNB(ev.ETHAmount)
					pos.PeakPoolBNB = pos.InitialPoolBNB
					delete(m.lpDropCount, pos.ID)
					m.savePositionsLocked()
					alerts = append(alerts, gradAlert{
						title: fmt.Sprintf("%s GRADUATED: %s", platName, pos.Symbol),
						body: fmt.Sprintf("Token %s migrated to DEX pool %s (%.2f BNB seeded)",
							pos.Token.Hex(), pos.Pool.Hex(), pos.InitialPoolBNB),
					})
				}
			}
			m.mu.Unlock()
			for _, a := range alerts {
				m.notifier.Send(a.title, a.body)
			}
		}
	}
}

func (m *Manager) monitorLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	statusTicker := time.NewTicker(30 * time.Second)
	defer statusTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case tok := <-m.urgentEvalCh:
			m.evaluateToken(ctx, tok)
		case <-ticker.C:
			m.evaluateAllOpen(ctx)
		case <-statusTicker.C:
			m.logPortfolioSummary()
		}
	}
}

func (m *Manager) evaluateToken(ctx context.Context, token common.Address) {
	m.mu.RLock()
	var matched []*types.Position
	for _, p := range m.positions {
		if p.Status != types.PositionClosed && p.Token == token {
			matched = append(matched, p)
		}
	}
	m.mu.RUnlock()
	for _, pos := range matched {
		m.evaluatePosition(ctx, pos)
	}
}

func (m *Manager) evaluateAllOpen(ctx context.Context) {
	m.mu.RLock()
	var openList []*types.Position
	for _, p := range m.positions {
		if p.Status != types.PositionClosed {
			openList = append(openList, p)
		}
	}
	m.mu.RUnlock()

	for _, pos := range openList {
		go m.evaluatePosition(ctx, pos)
	}
}

func (m *Manager) evaluatePosition(ctx context.Context, pos *types.Position) {
	now := time.Now()
	m.mu.RLock()
	if pos.Status == types.PositionClosed || m.sellingIDs[pos.ID] || m.pendingSellIDs[pos.ID] {
		m.mu.RUnlock()
		return
	}
	if nextTry, ok := m.sellNextTryAt[pos.ID]; ok && now.Before(nextTry) {
		m.mu.RUnlock()
		return
	}
	m.mu.RUnlock()

	cfg := m.effectiveConfigFor(pos.Strategy)
	tokBal := pos.TokenBalance()
	if tokBal.Sign() <= 0 {
		m.markClosed(pos, "ZERO_TOKEN_BALANCE")
		return
	}

	// 0. Forced exit flagged by real-time WSS trade (single whale sell on Flap / Four.meme curve)
	m.mu.Lock()
	forceReason, forced := m.forceExit[pos.Token]
	if forced {
		delete(m.forceExit, pos.Token)
	}
	m.mu.Unlock()
	if forced {
		_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, forceReason, true)
		return
	}

	// 1A. DEX Pool Liquidity Drop Check (ignores RPC errors; requires 2 consecutive confirmed drops)
	if pos.Pool != chainabi.ZeroAddr && cfg.EmergencyLPDropPct > 0 {
		cctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		curPoolBNB, lpErr := m.pancakeEval.QueryPoolWBNBChecked(cctx, pos.Pool)
		cancel()
		if lpErr == nil {
			m.mu.Lock()
			if curPoolBNB > pos.PeakPoolBNB {
				pos.PeakPoolBNB = curPoolBNB
			}
			refPool := pos.PeakPoolBNB
			if pos.InitialPoolBNB > refPool {
				refPool = pos.InitialPoolBNB
			}
			triggered := false
			dropPct := 0.0
			if refPool > 0 {
				dropPct = ((refPool - curPoolBNB) / refPool) * 100.0
				if dropPct >= cfg.EmergencyLPDropPct {
					if m.lpDropCount == nil {
						m.lpDropCount = make(map[string]int)
					}
					m.lpDropCount[pos.ID]++
					if m.lpDropCount[pos.ID] >= 2 {
						triggered = true
						delete(m.lpDropCount, pos.ID)
						if curPoolBNB < 0.05 {
							pos.LastValueBNB = 0
							pos.LastPnlPct = ((pos.RealizedBNB - pos.InitialCostBNB) / pos.InitialCostBNB) * 100.0
						}
					}
				} else {
					delete(m.lpDropCount, pos.ID)
				}
			}
			m.mu.Unlock()

			if triggered {
				_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("EMERGENCY_LP_DROP(-%.1f%%)", dropPct), true)
				return
			}
		}
	}

	// 1B. Flap Bonding Curve Reserve Whale-Dump Check & Auto-Graduation Handoff
	if pos.Platform == types.PlatformFlap && m.flapEval != nil {
		fctx, fcancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		st, ferr := m.flapEval.QueryTokenStateV8(fctx, pos.Token)
		fcancel()
		if ferr == nil && st != nil {
			if st.Status >= 2 && st.Pool != chainabi.ZeroAddr {
				m.mu.Lock()
				pos.Platform = types.PlatformPancakeV2
				pos.Pool = st.Pool
				pos.IsFlapGraduated = true
				pos.InitialPoolBNB = 0
				pos.PeakPoolBNB = 0
				delete(m.lpDropCount, pos.ID)
				m.savePositionsLocked()
				m.mu.Unlock()
				log.Printf("[Position] %s auto-switched from Flap curve to graduated DEX pool %s", pos.Symbol, st.Pool.Hex())
			} else if st.Status == 1 {
				curResBNB := chainabi.WeiToBNB(st.Reserve)
				m.mu.Lock()
				if curResBNB > pos.PeakPoolBNB {
					pos.PeakPoolBNB = curResBNB
				}
				peakRes := pos.PeakPoolBNB
				if pos.InitialPoolBNB > peakRes {
					peakRes = pos.InitialPoolBNB
				}
				m.mu.Unlock()

				if peakRes >= 1.5 && cfg.FlapReserveDropPct > 0 {
					dropPct := ((peakRes - curResBNB) / peakRes) * 100.0
					if dropPct >= cfg.FlapReserveDropPct {
						_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("FLAP_WHALE_DUMP(res -%.1f%%)", dropPct), true)
						return
					}
				}
			}
		}
	}

	// 1C. Four.meme Bonding Curve Reserve Whale-Dump Check & Auto-Graduation Handoff
	if pos.Platform == types.PlatformFourMeme && m.fourMemeEval != nil {
		fctx, fcancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		info, ferr := m.fourMemeEval.QueryTokenInfo(fctx, pos.Token)
		fcancel()
		if ferr == nil && info != nil {
			if info.LiquidityAdded {
				pctx, pcancel := context.WithTimeout(ctx, 1200*time.Millisecond)
				pair := m.fourMemeEval.QueryPancakeV2Pair(pctx, pos.Token)
				pcancel()
				m.mu.Lock()
				pos.Platform = types.PlatformPancakeV2
				if pair != chainabi.ZeroAddr {
					pos.Pool = pair
				}
				pos.IsFlapGraduated = true
				pos.InitialPoolBNB = 0
				pos.PeakPoolBNB = 0
				delete(m.lpDropCount, pos.ID)
				m.savePositionsLocked()
				m.mu.Unlock()
				log.Printf("[Position] %s auto-switched from Four.meme curve to graduated DEX pool %s", pos.Symbol, pair.Hex())
			} else if info.Funds != nil {
				curResBNB := chainabi.WeiToBNB(info.Funds)
				m.mu.Lock()
				if curResBNB > pos.PeakPoolBNB {
					pos.PeakPoolBNB = curResBNB
				}
				peakRes := pos.PeakPoolBNB
				if pos.InitialPoolBNB > peakRes {
					peakRes = pos.InitialPoolBNB
				}
				m.mu.Unlock()

				if peakRes >= 1.5 && cfg.FlapReserveDropPct > 0 {
					dropPct := ((peakRes - curResBNB) / peakRes) * 100.0
					if dropPct >= cfg.FlapReserveDropPct {
						_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("FOURMEME_WHALE_DUMP(res -%.1f%%)", dropPct), true)
						return
					}
				}
			}
		}
	}

	// 2. Periodic live honeypot, dynamic sell-tax & real-wallet blacklist pre-check (every 15s for real wallet)
	nowUnix := time.Now().Unix()
	if pos.Platform != types.PlatformFlap && pos.Platform != types.PlatformFourMeme && !pos.IsFlapGraduated && nowUnix-pos.LastSimCheckUnix >= 6 {
		sctx, scancel := context.WithTimeout(ctx, 2200*time.Millisecond)
		simRes, simErr := m.pancakeEval.QuickSimCheck(sctx, pos.Platform, pos.Token, pos.V3Fee)
		scancel()
		liveWarn := ""
		if !pos.DryRun && nowUnix-pos.LastSimCheckUnix >= 12 {
			pctx, pcancel := context.WithTimeout(ctx, 1800*time.Millisecond)
			if pErr := m.executor.PreCheckLiveSell(pctx, pos, tokBal); pErr != nil {
				liveWarn = pErr.Error()
			}
			pcancel()
		}
		m.mu.Lock()
		pos.LastSimCheckUnix = nowUnix
		m.mu.Unlock()
		if liveWarn != "" {
			log.Printf("[WARN] Real-wallet sell pre-check reverted for %s: %s", pos.Symbol, liveWarn)
			m.notifier.Send(
				fmt.Sprintf("WALLET SELL PRE-CHECK WARN [%s]", pos.Symbol),
				fmt.Sprintf("真实钱包零Gas卖出预检 revert（疑似定向黑名单/限制交易）: %s", liveWarn),
			)
		}
		if simErr == nil && simRes != nil {
			if !simRes.CanSell {
				m.recordHoneypotRugLoss(pos, tokBal, fmt.Sprintf("DELAYED_HONEYPOT_RUG(%s)", simRes.FailReason))
				return
			}
			m.mu.Lock()
			if simRes.SellTaxBps != pos.SellTaxBps {
				log.Printf("[StrictSim] %s dynamic sell tax changed on-chain: %d -> %d bps", pos.Symbol, pos.SellTaxBps, simRes.SellTaxBps)
				pos.SellTaxBps = simRes.SellTaxBps
			}
			if simRes.SellGasUsed > 0 {
				pos.SellGas = simRes.SellGasUsed
			}
			m.mu.Unlock()
		}
	}

	// 3. Quote live unrealized BNB value
	qctx, cancel := context.WithTimeout(ctx, 1800*time.Millisecond)
	quotedWei, err := m.executor.QuoteSellBNB(qctx, pos.Platform, pos.Token, pos.V3Fee, tokBal)
	cancel()
	if err != nil || quotedWei == nil {
		return
	}

	netWei := new(big.Int).Set(quotedWei)
	if pos.Platform != types.PlatformFlap && pos.Platform != types.PlatformFourMeme && pos.SellTaxBps > 0 && pos.SellTaxBps < 10000 {
		netWei.Mul(netWei, big.NewInt(int64(10000-pos.SellTaxBps)))
		netWei.Div(netWei, big.NewInt(10000))
	}
	unrealizedBNB := chainabi.WeiToBNB(netWei)

	m.mu.Lock()
	remCost := pos.RemainingCostBNB
	if remCost <= 0 {
		remCost = pos.InitialCostBNB
	}
	// bagPnlPct measures the pure price multiple of the currently held tokens (undiluted by TP1 cash!)
	bagPnlPct := ((unrealizedBNB - remCost) / remCost) * 100.0
	// totalPnlPct measures overall portfolio ROI including realized TP1 cash
	totalPnlPct := ((pos.RealizedBNB + unrealizedBNB - pos.InitialCostBNB) / pos.InitialCostBNB) * 100.0

	pos.LastValueBNB = unrealizedBNB
	pos.LastPnlPct = totalPnlPct
	if totalPnlPct > pos.PeakPnlPct {
		pos.PeakPnlPct = totalPnlPct
	}
	if bagPnlPct > pos.PeakBagPnlPct {
		pos.PeakBagPnlPct = bagPnlPct
	}
	peakBagPnl := pos.PeakBagPnlPct
	tp1Done := pos.TP1Done
	tp0Done := pos.TP0Done
	m.mu.Unlock()

	// 4. Hard Stop-Loss (prior to TP1 principal recovery)
	if !tp1Done && bagPnlPct <= cfg.HardStopLossPct {
		_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("HARD_STOP_LOSS(%.1f%%)", bagPnlPct), true)
		return
	}

	// 5. Take-Profit 2 (Full Exit on Remaining Bag Multiple)
	if cfg.TP2Pct > 0 && bagPnlPct >= cfg.TP2Pct {
		_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("TP2_TARGET(+%.1f%%)", bagPnlPct), false)
		return
	}

	// 6. Take-Profit 1 (Partial Exit to Recover Principal)
	if !tp1Done && cfg.TP1Pct > 0 && bagPnlPct >= cfg.TP1Pct {
		ratioBps := int64(cfg.TP1SellRatio * 10000)
		sellPart := new(big.Int).Mul(tokBal, big.NewInt(ratioBps))
		sellPart.Div(sellPart, big.NewInt(10000))
		if sellPart.Sign() > 0 {
			fullClose := ratioBps >= 9999
			_, _ = m.executeExitWithResult(ctx, pos, sellPart, fullClose, fmt.Sprintf("TP1_PRINCIPAL_OUT(+%.1f%%)", bagPnlPct), false)
			return
		}
	}

	// 6B. Take-Profit 0 (early small partial lock, before TP1 range most tokens never reach)
	if !tp0Done && !tp1Done && cfg.TP0Pct > 0 && cfg.TP0SellRatio > 0 && cfg.TP0SellRatio < 1 && bagPnlPct >= cfg.TP0Pct {
		ratioBps := int64(cfg.TP0SellRatio * 10000)
		sellPart := new(big.Int).Mul(tokBal, big.NewInt(ratioBps))
		sellPart.Div(sellPart, big.NewInt(10000))
		if sellPart.Sign() > 0 {
			_, _ = m.executeExitWithResult(ctx, pos, sellPart, false, fmt.Sprintf("TP0_PARTIAL_LOCK(+%.1f%%)", bagPnlPct), false)
			return
		}
	}

	// 7. Undiluted Trailing Stop-Loss from Remaining-Bag Peak
	if cfg.TrailingActivatePct > 0 && peakBagPnl >= cfg.TrailingActivatePct {
		drawdown := peakBagPnl - bagPnlPct
		if drawdown >= cfg.TrailingDrawdownPct {
			_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("TRAILING_STOP(bagPeak=+%.1f%%,now=%+.1f%%)", peakBagPnl, bagPnlPct), false)
			return
		}
	}

	// 7B. Breakeven Profit Lock: once bag gained >= BreakevenActivatePct (e.g. +14%), never let it turn into a loss!
	if !tp1Done && cfg.BreakevenActivatePct > 0 && peakBagPnl >= cfg.BreakevenActivatePct && bagPnlPct <= cfg.BreakevenFloorPct {
		_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("BREAKEVEN_PROTECT(peak=+%.1f%%,now=%+.1f%%)", peakBagPnl, bagPnlPct), false)
		return
	}

	// 8. Max Hold Time Stop for stagnant positions
	now = time.Now()
	heldMins := now.Sub(pos.EntryTime).Minutes()
	if cfg.MaxHoldMinutes > 0 && !tp1Done {
		if heldMins >= float64(cfg.MaxHoldMinutes) && bagPnlPct < 15.0 {
			_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("TIME_STOP(%.0fm,pnl=%.1f%%)", heldMins, bagPnlPct), false)
			return
		}
	}

	// 8B. Absolute Max Hold Cap (applies even AFTER TP1 so moonbags don't sit into 30m+ slow rugs / hidden mints like DINAR)
	if shouldHardTimeCap(pos.EntryTime, cfg.HardMaxHoldMinutes, now) {
		_, _ = m.executeExitWithResult(ctx, pos, tokBal, true, fmt.Sprintf("HARD_TIME_CAP(%.0fm,pnl=%+.1f%%)", heldMins, bagPnlPct), false)
		return
	}
}

func shouldHardTimeCap(entryTime time.Time, hardMaxMins int, now time.Time) bool {
	if hardMaxMins <= 0 || entryTime.IsZero() {
		return false
	}
	return now.Sub(entryTime) >= time.Duration(hardMaxMins)*time.Minute
}

const maxAutoSellFailures = 3

func sellRetryBackoff(failCount int) time.Duration {
	switch failCount {
	case 1:
		return 5 * time.Second
	case 2:
		return 15 * time.Second
	default:
		return 30 * time.Second
	}
}

// handleSellFailure enforces hard retry caps + exponential backoff so a honeypot, blacklisted wallet,
// or drained pool can NEVER trigger an infinite reverted-sell gas drain loop (CATLIFE 2026-12-16).
func (m *Manager) handleSellFailure(pos *types.Position, sellAmt *big.Int, reason string, err error) {
	errMsg := err.Error()
	low := strings.ToLower(errMsg)

	// 1. Confirmed unsellable honeypot / blacklist / drained pool -> close immediately (0 gas wasted).
	// Use Contains so wrapped errors like "approve before sell: HONEYPOT_TRAPPED(...)" are also caught.
	if strings.Contains(errMsg, "HONEYPOT_TRAPPED") {
		m.mu.Lock()
		delete(m.sellFailCount, pos.ID)
		delete(m.sellNextTryAt, pos.ID)
		pos.SellFailCount = 0
		m.mu.Unlock()
		m.recordHoneypotRugLoss(pos, sellAmt, errMsg)
		log.Printf("[Position] Auto-closed unsellable position %s (%s): %v", pos.Symbol, reason, err)
		return
	}

	// 2. Tokens already gone on-chain -> close cleanly.
	if strings.Contains(low, "on-chain token balance is already 0") {
		m.mu.Lock()
		delete(m.sellFailCount, pos.ID)
		delete(m.sellNextTryAt, pos.ID)
		pos.SellFailCount = 0
		m.mu.Unlock()
		m.markClosed(pos, "ZERO_ONCHAIN_BALANCE")
		log.Printf("[Position] Auto-closed %s: on-chain token balance is already 0", pos.Symbol)
		return
	}

	// 2B. Blocked by global Executor TxGuard (daily gas cap / revert breaker / rate limit):
	// back off without writing off the position as a honeypot.
	if strings.Contains(errMsg, "TX_GUARD_") {
		wait := 5 * time.Minute
		if strings.Contains(errMsg, "TX_GUARD_RATE_LIMIT") {
			wait = 1 * time.Minute
		}
		m.mu.Lock()
		if m.sellNextTryAt == nil {
			m.sellNextTryAt = make(map[string]time.Time)
		}
		m.sellNextTryAt[pos.ID] = time.Now().Add(wait)
		m.mu.Unlock()
		log.Printf("[CRITICAL] Sell paused %s for %s (%s): blocked by TxGuard (%v)", wait, pos.Symbol, reason, err)
		return
	}

	// 3. Out of BNB gas -> back off 5m instead of spamming RPCs every 750ms.
	if strings.Contains(low, "insufficient funds") {
		m.mu.Lock()
		if m.sellNextTryAt == nil {
			m.sellNextTryAt = make(map[string]time.Time)
		}
		m.sellNextTryAt[pos.ID] = time.Now().Add(5 * time.Minute)
		m.mu.Unlock()
		log.Printf("[CRITICAL] Sell paused 5m for %s (%s): wallet out of BNB gas (%v)", pos.Symbol, reason, err)
		return
	}

	// 4. General revert / failure -> exponential backoff, persist counter, and hard auto-close after maxAutoSellFailures.
	m.mu.Lock()
	if m.sellFailCount == nil {
		m.sellFailCount = make(map[string]int)
	}
	if m.sellNextTryAt == nil {
		m.sellNextTryAt = make(map[string]time.Time)
	}
	m.sellFailCount[pos.ID]++
	fails := m.sellFailCount[pos.ID]
	pos.SellFailCount = fails
	if fails >= maxAutoSellFailures {
		delete(m.sellFailCount, pos.ID)
		delete(m.sellNextTryAt, pos.ID)
		m.mu.Unlock()
		shortErr := errMsg
		if len(shortErr) > 120 {
			shortErr = shortErr[:120]
		}
		m.recordHoneypotRugLoss(pos, sellAmt, fmt.Sprintf("UNSELLABLE_AUTO_CLOSE(%d fails: %s)", fails, shortErr))
		log.Printf("[Position] Hard-closed %s after %d consecutive sell failures: %v", pos.Symbol, fails, err)
		return
	}
	wait := sellRetryBackoff(fails)
	m.sellNextTryAt[pos.ID] = time.Now().Add(wait)
	m.savePositionsLocked()
	m.mu.Unlock()
	log.Printf("[Position] Sell failed for %s (%s) [attempt %d/%d, retry in %s]: %v", pos.Symbol, reason, fails, maxAutoSellFailures, wait, err)
}

func (m *Manager) executeExitWithResult(
	ctx context.Context,
	pos *types.Position,
	sellAmt *big.Int,
	closeAll bool,
	reason string,
	emergency bool,
) (*trader.SellResult, error) {
	m.mu.Lock()
	if pos.Status == types.PositionClosed {
		m.mu.Unlock()
		return nil, errors.New("position already closed")
	}
	if m.sellingIDs[pos.ID] || m.pendingSellIDs[pos.ID] {
		m.mu.Unlock()
		return nil, errors.New("sell already in progress or awaiting receipt reconciliation")
	}
	m.sellingIDs[pos.ID] = true
	posCopy := *pos
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.sellingIDs, pos.ID)
		m.mu.Unlock()
	}()

	sctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()

	res, err := m.executor.ExecuteSell(sctx, &posCopy, sellAmt, emergency)
	if err != nil {
		var te *trader.ReceiptTimeoutError
		if errors.As(err, &te) {
			m.mu.Lock()
			if m.pendingSellIDs == nil {
				m.pendingSellIDs = make(map[string]bool)
			}
			m.pendingSellIDs[pos.ID] = true
			m.mu.Unlock()
			log.Printf("[CRITICAL] Sell receipt timeout for %s (%s) tx=%s — reconciling for up to 3m (no duplicate sell / no fail count)",
				pos.Symbol, reason, te.TxHash)
			go m.reconcilePendingSell(pos, posCopy, sellAmt, closeAll, reason, te)
			return nil, te
		}
		m.handleSellFailure(pos, sellAmt, reason, err)
		return nil, err
	}

	return m.finalizeSell(pos, posCopy, sellAmt, closeAll, reason, res), nil
}

func (m *Manager) reconcilePendingSell(
	pos *types.Position,
	posCopy types.Position,
	sellAmt *big.Int,
	closeAll bool,
	reason string,
	te *trader.ReceiptTimeoutError,
) {
	defer func() {
		m.mu.Lock()
		delete(m.pendingSellIDs, pos.ID)
		m.mu.Unlock()
	}()

	rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer rcancel()
	status, res, rErr := m.executor.ReconcileSellReceipt(rctx, &posCopy, te)
	switch status {
	case "confirmed":
		log.Printf("[Position] Reconciled late sell %s tx=%s recv=%.4f BNB", pos.Symbol, te.TxHash, res.BNBReceived)
		m.finalizeSell(pos, posCopy, sellAmt, closeAll, reason, res)
	case "reverted":
		log.Printf("[Position] Late sell receipt REVERTED on-chain for %s tx=%s", pos.Symbol, te.TxHash)
		m.handleSellFailure(pos, sellAmt, reason, fmt.Errorf("sell tx reverted on-chain (delayed): %s", te.TxHash))
	default:
		m.mu.Lock()
		if m.sellNextTryAt == nil {
			m.sellNextTryAt = make(map[string]time.Time)
		}
		m.sellNextTryAt[pos.ID] = time.Now().Add(2 * time.Minute)
		m.mu.Unlock()
		log.Printf("[CRITICAL] Sell receipt still unknown after 3m for %s tx=%s (%v); paused retries 2m", pos.Symbol, te.TxHash, rErr)
		m.notifier.Send(
			fmt.Sprintf("SELL RECEIPT TIMEOUT [%s]", pos.Symbol),
			fmt.Sprintf("卖出 Tx %s 广播后 3 分钟仍未查到回执，已暂停重试 2 分钟，请链上核对是否成交。", te.TxHash),
		)
	}
}

func (m *Manager) finalizeSell(
	pos *types.Position,
	posCopy types.Position,
	sellAmt *big.Int,
	closeAll bool,
	reason string,
	res *trader.SellResult,
) *trader.SellResult {
	m.mu.Lock()
	delete(m.sellFailCount, pos.ID)
	delete(m.sellNextTryAt, pos.ID)
	pos.SellFailCount = 0
	m.mu.Unlock()

	now := time.Now()
	m.mu.Lock()
	pos.Platform = posCopy.Platform
	pos.Pool = posCopy.Pool
	pos.IsFlapGraduated = posCopy.IsFlapGraduated
	pos.SellTaxBps = posCopy.SellTaxBps
	soldAmt := sellAmt
	if res.TokensSold != nil && res.TokensSold.Sign() > 0 {
		soldAmt = res.TokensSold
	}
	curBal := pos.TokenBalance()
	rem := new(big.Int).Sub(curBal, soldAmt)
	if closeAll || rem.Sign() <= 0 {
		pos.SetTokenBalance(big.NewInt(0))
		pos.RemainingCostBNB = 0
		pos.Status = types.PositionClosed
		pos.CloseReason = reason
		pos.ClosedAt = &now
		m.cleanupClosedLocked(pos)
	} else {
		// Proportionally reduce cost basis of the remaining tokens so post-TP1 trailing stop isn't diluted
		fRem := new(big.Float).SetInt(rem)
		fCur := new(big.Float).SetInt(curBal)
		keepRatio, _ := new(big.Float).Quo(fRem, fCur).Float64()
		if pos.RemainingCostBNB <= 0 {
			pos.RemainingCostBNB = pos.InitialCostBNB
		}
		pos.RemainingCostBNB = pos.RemainingCostBNB * keepRatio
		pos.SetTokenBalance(rem)
		if strings.HasPrefix(reason, "TP0_") {
			pos.TP0Done = true
		} else if strings.HasPrefix(reason, "TP1_") {
			pos.TP1Done = true
		}
		pos.Status = types.PositionPartialTP
		pos.LastValueBNB = pos.LastValueBNB * keepRatio
	}
	pos.RealizedBNB += res.BNBReceived
	pos.LastSellTxHash = res.TxHash
	totalPnlPct := ((pos.RealizedBNB + pos.LastValueBNB - pos.InitialCostBNB) / pos.InitialCostBNB) * 100.0
	if pos.Status == types.PositionClosed {
		pos.LastValueBNB = 0
		totalPnlPct = ((pos.RealizedBNB - pos.InitialCostBNB) / pos.InitialCostBNB) * 100.0
		pos.LastPnlPct = totalPnlPct
	}
	m.savePositionsLocked()
	m.mu.Unlock()

	m.appendTradeLog(types.TradeRecord{
		Timestamp:   now,
		PositionID:  pos.ID,
		Side:        "SELL",
		DryRun:      pos.DryRun,
		Platform:    pos.Platform,
		Strategy:    pos.Strategy,
		Token:       pos.Token,
		Symbol:      pos.Symbol,
		AmountBNB:   res.BNBReceived,
		GasBNB:      res.GasBNB,
		TokenAmount: soldAmt.String(),
		TxHash:      res.TxHash,
		Reason:      reason,
		PnlPct:      totalPnlPct,
	})

	modeTag := "LIVE"
	if pos.DryRun {
		modeTag = "STRICT-SIM"
	}
	m.notifier.Send(
		fmt.Sprintf("SELL [%s] %s (%s)", modeTag, pos.Symbol, reason),
		fmt.Sprintf("Received: %.4f BNB | Realized: %.4f / Cost: %.4f BNB (Total PnL: %+.1f%%) | Tx: %s",
			res.BNBReceived, pos.RealizedBNB, pos.InitialCostBNB, totalPnlPct, res.TxHash),
	)
	return res
}

func (m *Manager) cleanupClosedLocked(pos *types.Position) {
	delete(m.sellWin, pos.Token)
	delete(m.lastUrgentEval, pos.Token)
	delete(m.forceExit, pos.Token)
	delete(m.lpDropCount, pos.ID)
}

func (m *Manager) markClosed(pos *types.Position, reason string) {
	now := time.Now()
	m.mu.Lock()
	pos.Status = types.PositionClosed
	pos.CloseReason = reason
	pos.ClosedAt = &now
	m.cleanupClosedLocked(pos)
	m.savePositionsLocked()
	m.mu.Unlock()
}

func (m *Manager) recordHoneypotRugLoss(pos *types.Position, trappedAmt *big.Int, reason string) {
	now := time.Now()
	m.mu.Lock()
	if pos.Status == types.PositionClosed {
		m.mu.Unlock()
		return
	}
	pos.SetTokenBalance(big.NewInt(0))
	pos.LastValueBNB = 0
	pos.Status = types.PositionClosed
	pos.CloseReason = reason
	pos.ClosedAt = &now
	totalPnlPct := ((pos.RealizedBNB - pos.InitialCostBNB) / pos.InitialCostBNB) * 100.0
	pos.LastPnlPct = totalPnlPct
	m.cleanupClosedLocked(pos)
	m.savePositionsLocked()
	m.mu.Unlock()

	m.appendTradeLog(types.TradeRecord{
		Timestamp:   now,
		PositionID:  pos.ID,
		Side:        "SELL",
		DryRun:      pos.DryRun,
		Platform:    pos.Platform,
		Strategy:    pos.Strategy,
		Token:       pos.Token,
		Symbol:      pos.Symbol,
		AmountBNB:   0,
		TokenAmount: trappedAmt.String(),
		TxHash:      "0xrugged_honeypot_unsellable",
		Reason:      reason,
		PnlPct:      totalPnlPct,
	})
	m.notifier.Send(
		fmt.Sprintf("RUGGED HONEYPOT [%s]", pos.Symbol),
		fmt.Sprintf("Detected mid-hold honeypot/blacklist (%s)! Position marked 0 BNB exit (PnL: %.1f%%)", reason, totalPnlPct),
	)
}

func (m *Manager) logPortfolioSummary() {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var openCnt, closedCnt, winCnt int
	var realizedNetBNB float64
	for _, p := range m.positions {
		if p.Status == types.PositionClosed {
			closedCnt++
			net := p.RealizedBNB - p.InitialCostBNB
			realizedNetBNB += net
			if net > 0 {
				winCnt++
			}
		} else {
			openCnt++
			log.Printf("[Holdings] %s (%s) | PnL: %+.1f%% (Peak: %+.1f%%) | Val: %.4f BNB | TP1: %v",
				p.Symbol, p.Platform, p.LastPnlPct, p.PeakPnlPct, p.LastValueBNB, p.TP1Done)
		}
	}
	if openCnt > 0 || closedCnt > 0 {
		winRate := 0.0
		if closedCnt > 0 {
			winRate = (float64(winCnt) / float64(closedCnt)) * 100.0
		}
		log.Printf("[Portfolio] Open: %d | Closed: %d (WinRate: %.1f%%) | Realized Net PnL: %+.4f BNB",
			openCnt, closedCnt, winRate, realizedNetBNB)
	}
}

func (m *Manager) positionsFilePath() string {
	return filepath.Join(m.dataDir, "positions.json")
}

func (m *Manager) tradesFilePath() string {
	return filepath.Join(m.dataDir, "trades.jsonl")
}

func (m *Manager) loadPositions() {
	raw, err := os.ReadFile(m.positionsFilePath())
	if err != nil {
		return
	}
	var list []*types.Position
	if err := json.Unmarshal(raw, &list); err != nil {
		log.Printf("[WARN] Could not parse existing positions.json: %v", err)
		return
	}
	openLoaded := 0
	for _, p := range list {
		// Migrate legacy TP1 positions where RemainingCostBNB wasn't halved yet
		if p.TP1Done && p.RemainingCostBNB >= p.InitialCostBNB*0.99 && p.InitialTokensStr != "" {
			initB, ok1 := new(big.Int).SetString(p.InitialTokensStr, 10)
			curB := p.TokenBalance()
			if ok1 && initB.Sign() > 0 && curB.Sign() > 0 {
				r, _ := new(big.Float).Quo(new(big.Float).SetInt(curB), new(big.Float).SetInt(initB)).Float64()
				p.RemainingCostBNB = p.InitialCostBNB * r
			}
		}
		if p.PeakBagPnlPct == 0 && p.PeakPnlPct > 0 {
			p.PeakBagPnlPct = p.PeakPnlPct
		}
		if p.PeakPoolBNB == 0 {
			p.PeakPoolBNB = p.InitialPoolBNB
		}
		m.positions[p.ID] = p
		if p.Status != types.PositionClosed {
			if p.SellFailCount > 0 {
				m.sellFailCount[p.ID] = p.SellFailCount
			}
			openLoaded++
		}
	}
	if openLoaded > 0 {
		log.Printf("[Position] Restored %d active positions from disk", openLoaded)
	}
}

func (m *Manager) savePositionsLocked() {
	list := make([]*types.Position, 0, len(m.positions))
	for _, p := range m.positions {
		list = append(list, p)
	}
	raw, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return
	}
	p := m.positionsFilePath()
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, p)
}

func (m *Manager) appendTradeLog(rec types.TradeRecord) {
	f, err := os.OpenFile(m.tradesFilePath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	line, err := json.Marshal(rec)
	if err != nil {
		return
	}
	_, _ = f.Write(append(line, '\n'))
}

func (m *Manager) readRecentTrades(limit int) []types.TradeRecord {
	if limit <= 0 {
		limit = 80
	}
	f, err := os.Open(m.tradesFilePath())
	if err != nil {
		return nil
	}
	defer f.Close()

	var all []types.TradeRecord
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var r types.TradeRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err == nil {
			all = append(all, r)
		}
	}
	out := make([]types.TradeRecord, 0, limit)
	for i := len(all) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, all[i])
	}
	return out
}
