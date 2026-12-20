package monitor

import (
	"context"
	"fmt"
	"log"
	"math/big"
	"sort"
	"sync"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/journal"
	"bsc-sniper-bot/internal/risk"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

type tradeTick struct {
	ts       time.Time
	blockNum uint64
	actor    common.Address
	txHash   common.Hash
	bnb      float64
	isBuy    bool
}

type flapTokenTracker struct {
	token            common.Address
	creator          common.Address
	name             string
	symbol           string
	metaCID          string
	createdAt        time.Time
	createdBlock     uint64
	bundledBNB       float64
	bundleBuys       int
	isSybilBundle    bool
	progress         float64
	peakProgress     float64
	trades           []tradeTick
	earlyAttempts    int
	lastEarlyAttempt time.Time
	lastHotAttempt   time.Time
	lastGradAttempt  time.Time
	emittedHotLeader bool
	emittedGrad80    bool
	lastUpdated      time.Time

	// Lifetime holder ledger (token units, 1e18-scaled to float) built from every TokenBought/TokenSold since creation
	holders    map[common.Address]float64
	hasCreate  bool // true when TokenCreated was observed live -> holder ledger is complete
	progHist   []progPoint
	lastReject string

	// Journal follow-up: dropped signals awaiting their 10-minute outcome
	pending       []pendingSkip
	graduated     bool
	permanentDone bool            // already bought or permanently invalid (non-BNB quote / high tax / etc.)
	nearMiss      map[string]bool // near-miss codes already journaled for this token
}

type pendingSkip struct {
	id          string
	at          time.Time
	baseline    float64
	peak        float64
	baselineSet bool
}

const skipOutcomeDelay = 10 * time.Minute

type progPoint struct {
	ts       time.Time
	progress float64
}

// earlyCandidate is a lock-free snapshot used for the slow (RPC-touching) quality checks.
type earlyCandidate struct {
	sig          *types.TokenSignal
	creator      common.Address
	hasCreate    bool
	topHolders    []holderShare // sorted desc, up to 8
	topBuyers     []holderShare // 90s buy BNB volume by actor, sorted desc, up to 6
	buyerTxHashes map[common.Address][]common.Hash
	buyBNB        float64
	winSec       int
	circulating  float64
	creatorHold  float64
	recentBuy    float64
	recentSell   float64
	maxSell      float64
	progressJump float64
}

type holderShare struct {
	addr   common.Address
	tokens float64
}

// GraduatedRegistry shares Flap-graduated token addresses with PancakeMonitor.
type GraduatedRegistry struct {
	mu    sync.RWMutex
	pools map[common.Address]common.Address // token -> pool
}

func NewGraduatedRegistry() *GraduatedRegistry {
	return &GraduatedRegistry{
		pools: make(map[common.Address]common.Address),
	}
}

func (g *GraduatedRegistry) Mark(token, pool common.Address) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pools[token] = pool
}

func (g *GraduatedRegistry) IsGraduated(token common.Address) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, ok := g.pools[token]
	return ok
}

type FlapMonitor struct {
	httpClient *ethclient.Client
	wssURLs    []string
	pollMs     int
	cfgMu      sync.RWMutex
	cfg        config.FlapConfig
	hotCfg     config.HotChaseConfig
	evaluator  *risk.FlapEvaluator
	gradReg    *GraduatedRegistry
	leaderReg  *SymbolLeaderRegistry
	signalCh   chan<- *types.TokenSignal
	gradCh     chan<- types.FlapGraduationEvent
	startedAt  time.Time

	mu       sync.Mutex
	trackers map[common.Address]*flapTokenTracker
	seenLogs map[string]time.Time

	contractMu    sync.RWMutex
	contractCache map[common.Address]bool

	tradeCbMu sync.RWMutex
	tradeCb   func(token common.Address, isBuy bool, bnb float64)
}

func (m *FlapMonitor) SetTradeCallback(fn func(token common.Address, isBuy bool, bnb float64)) {
	m.tradeCbMu.Lock()
	m.tradeCb = fn
	m.tradeCbMu.Unlock()
}

// MarkTokenDone stops future early-momentum / grad80 re-emissions for a token we already bought
// or permanently rejected (e.g. non-BNB quote token, excessive tax, serial deployer).
func (m *FlapMonitor) MarkTokenDone(token common.Address) {
	m.mu.Lock()
	tr := m.getOrCreateTrackerLocked(token)
	tr.permanentDone = true
	m.mu.Unlock()
}

func (m *FlapMonitor) UpdateConfig(cfg config.FlapConfig) {
	m.cfgMu.Lock()
	m.cfg = cfg
	m.cfgMu.Unlock()
}

func (m *FlapMonitor) UpdateHotConfig(cfg config.HotChaseConfig) {
	m.cfgMu.Lock()
	m.hotCfg = cfg
	m.cfgMu.Unlock()
}

func (m *FlapMonitor) SetLeaderRegistry(reg *SymbolLeaderRegistry) {
	m.leaderReg = reg
}

func (m *FlapMonitor) getHotConfig() config.HotChaseConfig {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.hotCfg
}

func (m *FlapMonitor) getConfig() config.FlapConfig {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.cfg
}

func NewFlapMonitor(
	httpClient *ethclient.Client,
	wssURLs []string,
	pollMs int,
	cfg config.FlapConfig,
	evaluator *risk.FlapEvaluator,
	gradReg *GraduatedRegistry,
	signalCh chan<- *types.TokenSignal,
	gradCh chan<- types.FlapGraduationEvent,
) *FlapMonitor {
	if pollMs <= 0 {
		pollMs = 1200
	}
	return &FlapMonitor{
		httpClient:    httpClient,
		wssURLs:       wssURLs,
		pollMs:        pollMs,
		cfg:           cfg,
		evaluator:     evaluator,
		gradReg:       gradReg,
		signalCh:      signalCh,
		gradCh:        gradCh,
		startedAt:     time.Now(),
		trackers:      make(map[common.Address]*flapTokenTracker),
		seenLogs:      make(map[string]time.Time),
		contractCache: make(map[common.Address]bool),
	}
}

func (m *FlapMonitor) Start(ctx context.Context) {
	go func() {
		for !m.getConfig().Enabled {
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
		go m.gcLoop(ctx)
		go m.outcomeLoop(ctx)
		if len(m.wssURLs) > 0 {
			m.runWSSWithFallback(ctx)
		} else {
			m.runHTTPPoller(ctx)
		}
	}()
}

func (m *FlapMonitor) runWSSWithFallback(ctx context.Context) {
	wssIdx := 0
	for {
		if ctx.Err() != nil {
			return
		}
		targetWSS := m.wssURLs[wssIdx%len(m.wssURLs)]
		wssIdx++

		dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
		wssClient, err := ethclient.DialContext(dctx, targetWSS)
		dcancel()
		if err != nil {
			log.Printf("[FlapMonitor] WSS %s connect failed (%v), bridging via HTTP pool for 20s...", targetWSS, err)
			pctx, pcancel := context.WithTimeout(ctx, 20*time.Second)
			m.runHTTPPoller(pctx)
			pcancel()
			continue
		}

		query := ethereum.FilterQuery{
			Addresses: []common.Address{chainabi.FlapPortalAddr},
			Topics: [][]common.Hash{{
				chainabi.TopicFlapTokenCreated,
				chainabi.TopicFlapTokenBought,
				chainabi.TopicFlapTokenSold,
				chainabi.TopicFlapProgressChanged,
				chainabi.TopicFlapLaunchedToDEX,
			}},
		}
		logsCh := make(chan ethtypes.Log, 512)
		sub, err := wssClient.SubscribeFilterLogs(ctx, query, logsCh)
		if err != nil {
			wssClient.Close()
			log.Printf("[FlapMonitor] WSS %s subscribe failed (%v), bridging via HTTP pool for 20s...", targetWSS, err)
			pctx, pcancel := context.WithTimeout(ctx, 20*time.Second)
			m.runHTTPPoller(pctx)
			pcancel()
			continue
		}
		log.Printf("[FlapMonitor] Connected via WSS (%s -> %s)", targetWSS, chainabi.FlapPortalAddr.Hex())

		lastLogAt := time.Now()
		var lastHeartbeatBlk uint64
		watchdog := time.NewTicker(45 * time.Second)
		streamBroken := false
		for !streamBroken {
			select {
			case <-ctx.Done():
				watchdog.Stop()
				sub.Unsubscribe()
				wssClient.Close()
				return
			case <-watchdog.C:
				if time.Since(lastLogAt) > 90*time.Second {
					hctx, hcancel := context.WithTimeout(ctx, 4*time.Second)
					bn, herr := wssClient.BlockNumber(hctx)
					hcancel()
					if herr != nil || (lastHeartbeatBlk > 0 && bn <= lastHeartbeatBlk) || time.Since(lastLogAt) > 180*time.Second {
						log.Printf("[FlapMonitor] Zombie/silent WSS detected on %s (err=%v, blk=%d, idle=%s), forcing reconnect...",
							targetWSS, herr, bn, time.Since(lastLogAt).Truncate(time.Second))
						watchdog.Stop()
						sub.Unsubscribe()
						wssClient.Close()
						streamBroken = true
					} else {
						lastHeartbeatBlk = bn
					}
				}
			case subErr := <-sub.Err():
				log.Printf("[FlapMonitor] WSS %s dropped (%v), rotating node...", targetWSS, subErr)
				watchdog.Stop()
				sub.Unsubscribe()
				wssClient.Close()
				streamBroken = true
				time.Sleep(1 * time.Second)
			case lg := <-logsCh:
				lastLogAt = time.Now()
				m.handleLog(ctx, lg)
			}
		}
	}
}

func (m *FlapMonitor) runHTTPPoller(ctx context.Context) {
	log.Printf("[FlapMonitor] Running HTTP block-log poller (interval=%dms)", m.pollMs)
	var lastBlock uint64
	if bn, err := m.httpClient.BlockNumber(ctx); err == nil && bn > 3 {
		lastBlock = bn - 2
	}

	ticker := time.NewTicker(time.Duration(m.pollMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			head, err := m.httpClient.BlockNumber(ctx)
			if err != nil || head <= lastBlock {
				continue
			}
			from := lastBlock + 1
			if head-from > 160 {
				log.Printf("[WARN] [FlapMonitor] HTTP poller lagging %d blocks, skipping to head-160", head-from)
				from = head - 160
			}
			for from <= head {
				to := from + 39
				if to > head {
					to = head
				}
				query := ethereum.FilterQuery{
					FromBlock: new(big.Int).SetUint64(from),
					ToBlock:   new(big.Int).SetUint64(to),
					Addresses: []common.Address{chainabi.FlapPortalAddr},
					Topics: [][]common.Hash{{
						chainabi.TopicFlapTokenCreated,
						chainabi.TopicFlapTokenBought,
						chainabi.TopicFlapTokenSold,
						chainabi.TopicFlapProgressChanged,
						chainabi.TopicFlapLaunchedToDEX,
					}},
				}
				logs, err := m.httpClient.FilterLogs(ctx, query)
				if err != nil {
					break
				}
				lastBlock = to
				for _, lg := range logs {
					m.handleLog(ctx, lg)
				}
				from = to + 1
			}
		}
	}
}

func (m *FlapMonitor) handleLog(ctx context.Context, lg ethtypes.Log) {
	if lg.Removed || len(lg.Topics) == 0 {
		return
	}
	logKey := fmt.Sprintf("%s:%d", lg.TxHash.Hex(), lg.Index)

	m.mu.Lock()
	if _, dup := m.seenLogs[logKey]; dup {
		m.mu.Unlock()
		return
	}
	m.seenLogs[logKey] = time.Now()
	m.mu.Unlock()

	topic := lg.Topics[0]
	switch topic {
	case chainabi.TopicFlapTokenCreated:
		m.onTokenCreated(lg)
	case chainabi.TopicFlapTokenBought:
		m.onTokenTrade(lg, true)
	case chainabi.TopicFlapTokenSold:
		m.onTokenTrade(lg, false)
	case chainabi.TopicFlapProgressChanged:
		m.onProgressChanged(ctx, lg)
	case chainabi.TopicFlapLaunchedToDEX:
		m.onLaunchedToDEX(lg)
	}
}

func (m *FlapMonitor) onTokenCreated(lg ethtypes.Log) {
	var ev struct {
		Ts      *big.Int
		Creator common.Address
		Nonce   *big.Int
		Token   common.Address
		Name    string
		Symbol  string
		Meta    string
	}
	if err := chainabi.FlapPortalABI.UnpackIntoInterface(&ev, "TokenCreated", lg.Data); err != nil {
		return
	}
	m.evaluator.RecordCreatorDeploy(ev.Creator)

	m.mu.Lock()
	tr := m.getOrCreateTrackerLocked(ev.Token)
	tr.creator = ev.Creator
	tr.name = ev.Name
	tr.symbol = ev.Symbol
	tr.metaCID = ev.Meta
	if tr.createdAt.IsZero() {
		tr.createdAt = time.Now()
	}
	if tr.createdBlock == 0 {
		tr.createdBlock = lg.BlockNumber
	}
	tr.hasCreate = true
	tr.lastUpdated = time.Now()
	m.mu.Unlock()

	log.Printf("[Flap] New TokenCreated: %s (%s) token=%s creator=%s", ev.Symbol, ev.Name, ev.Token.Hex(), ev.Creator.Hex())
}

func (m *FlapMonitor) onTokenTrade(lg ethtypes.Log, isBuy bool) {
	if len(lg.Data) < 7*32 {
		return
	}
	token := common.BytesToAddress(lg.Data[1*32 : 2*32])
	actor := common.BytesToAddress(lg.Data[2*32 : 3*32])
	tokWei := new(big.Int).SetBytes(lg.Data[3*32 : 4*32])
	tokAmt := chainabi.WeiToBNB(tokWei) // 18-decimals -> float token units
	bnbWei := new(big.Int).SetBytes(lg.Data[4*32 : 5*32])
	bnb := chainabi.WeiToBNB(bnbWei)
	bundleMinBNB := m.getConfig().EarlyMomentum.BundleMinBNB

	now := time.Now()
	m.mu.Lock()
	tr := m.getOrCreateTrackerLocked(token)
	if tr.holders == nil {
		tr.holders = make(map[common.Address]float64)
	}
	if isBuy {
		tr.holders[actor] += tokAmt
	} else {
		tr.holders[actor] -= tokAmt
		if tr.holders[actor] <= 0 {
			delete(tr.holders, actor)
		}
	}
	if isBuy && tr.createdBlock > 0 && lg.BlockNumber <= tr.createdBlock+1 {
		tr.bundleBuys++
		tr.bundledBNB += bnb
		// Multi-wallet sybil bundle: >=4 launch-block buys that also carry real size (tiny sniper-bot dust is ignored),
		// or a single >=6 BNB insider pre-buy.
		if (tr.bundleBuys >= 4 && tr.bundledBNB >= bundleMinBNB) || tr.bundledBNB >= 6.0 {
			if !tr.isSybilBundle {
				tr.isSybilBundle = true
				log.Printf("[Flap-AntiBundle] Flagged sybil bundle on %s (%s): %d buys / %.2f BNB in launch block #%d",
					tr.symbol, token.Hex(), tr.bundleBuys, tr.bundledBNB, lg.BlockNumber)
				detail := fmt.Sprintf("LAUNCH_BUNDLE(%d buys / %.2f BNB in launch block)", tr.bundleBuys, tr.bundledBNB)
				id := journal.Record(journal.Entry{
					Token: token.Hex(), Symbol: tr.symbol, Platform: string(types.PlatformFlap),
					Stage: journal.StageAntiBundle, Detail: detail, Progress: tr.progress,
				})
				m.addPendingLocked(tr, id, 0, false)
			}
		}
	}
	tr.trades = append(tr.trades, tradeTick{
		ts:       now,
		blockNum: lg.BlockNumber,
		actor:    actor,
		txHash:   lg.TxHash,
		bnb:      bnb,
		isBuy:    isBuy,
	})
	tr.lastUpdated = now
	m.mu.Unlock()

	m.tradeCbMu.RLock()
	cb := m.tradeCb
	m.tradeCbMu.RUnlock()
	if cb != nil {
		cb(token, isBuy, bnb)
	}
}

func (m *FlapMonitor) onProgressChanged(ctx context.Context, lg ethtypes.Log) {
	cfg := m.getConfig()
	if !cfg.Enabled {
		return
	}
	if len(lg.Data) < 2*32 {
		return
	}
	token := common.BytesToAddress(lg.Data[0:32])
	progWei := new(big.Int).SetBytes(lg.Data[32:64])
	progress := chainabi.WeiToBNB(progWei)

	now := time.Now()
	winDur := time.Duration(cfg.EarlyMomentum.WindowSeconds) * time.Second
	if winDur <= 0 {
		winDur = 90 * time.Second
	}
	cutoff := now.Add(-winDur)

	em := cfg.EarlyMomentum
	recentDur := time.Duration(em.RecentWindowSeconds) * time.Second
	if recentDur <= 0 {
		recentDur = 30 * time.Second
	}
	recentCutoff := now.Add(-recentDur)

	m.mu.Lock()
	tr := m.getOrCreateTrackerLocked(token)
	prevProgress := tr.progress
	tr.progress = progress
	if progress > tr.peakProgress {
		tr.peakProgress = progress
	}
	tr.lastUpdated = now
	if tr.symbol != "" && progress > 0.05 {
		m.leaderReg.Update(tr.symbol, token, progress*16.0)
	}
	for i := range tr.pending {
		p := &tr.pending[i]
		if !p.baselineSet {
			p.baseline, p.peak, p.baselineSet = progress, progress, true
		} else if progress > p.peak {
			p.peak = progress
		}
	}

	// Progress history (for anti-chase vertical-spike detection)
	tr.progHist = append(tr.progHist, progPoint{ts: now, progress: progress})
	hk := tr.progHist[:0]
	for _, p := range tr.progHist {
		if now.Sub(p.ts) <= recentDur {
			hk = append(hk, p)
		}
	}
	tr.progHist = hk
	progressJump := 0.0
	if len(tr.progHist) > 0 {
		minP := tr.progHist[0].progress
		for _, p := range tr.progHist {
			if p.progress < minP {
				minP = p.progress
			}
		}
		progressJump = progress - minP
	}

	// Prune expired ticks, detect single-block sybil bursts, and ignore <0.015 BNB ($8) wash-bot dust for uniqueBuyers
	// Pre-pass: identify paid "bump bots" (one address spamming < 0.002 BNB dust buys, e.g. 0x1de460f3 on Nova/TurkeyCoin).
	// Their churn is excluded from ALL momentum metrics, and heavy bumping rejects the token outright.
	dustBuys := make(map[common.Address]int)
	for _, t := range tr.trades {
		if t.isBuy && !t.ts.Before(cutoff) && t.bnb < bumpDustBNB {
			dustBuys[t.actor]++
		}
	}
	var bumpReason string
	var bumpAddr common.Address
	maxDust := 0
	for a, n := range dustBuys {
		if n > maxDust {
			maxDust, bumpAddr = n, a
		}
	}
	if maxDust >= bumpRejectDustBuys {
		bumpReason = fmt.Sprintf("BUMP_BOT_ACTIVITY(%s made %d dust buys < %.3f BNB in %ds)", bumpAddr.Hex()[:10], maxDust, bumpDustBNB, int(winDur.Seconds()))
	}

	kept := tr.trades[:0]
	buyerVol := make(map[common.Address]float64)
	buyerTxs := make(map[common.Address][]common.Hash)
	realBuyers := make(map[common.Address]bool)
	blockBuys := make(map[uint64]int)
	blockBNB := make(map[uint64]float64)
	var buyBNB, sellBNB float64
	var recentBuy, recentSell, maxRecentSell float64
	var buyCnt, sellCnt int

	for _, t := range tr.trades {
		if t.ts.Before(cutoff) {
			continue
		}
		kept = append(kept, t)
		inRecent := !t.ts.Before(recentCutoff)
		isBumpBot := dustBuys[t.actor] >= bumpExcludeDustBuys
		if t.isBuy {
			if t.blockNum > 0 {
				blockBuys[t.blockNum]++
				blockBNB[t.blockNum] += t.bnb
				if blockBuys[t.blockNum] >= 6 && blockBNB[t.blockNum] >= em.BundleMinBNB && !tr.isSybilBundle {
					tr.isSybilBundle = true
					log.Printf("[Flap-AntiBundle] Flagged same-block burst on %s (%s): %d buys / %.2f BNB in block #%d",
						tr.symbol, token.Hex(), blockBuys[t.blockNum], blockBNB[t.blockNum], t.blockNum)
					detail := fmt.Sprintf("SAME_BLOCK_BURST(%d buys / %.2f BNB in one block)", blockBuys[t.blockNum], blockBNB[t.blockNum])
					id := journal.Record(journal.Entry{
						Token: token.Hex(), Symbol: tr.symbol, Platform: string(types.PlatformFlap),
						Stage: journal.StageAntiBundle, Detail: detail, Progress: progress,
					})
					m.addPendingLocked(tr, id, progress, true)
				}
			}
			if isBumpBot {
				continue
			}
			buyCnt++
			buyBNB += t.bnb
			if inRecent {
				recentBuy += t.bnb
			}
			buyerVol[t.actor] += t.bnb
			buyerTxs[t.actor] = appendUniqueTxHash(buyerTxs[t.actor], t.txHash, 8)
			if t.bnb >= 0.015 {
				realBuyers[t.actor] = true
			}
		} else {
			if isBumpBot {
				continue
			}
			sellCnt++
			sellBNB += t.bnb
			if inRecent {
				recentSell += t.bnb
				if t.bnb > maxRecentSell {
					maxRecentSell = t.bnb
				}
			}
		}
	}
	tr.trades = kept

	if tr.isSybilBundle || tr.permanentDone {
		m.mu.Unlock()
		return
	}

	uniqueBuyers := len(realBuyers)
	netInflow := buyBNB - sellBNB
	var maxShare float64
	if buyBNB > 0 {
		for _, v := range buyerVol {
			if s := v / buyBNB; s > maxShare {
				maxShare = s
			}
		}
	}

	var emitSig *types.TokenSignal
	var cand *earlyCandidate

	// Never fire a new buy signal on a downward tick or when already down >= 8% from peak progress (prevents catching falling knives).
	notFalling := progress >= prevProgress && (tr.peakProgress <= 0 || progress >= tr.peakProgress*0.92)

	// Strategy 1: Early Momentum on Bonding Curve (allows up to 4 spaced re-checks as reserve grows across MinReserveBNB)
	if notFalling && em.Enabled && tr.earlyAttempts < 4 && now.Sub(tr.lastEarlyAttempt) >= 15*time.Second {
		ageOK := tr.createdAt.IsZero() || em.MinTokenAgeSeconds <= 0 || now.Sub(tr.createdAt) >= time.Duration(em.MinTokenAgeSeconds)*time.Second

		// Near-miss journaling: token is in the progress window but fails exactly ONE base momentum gate.
		// (BUYER_DOMINANCE is now evaluated EOA-only in earlyQualityReject so bot routers are excluded.)
		if ageOK && tr.earlyAttempts == 0 && progress >= em.MinProgress && progress <= em.MaxProgress {
			var fails []string
			if uniqueBuyers < em.MinUniqueBuyers {
				fails = append(fails, fmt.Sprintf("FEW_BUYERS(%d < %d real buyers in %ds)", uniqueBuyers, em.MinUniqueBuyers, int(winDur.Seconds())))
			}
			if netInflow < em.MinNetInflowBNB {
				fails = append(fails, fmt.Sprintf("LOW_INFLOW(net %.2f < %.2f BNB in %ds)", netInflow, em.MinNetInflowBNB, int(winDur.Seconds())))
			}
			if buyBNB < sellBNB*1.6 {
				ratio := 0.0
				if sellBNB > 0 {
					ratio = buyBNB / sellBNB
				}
				fails = append(fails, fmt.Sprintf("WEAK_BUY_RATIO(buy/sell %.2f < 1.60)", ratio))
			}
			if len(fails) == 1 {
				code := journal.CodeOf(fails[0])
				if tr.nearMiss == nil {
					tr.nearMiss = make(map[string]bool)
				}
				if !tr.nearMiss[code] {
					tr.nearMiss[code] = true
					id := journal.Record(journal.Entry{
						Token: token.Hex(), Symbol: tr.symbol, Platform: string(types.PlatformFlap),
						Strategy: string(types.StrategyFlapEarlyMomentum), Stage: journal.StageNearMiss,
						Detail: fails[0], Progress: progress,
					})
					m.addPendingLocked(tr, id, progress, true)
				}
			}
		}

		if ageOK &&
			progress >= em.MinProgress && progress <= em.MaxProgress &&
			uniqueBuyers >= em.MinUniqueBuyers &&
			netInflow >= em.MinNetInflowBNB &&
			buyBNB >= sellBNB*1.6 {
			tr.earlyAttempts++
			tr.lastEarlyAttempt = now

			// Snapshot holder ledger & 90s buyers for concentration checks (done outside lock so RPC CodeAt can filter bot routers)
			var circ float64
			hs := make([]holderShare, 0, len(tr.holders))
			for a, v := range tr.holders {
				if v <= 0 || a == chainabi.FlapPortalAddr || a == (common.Address{}) {
					continue
				}
				circ += v
				hs = append(hs, holderShare{addr: a, tokens: v})
			}
			sort.Slice(hs, func(i, j int) bool { return hs[i].tokens > hs[j].tokens })
			if len(hs) > 8 {
				hs = hs[:8]
			}
			bs := make([]holderShare, 0, len(buyerVol))
			for a, v := range buyerVol {
				if v <= 0 || a == chainabi.FlapPortalAddr || a == (common.Address{}) {
					continue
				}
				bs = append(bs, holderShare{addr: a, tokens: v})
			}
			sort.Slice(bs, func(i, j int) bool { return bs[i].tokens > bs[j].tokens })
			if len(bs) > 6 {
				bs = bs[:6]
			}
			cand = &earlyCandidate{
				sig: &types.TokenSignal{
					ID:            fmt.Sprintf("flap-early-%s-%d", token.Hex()[:10], lg.BlockNumber),
					Platform:      types.PlatformFlap,
					Strategy:      types.StrategyFlapEarlyMomentum,
					Token:         token,
					Creator:       tr.creator,
					Name:          tr.name,
					Symbol:        tr.symbol,
					MetaCID:       tr.metaCID,
					FlapProgress:  progress,
					UniqueBuyers:  uniqueBuyers,
					BuyCount:      buyCnt,
					SellCount:     sellCnt,
					NetInflowBNB:  netInflow,
					MaxBuyerShare: maxShare,
					DetectedBlock: lg.BlockNumber,
					DetectedAt:    now,
				},
				creator:      tr.creator,
				hasCreate:    tr.hasCreate,
				topHolders:    hs,
				topBuyers:     bs,
				buyerTxHashes: buyerTxs,
				buyBNB:        buyBNB,
				winSec:       int(winDur.Seconds()),
				circulating:  circ,
				creatorHold:  tr.holders[tr.creator],
				recentBuy:    recentBuy,
				recentSell:   recentSell,
				maxSell:      maxRecentSell,
				progressJump: progressJump,
			}
		}
	}

	// Strategy 1B (Plan A): Inner-Market Viral Leader Chase (35%~68% progress, >=14 real buyers, ultra-dispersed)
	hotCfg := m.getHotConfig()
	if notFalling && cand == nil && hotCfg.Enabled && hotCfg.InnerLeader.Enabled {
		cand = tryBuildHotLeaderCandidate(
			tr, hotCfg.InnerLeader, m.leaderReg,
			types.PlatformFlap, types.StrategyFlapHotLeader, chainabi.FlapPortalAddr,
			token, lg.BlockNumber, progress, progress*16.0,
			recentBuy, recentSell, maxRecentSell, progressJump, dustBuys, now,
		)
	}

	// Strategy 2: Graduation Snipe (nearing PancakeSwap migration) — now runs bump/wash/buyer-quality checks outside lock
	if notFalling && cand == nil && cfg.GraduationSnipe.Enabled && !tr.emittedGrad80 && now.Sub(tr.lastGradAttempt) >= 15*time.Second {
		gs := cfg.GraduationSnipe
		sellRatio := 0.0
		if buyBNB > 0.001 {
			sellRatio = sellBNB / buyBNB
		}
		if progress >= gs.MinProgress && progress <= gs.MaxProgress &&
			buyCnt >= gs.MinRecentBuys &&
			sellRatio <= gs.MaxSellPressureRatio {
			tr.lastGradAttempt = now
			bs := topBuyersSnapshot(buyerVol, chainabi.FlapPortalAddr, 6)
			cand = &earlyCandidate{
				sig: &types.TokenSignal{
					ID:             fmt.Sprintf("flap-grad80-%s-%d", token.Hex()[:10], lg.BlockNumber),
					Platform:       types.PlatformFlap,
					Strategy:       types.StrategyFlapGraduation80,
					Token:          token,
					Creator:        tr.creator,
					Name:           tr.name,
					Symbol:         tr.symbol,
					MetaCID:        tr.metaCID,
					FlapProgress:   progress,
					FlapReserveBNB: progress * 16.0,
					UniqueBuyers:   uniqueBuyers,
					BuyCount:       buyCnt,
					SellCount:      sellCnt,
					NetInflowBNB:   netInflow,
					MaxBuyerShare:  maxShare,
					DetectedBlock:  lg.BlockNumber,
					DetectedAt:     now,
				},
				creator:       tr.creator,
				hasCreate:     tr.hasCreate,
				topBuyers:     bs,
				buyerTxHashes: buyerTxs,
				buyBNB:        buyBNB,
				winSec:        int(winDur.Seconds()),
				recentBuy:     recentBuy,
				recentSell:    recentSell,
				maxSell:       maxRecentSell,
			}
		}
	}
	m.mu.Unlock()

	if cand != nil {
		var reason string
		stage := journal.StageFlapFilter
		if bumpReason != "" {
			reason = bumpReason
		} else if cand.sig.Strategy == types.StrategyFlapHotLeader {
			stage = journal.StageHotFilter
			reason = hotLeaderQualityReject(ctx, hotCfg.InnerLeader, m.startedAt, cand, m.httpClient, m.isContract)
		} else if cand.sig.Strategy == types.StrategyFlapGraduation80 {
			reason = graduationQualityReject(ctx, cand, m.httpClient, m.isContract)
		} else {
			reason = m.earlyQualityReject(ctx, em, cand)
		}
		if reason == "" {
			reason = checkTopBuyerQuality(ctx, m.httpClient, cand.topBuyers, cand.creator, m.isContract)
		}
		if reason != "" {
			sym := cand.sig.Symbol
			if sym == "" {
				sym = token.Hex()[:10]
			}
			log.Printf("[Flap-Filter] Skip %s (%s) strat=%s progress=%.0f%% | %s", sym, token.Hex(), cand.sig.Strategy, progress*100, reason)
			id := journal.Record(journal.Entry{
				Token: token.Hex(), Symbol: sym, Platform: string(types.PlatformFlap),
				Strategy: string(cand.sig.Strategy), Stage: stage,
				Detail: reason, Progress: progress,
			})
			m.TrackSkip(token, id, progress)
			if isStickyToxicReject(reason) {
				// Bot cohorts / farm wallets / paid bump bots never leave a token: block all future re-checks
				// (TurkeyCoin 2026-11-27: BOT_PVP_TRAP at 02:38:10, then bought 16s later at -24.4%).
				m.MarkTokenDone(token)
			}
			return
		}
		m.mu.Lock()
		if tr, ok := m.trackers[token]; ok {
			if cand.sig.Strategy == types.StrategyFlapHotLeader {
				tr.emittedHotLeader = true
			} else if cand.sig.Strategy == types.StrategyFlapGraduation80 {
				tr.emittedGrad80 = true
			}
		}
		m.mu.Unlock()
		emitSig = cand.sig
	}

	if emitSig != nil {
		if emitSig.Symbol == "" {
			emitSig.Symbol, emitSig.Name = fetchERC20SymbolName(ctx, m.httpClient, emitSig.Token)
		}
		select {
		case m.signalCh <- emitSig:
		default:
			log.Printf("[WARN] Signal queue full, dropping Flap signal %s", emitSig.Token.Hex())
		}
	}
}

// earlyQualityReject runs holder-concentration + order-flow checks. Returns "" when the candidate passes.
func (m *FlapMonitor) earlyQualityReject(ctx context.Context, em config.FlapMomentumConfig, c *earlyCandidate) string {
	// 1. Order-flow: recent sell pressure (ignore tiny <0.25 BNB dust sells), big single sells, late-stage vertical spikes
	if em.MaxRecentSellRatio > 0 && c.recentSell >= 0.25 {
		if c.recentBuy > 0 && c.recentSell/c.recentBuy > em.MaxRecentSellRatio {
			return fmt.Sprintf("SELL_PRESSURE(recent sell/buy=%.2f > %.2f)", c.recentSell/c.recentBuy, em.MaxRecentSellRatio)
		}
		if c.recentBuy <= 0 {
			return fmt.Sprintf("SELL_PRESSURE(recent %.2f BNB sells, 0 buys)", c.recentSell)
		}
	}
	if em.MaxRecentSingleSellBNB > 0 && c.maxSell >= em.MaxRecentSingleSellBNB {
		return fmt.Sprintf("BIG_RECENT_SELL(%.2f BNB >= %.2f)", c.maxSell, em.MaxRecentSingleSellBNB)
	}
	// Anti-chase only applies once progress >= 40%; early 0%->25% takeoff is normal breakout momentum, not chasing.
	if em.MaxProgressJump > 0 && c.sig.FlapProgress >= 0.40 && c.progressJump > em.MaxProgressJump {
		return fmt.Sprintf("ANTI_CHASE(progress +%.0f%% in %ds > %.0f%%)", c.progressJump*100, em.RecentWindowSeconds, em.MaxProgressJump*100)
	}

	// 1B. Single-buyer volume dominance:
	// - Hard cap for ANY address (including smart contracts, e.g. custom wash-pump bots like Nova's 0x1de460): <= max(65%, em.MaxSingleBuyerShare+10%)
	// - Tighter cap for EOA wallets: <= em.MaxSingleBuyerShare (55%)
	if em.MaxSingleBuyerShare > 0 && c.buyBNB > 0 && len(c.topBuyers) > 0 {
		contractCap := em.MaxSingleBuyerShare + 0.10
		if contractCap < 0.65 {
			contractCap = 0.65
		}
		for _, b := range c.topBuyers {
			share := b.tokens / c.buyBNB
			if share <= em.MaxSingleBuyerShare {
				c.sig.MaxBuyerShare = share
				break
			}
			isC := m.isContract(ctx, b.addr)
			if isC {
				if share > contractCap && !isMultiUserAggregator(ctx, m.httpClient, c.buyerTxHashes[b.addr]) {
					c.sig.MaxBuyerShare = share
					return fmt.Sprintf("CONTRACT_WASH_DOMINANCE(contract %s %.0f%% of %ds vol > %.0f%%)", b.addr.Hex()[:10], share*100, c.winSec, contractCap*100)
				}
				continue
			}
			c.sig.MaxBuyerShare = share
			return fmt.Sprintf("BUYER_DOMINANCE(top EOA %s %.0f%% of %ds vol > %.0f%%)", b.addr.Hex()[:10], share*100, c.winSec, em.MaxSingleBuyerShare*100)
		}
	}

	// 2. Holder concentration
	if em.MaxTop1HolderShare <= 0 && em.MaxTop3HolderShare <= 0 && em.MaxCreatorShare <= 0 {
		return ""
	}
	if !c.hasCreate {
		// Only block missing-genesis tokens during the first 15m after restart (prevents blind-buying freshly
		// bundled launches like Nova). After 15m uptime, older slow-cook/CTO tokens (>15m old) are allowed through
		// using 90s buyer/contract dominance + order-flow + on-chain risk checks.
		if em.RequireFullHistory && time.Since(m.startedAt) < 15*time.Minute {
			return "NO_FULL_HOLDER_HISTORY(startup grace <15m, token created before monitor start)"
		}
		return ""
	}
	if c.circulating <= 0 {
		return "EMPTY_HOLDER_LEDGER"
	}

	if em.MaxCreatorShare > 0 && c.creatorHold > 0 {
		if s := c.creatorHold / c.circulating; s > em.MaxCreatorShare {
			return fmt.Sprintf("CREATOR_HEAVY_BAG(dev holds %.0f%% > %.0f%%)", s*100, em.MaxCreatorShare*100)
		}
	}

	// Skip smart-contract holders (trading-bot routers aggregate many users) except the creator itself.
	eoa := make([]holderShare, 0, 3)
	for _, h := range c.topHolders {
		if len(eoa) >= 3 {
			break
		}
		if m.isContract(ctx, h.addr) {
			continue
		}
		eoa = append(eoa, h)
	}
	if len(eoa) == 0 {
		return ""
	}
	top1 := eoa[0].tokens / c.circulating
	if em.MaxTop1HolderShare > 0 && top1 > em.MaxTop1HolderShare {
		return fmt.Sprintf("WHALE_CONCENTRATION(top1 %s holds %.0f%% > %.0f%%)", eoa[0].addr.Hex()[:10], top1*100, em.MaxTop1HolderShare*100)
	}
	var top3 float64
	for _, h := range eoa {
		top3 += h.tokens
	}
	top3 /= c.circulating
	if em.MaxTop3HolderShare > 0 && top3 > em.MaxTop3HolderShare {
		return fmt.Sprintf("WHALE_CONCENTRATION(top3 hold %.0f%% > %.0f%%)", top3*100, em.MaxTop3HolderShare*100)
	}
	return ""
}

// isContract reports whether addr has real contract code (EIP-7702 delegated EOAs are treated as EOAs).
// Results are cached so known bot routers (GMGN/Maestro/OKX/etc.) only hit RPC once.
func (m *FlapMonitor) isContract(ctx context.Context, addr common.Address) bool {
	m.contractMu.RLock()
	if cached, ok := m.contractCache[addr]; ok {
		m.contractMu.RUnlock()
		return cached
	}
	m.contractMu.RUnlock()

	cctx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
	defer cancel()
	code, err := m.httpClient.CodeAt(cctx, addr, nil)
	if err != nil {
		return false
	}
	isC := len(code) > 0 && !(len(code) == 23 && code[0] == 0xef && code[1] == 0x01 && code[2] == 0x00)
	m.contractMu.Lock()
	if len(m.contractCache) >= 4096 {
		m.contractCache = make(map[common.Address]bool, 1024)
	}
	m.contractCache[addr] = isC
	m.contractMu.Unlock()
	return isC
}

func (m *FlapMonitor) onLaunchedToDEX(lg ethtypes.Log) {
	if len(lg.Data) < 4*32 {
		return
	}
	token := common.BytesToAddress(lg.Data[0:32])
	pool := common.BytesToAddress(lg.Data[32:64])
	amt := new(big.Int).SetBytes(lg.Data[64:96])
	ethAmt := new(big.Int).SetBytes(lg.Data[96:128])

	m.gradReg.Mark(token, pool)
	m.mu.Lock()
	if tr, ok := m.trackers[token]; ok {
		tr.graduated = true
		tr.progress = 1.0
		tr.lastUpdated = time.Now()
	}
	m.mu.Unlock()
	log.Printf("[Flap] GRADUATED LaunchedToDEX! token=%s pool=%s liq=%.2f BNB",
		token.Hex(), pool.Hex(), chainabi.WeiToBNB(ethAmt))

	if m.gradCh != nil {
		select {
		case m.gradCh <- types.FlapGraduationEvent{
			Token:     token,
			Pool:      pool,
			Amount:    amt,
			ETHAmount: ethAmt,
		}:
		default:
		}
	}
}

// addPendingLocked queues a dropped signal for its 10-minute follow-up. Caller holds m.mu.
func (m *FlapMonitor) addPendingLocked(tr *flapTokenTracker, id string, progress float64, baselineKnown bool) {
	if id == "" || tr == nil {
		return
	}
	if len(tr.pending) >= 8 {
		return // cap per-token follow-ups (early-momentum retries etc.)
	}
	tr.pending = append(tr.pending, pendingSkip{
		id: id, at: time.Now(), baseline: progress, peak: progress, baselineSet: baselineKnown,
	})
}

// TrackSkip registers a journaled drop (filter / risk reject / skip) for outcome tracking.
func (m *FlapMonitor) TrackSkip(token common.Address, id string, progress float64) {
	if id == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.getOrCreateTrackerLocked(token)
	if progress <= 0 {
		progress = tr.progress
	}
	m.addPendingLocked(tr, id, progress, progress > 0)
}

// outcomeLoop writes the 10-minute follow-up (peak / final progress, graduated) of every dropped Flap signal.
func (m *FlapMonitor) outcomeLoop(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			type done struct {
				o  journal.Outcome
				at time.Time
			}
			var out []done
			m.mu.Lock()
			for _, tr := range m.trackers {
				if len(tr.pending) == 0 {
					continue
				}
				keep := tr.pending[:0]
				for _, p := range tr.pending {
					if now.Sub(p.at) < skipOutcomeDelay {
						keep = append(keep, p)
						continue
					}
					base, peak := p.baseline, p.peak
					if !p.baselineSet {
						base, peak = tr.progress, tr.progress
					}
					final := tr.progress
					if tr.graduated {
						peak, final = 1.0, 1.0
					}
					out = append(out, done{o: journal.Outcome{
						Ref: p.id, AfterMinutes: now.Sub(p.at).Minutes(),
						SkipProgress: base, PeakProgress: peak, FinalProgress: final, Graduated: tr.graduated,
					}, at: p.at})
				}
				tr.pending = keep
			}
			m.mu.Unlock()
			for _, d := range out {
				journal.RecordOutcome(d.o, d.at)
			}
		}
	}
}

func (m *FlapMonitor) getOrCreateTrackerLocked(token common.Address) *flapTokenTracker {
	tr, ok := m.trackers[token]
	if !ok {
		tr = &flapTokenTracker{
			token:       token,
			lastUpdated: time.Now(),
		}
		m.trackers[token] = tr
	}
	return tr
}

func (m *FlapMonitor) gcLoop(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			m.mu.Lock()
			for k, t := range m.seenLogs {
				if now.Sub(t) > 5*time.Minute {
					delete(m.seenLogs, k)
				}
			}
			for addr, tr := range m.trackers {
				if len(tr.pending) == 0 && now.Sub(tr.lastUpdated) > 6*time.Hour {
					delete(m.trackers, addr)
				}
			}
			m.mu.Unlock()
		}
	}
}

func fetchERC20SymbolName(ctx context.Context, client *ethclient.Client, token common.Address) (string, string) {
	cctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()

	var sym, name string
	if symData, err := chainabi.ERC20ABI.Pack("symbol"); err == nil {
		if out, err := client.CallContract(cctx, ethereum.CallMsg{To: &token, Data: symData}, nil); err == nil && len(out) > 0 {
			_ = chainabi.ERC20ABI.UnpackIntoInterface(&sym, "symbol", out)
		}
	}
	if nameData, err := chainabi.ERC20ABI.Pack("name"); err == nil {
		if out, err := client.CallContract(cctx, ethereum.CallMsg{To: &token, Data: nameData}, nil); err == nil && len(out) > 0 {
			_ = chainabi.ERC20ABI.UnpackIntoInterface(&name, "name", out)
		}
	}
	if sym == "" {
		sym = token.Hex()[:8]
	}
	return sym, name
}
