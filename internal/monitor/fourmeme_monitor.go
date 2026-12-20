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

// FourMemeMonitor watches Four.meme TokenManager2 on BSC Mainnet for TokenCreate, TokenPurchase,
// TokenSale, and LiquidityAdded events with full anti-bundle, whale-concentration, and order-flow filtering.
type FourMemeMonitor struct {
	httpClient *ethclient.Client
	wssURLs    []string
	pollMs     int
	cfgMu      sync.RWMutex
	cfg        config.FlapConfig
	hotCfg     config.HotChaseConfig
	evaluator  *risk.FourMemeEvaluator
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

func NewFourMemeMonitor(
	httpClient *ethclient.Client,
	wssURLs []string,
	pollMs int,
	cfg config.FlapConfig,
	evaluator *risk.FourMemeEvaluator,
	gradReg *GraduatedRegistry,
	signalCh chan<- *types.TokenSignal,
	gradCh chan<- types.FlapGraduationEvent,
) *FourMemeMonitor {
	if pollMs <= 0 {
		pollMs = 1200
	}
	return &FourMemeMonitor{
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

func (m *FourMemeMonitor) UpdateConfig(cfg config.FlapConfig) {
	m.cfgMu.Lock()
	m.cfg = cfg
	m.cfgMu.Unlock()
}

func (m *FourMemeMonitor) UpdateHotConfig(cfg config.HotChaseConfig) {
	m.cfgMu.Lock()
	m.hotCfg = cfg
	m.cfgMu.Unlock()
}

func (m *FourMemeMonitor) SetLeaderRegistry(reg *SymbolLeaderRegistry) {
	m.leaderReg = reg
}

func (m *FourMemeMonitor) getHotConfig() config.HotChaseConfig {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.hotCfg
}

func (m *FourMemeMonitor) getConfig() config.FlapConfig {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.cfg
}

func (m *FourMemeMonitor) SetTradeCallback(fn func(token common.Address, isBuy bool, bnb float64)) {
	m.tradeCbMu.Lock()
	m.tradeCb = fn
	m.tradeCbMu.Unlock()
}

func (m *FourMemeMonitor) MarkTokenDone(token common.Address) {
	m.mu.Lock()
	tr := m.getOrCreateTrackerLocked(token)
	tr.permanentDone = true
	m.mu.Unlock()
}

func (m *FourMemeMonitor) Start(ctx context.Context) {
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

func (m *FourMemeMonitor) runWSSWithFallback(ctx context.Context) {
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
			log.Printf("[FourMemeMonitor] WSS %s connect failed (%v), bridging via HTTP pool for 20s...", targetWSS, err)
			pctx, pcancel := context.WithTimeout(ctx, 20*time.Second)
			m.runHTTPPoller(pctx)
			pcancel()
			continue
		}

		query := ethereum.FilterQuery{
			Addresses: []common.Address{chainabi.FourMemeManager2Addr},
			Topics: [][]common.Hash{{
				chainabi.TopicFourMemeTokenCreate,
				chainabi.TopicFourMemeTokenPurchase,
				chainabi.TopicFourMemeTokenSale,
				chainabi.TopicFourMemeLiquidityAdded,
			}},
		}
		logsCh := make(chan ethtypes.Log, 512)
		sub, err := wssClient.SubscribeFilterLogs(ctx, query, logsCh)
		if err != nil {
			wssClient.Close()
			log.Printf("[FourMemeMonitor] WSS %s subscribe failed (%v), bridging via HTTP pool for 20s...", targetWSS, err)
			pctx, pcancel := context.WithTimeout(ctx, 20*time.Second)
			m.runHTTPPoller(pctx)
			pcancel()
			continue
		}
		log.Printf("[FourMemeMonitor] Connected via WSS (%s -> %s)", targetWSS, chainabi.FourMemeManager2Addr.Hex())

		lastLogAt := time.Now()
		var lastHeartbeatBlk uint64
		watchdog := time.NewTicker(60 * time.Second)
		streamBroken := false
		for !streamBroken {
			select {
			case <-ctx.Done():
				watchdog.Stop()
				sub.Unsubscribe()
				wssClient.Close()
				return
			case <-watchdog.C:
				// Verify WSS is alive if no events arrived for 60s
				if time.Since(lastLogAt) > 60*time.Second {
					hctx, hcancel := context.WithTimeout(ctx, 4*time.Second)
					bn, herr := wssClient.BlockNumber(hctx)
					hcancel()
					if herr != nil || (lastHeartbeatBlk > 0 && bn <= lastHeartbeatBlk) || time.Since(lastLogAt) > 180*time.Second {
						log.Printf("[FourMemeMonitor] Zombie/silent WSS detected on %s (err=%v, blk=%d, idle=%s), forcing reconnect...",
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
				log.Printf("[FourMemeMonitor] WSS %s dropped (%v), rotating node...", targetWSS, subErr)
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

func (m *FourMemeMonitor) runHTTPPoller(ctx context.Context) {
	log.Printf("[FourMemeMonitor] Running HTTP block-log poller (interval=%dms)", m.pollMs)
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
				log.Printf("[WARN] [FourMemeMonitor] HTTP poller lagging %d blocks, skipping to head-160", head-from)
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
					Addresses: []common.Address{chainabi.FourMemeManager2Addr},
					Topics: [][]common.Hash{{
						chainabi.TopicFourMemeTokenCreate,
						chainabi.TopicFourMemeTokenPurchase,
						chainabi.TopicFourMemeTokenSale,
						chainabi.TopicFourMemeLiquidityAdded,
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

func (m *FourMemeMonitor) handleLog(ctx context.Context, lg ethtypes.Log) {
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

	switch lg.Topics[0] {
	case chainabi.TopicFourMemeTokenCreate:
		m.onTokenCreate(lg)
	case chainabi.TopicFourMemeTokenPurchase:
		m.onTokenTrade(ctx, lg, true)
	case chainabi.TopicFourMemeTokenSale:
		m.onTokenTrade(ctx, lg, false)
	case chainabi.TopicFourMemeLiquidityAdded:
		m.onLiquidityAdded(lg)
	}
}

func (m *FourMemeMonitor) onTokenCreate(lg ethtypes.Log) {
	var ev struct {
		Creator     common.Address
		Token       common.Address
		RequestId   *big.Int
		Name        string
		Symbol      string
		TotalSupply *big.Int
		LaunchTime  *big.Int
		LaunchFee   *big.Int
	}
	if err := chainabi.FourMemeManager2ABI.UnpackIntoInterface(&ev, "TokenCreate", lg.Data); err != nil {
		return
	}
	m.evaluator.RecordCreatorDeploy(ev.Creator)

	m.mu.Lock()
	tr := m.getOrCreateTrackerLocked(ev.Token)
	tr.creator = ev.Creator
	tr.name = ev.Name
	tr.symbol = ev.Symbol
	if tr.createdAt.IsZero() {
		tr.createdAt = time.Now()
	}
	if tr.createdBlock == 0 {
		tr.createdBlock = lg.BlockNumber
	}
	tr.hasCreate = true
	tr.lastUpdated = time.Now()
	m.mu.Unlock()

	log.Printf("[FourMeme] New TokenCreate: %s (%s) token=%s creator=%s", ev.Symbol, ev.Name, ev.Token.Hex(), ev.Creator.Hex())
}

func (m *FourMemeMonitor) onTokenTrade(ctx context.Context, lg ethtypes.Log, isBuy bool) {
	// TokenPurchase / TokenSale: 8 static 32-byte words:
	// [0] token, [1] account, [2] price, [3] amount, [4] cost, [5] fee, [6] offers, [7] funds
	if len(lg.Data) < 8*32 {
		return
	}
	token := common.BytesToAddress(lg.Data[0*32 : 1*32])
	actor := common.BytesToAddress(lg.Data[1*32 : 2*32])
	tokWei := new(big.Int).SetBytes(lg.Data[3*32 : 4*32])
	costWei := new(big.Int).SetBytes(lg.Data[4*32 : 5*32])
	fundsWei := new(big.Int).SetBytes(lg.Data[7*32 : 8*32])

	tokAmt := chainabi.WeiToBNB(tokWei)
	bnb := chainabi.WeiToBNB(costWei)
	funds := chainabi.WeiToBNB(fundsWei)

	// Fast non-BNB quote pool filter: native BNB curves cap around 18-24 BNB.
	// USD1/USDT/ASTER pools have funds in the hundreds/thousands (e.g. 7204 USD1).
	if funds > 35.0 || bnb > 35.0 {
		m.mu.Lock()
		tr := m.getOrCreateTrackerLocked(token)
		tr.permanentDone = true
		tr.lastUpdated = time.Now()
		m.mu.Unlock()
		return
	}

	// Estimate bonding-curve progress from BNB reserve (Four.meme live graduation target on BSC is 18.0 BNB).
	// Exact progress & maxFunds are verified on-chain via TokenManagerHelper3.getTokenInfo inside FourMemeEvaluator.
	progress := funds / 18.0
	if progress > 1.0 {
		progress = 1.0
	}

	cfg := m.getConfig()
	em := cfg.EarlyMomentum
	now := time.Now()

	winDur := time.Duration(em.WindowSeconds) * time.Second
	if winDur <= 0 {
		winDur = 90 * time.Second
	}
	cutoff := now.Add(-winDur)
	recentDur := time.Duration(em.RecentWindowSeconds) * time.Second
	if recentDur <= 0 {
		recentDur = 30 * time.Second
	}
	recentCutoff := now.Add(-recentDur)

	m.mu.Lock()
	tr := m.getOrCreateTrackerLocked(token)
	tr.progress = progress
	if progress > tr.peakProgress {
		tr.peakProgress = progress
	}
	tr.lastUpdated = now
	if tr.symbol != "" && funds > 0.5 {
		m.leaderReg.Update(tr.symbol, token, funds)
	}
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

	// Update pending journal follow-up peaks
	for i := range tr.pending {
		p := &tr.pending[i]
		if !p.baselineSet {
			p.baseline, p.peak, p.baselineSet = progress, progress, true
		} else if progress > p.peak {
			p.peak = progress
		}
	}

	// Launch-block anti-bundle detection
	if isBuy && tr.createdBlock > 0 && lg.BlockNumber <= tr.createdBlock+1 {
		tr.bundleBuys++
		tr.bundledBNB += bnb
		if (tr.bundleBuys >= 4 && tr.bundledBNB >= em.BundleMinBNB) || tr.bundledBNB >= 6.0 {
			if !tr.isSybilBundle {
				tr.isSybilBundle = true
				log.Printf("[FourMeme-AntiBundle] Flagged sybil bundle on %s (%s): %d buys / %.2f BNB in launch block #%d",
					tr.symbol, token.Hex(), tr.bundleBuys, tr.bundledBNB, lg.BlockNumber)
				detail := fmt.Sprintf("LAUNCH_BUNDLE(%d buys / %.2f BNB in launch block)", tr.bundleBuys, tr.bundledBNB)
				id := journal.Record(journal.Entry{
					Token: token.Hex(), Symbol: tr.symbol, Platform: string(types.PlatformFourMeme),
					Stage: journal.StageAntiBundle, Detail: detail, Progress: progress, LiqBNB: funds,
				})
				m.addPendingLocked(tr, id, progress, true)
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

	// Progress history for late-stage anti-chase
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

	// Pre-pass: bump-bot dust filter matching FlapMonitor (blocks paid sub-0.002 BNB churn)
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

	// Prune rolling window & compute stats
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
					log.Printf("[FourMeme-AntiBundle] Flagged same-block burst on %s (%s): %d buys / %.2f BNB in block #%d",
						tr.symbol, token.Hex(), blockBuys[t.blockNum], blockBNB[t.blockNum], t.blockNum)
					detail := fmt.Sprintf("SAME_BLOCK_BURST(%d buys / %.2f BNB in one block)", blockBuys[t.blockNum], blockBNB[t.blockNum])
					id := journal.Record(journal.Entry{
						Token: token.Hex(), Symbol: tr.symbol, Platform: string(types.PlatformFourMeme),
						Stage: journal.StageAntiBundle, Detail: detail, Progress: progress, LiqBNB: funds,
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

	var emitSig *types.TokenSignal
	var cand *earlyCandidate

	// CRITICAL: Only trigger buy candidates on TokenPurchase (isBuy==true) AND never when already down >= 8% from peak!
	// (Prevents the Bin bug where a TokenSale after 7 consecutive sells triggered a buy into a -19% crash.)
	notFalling := isBuy && (tr.peakProgress <= 0 || progress >= tr.peakProgress*0.92)
	if cfg.Enabled && notFalling && !tr.isSybilBundle && !tr.permanentDone {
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

		// Strategy 1: Early Momentum
		if em.Enabled && tr.earlyAttempts < 4 && now.Sub(tr.lastEarlyAttempt) >= 15*time.Second {
			ageOK := tr.createdAt.IsZero() || em.MinTokenAgeSeconds <= 0 || now.Sub(tr.createdAt) >= time.Duration(em.MinTokenAgeSeconds)*time.Second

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
							Token: token.Hex(), Symbol: tr.symbol, Platform: string(types.PlatformFourMeme),
							Strategy: string(types.StrategyFourMemeEarlyMomentum), Stage: journal.StageNearMiss,
							Detail: fails[0], Progress: progress, LiqBNB: funds,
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

				var circ float64
				hs := make([]holderShare, 0, len(tr.holders))
				for a, v := range tr.holders {
					if v <= 0 || a == chainabi.FourMemeManager2Addr || a == (common.Address{}) {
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
					if v <= 0 || a == chainabi.FourMemeManager2Addr || a == (common.Address{}) {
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
						ID:             fmt.Sprintf("fm-early-%s-%d", token.Hex()[:10], lg.BlockNumber),
						Platform:       types.PlatformFourMeme,
						Strategy:       types.StrategyFourMemeEarlyMomentum,
						Token:          token,
						Creator:        tr.creator,
						Name:           tr.name,
						Symbol:         tr.symbol,
						FlapProgress:   progress,
						FlapReserveBNB: funds,
						UniqueBuyers:   uniqueBuyers,
						BuyCount:       buyCnt,
						SellCount:      sellCnt,
						NetInflowBNB:   netInflow,
						MaxBuyerShare:  maxShare,
						DetectedBlock:  lg.BlockNumber,
						DetectedAt:     now,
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

		// Strategy 1B (Plan A): Inner-Market Viral Leader Chase
		hotCfg := m.getHotConfig()
		if cand == nil && hotCfg.Enabled && hotCfg.InnerLeader.Enabled {
			cand = tryBuildHotLeaderCandidate(
				tr, hotCfg.InnerLeader, m.leaderReg,
				types.PlatformFourMeme, types.StrategyFourMemeHotLeader, chainabi.FourMemeManager2Addr,
				token, lg.BlockNumber, progress, funds,
				recentBuy, recentSell, maxRecentSell, progressJump, dustBuys, now,
			)
		}

		// Strategy 2: Graduation Snipe (nearing PancakeSwap migration) — runs bump/wash/buyer-quality checks outside lock
		if cand == nil && cfg.GraduationSnipe.Enabled && !tr.emittedGrad80 && now.Sub(tr.lastGradAttempt) >= 15*time.Second {
			gs := cfg.GraduationSnipe
			sellRatio := 0.0
			if buyBNB > 0.001 {
				sellRatio = sellBNB / buyBNB
			}
			if progress >= gs.MinProgress && progress <= gs.MaxProgress &&
				buyCnt >= gs.MinRecentBuys &&
				sellRatio <= gs.MaxSellPressureRatio {
				tr.lastGradAttempt = now
				bs := topBuyersSnapshot(buyerVol, chainabi.FourMemeManager2Addr, 6)
				cand = &earlyCandidate{
					sig: &types.TokenSignal{
						ID:             fmt.Sprintf("fm-grad80-%s-%d", token.Hex()[:10], lg.BlockNumber),
						Platform:       types.PlatformFourMeme,
						Strategy:       types.StrategyFourMemeGraduation80,
						Token:          token,
						Creator:        tr.creator,
						Name:           tr.name,
						Symbol:         tr.symbol,
						FlapProgress:   progress,
						FlapReserveBNB: funds,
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
	}
	m.mu.Unlock()

	// Wake up PositionManager immediately if we hold this Four.meme token
	m.tradeCbMu.RLock()
	cb := m.tradeCb
	m.tradeCbMu.RUnlock()
	if cb != nil {
		cb(token, isBuy, bnb)
	}

	if cand != nil {
		var reason string
		stage := journal.StageFlapFilter
		if bumpReason != "" {
			reason = bumpReason
		} else if cand.sig.Strategy == types.StrategyFourMemeHotLeader {
			stage = journal.StageHotFilter
			reason = hotLeaderQualityReject(ctx, m.getHotConfig().InnerLeader, m.startedAt, cand, m.httpClient, m.isContract)
		} else if cand.sig.Strategy == types.StrategyFourMemeGraduation80 {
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
			log.Printf("[FourMeme-Filter] Skip %s (%s) strat=%s progress=%.0f%% res=%.2f BNB | %s", sym, token.Hex(), cand.sig.Strategy, progress*100, funds, reason)
			id := journal.Record(journal.Entry{
				Token: token.Hex(), Symbol: sym, Platform: string(types.PlatformFourMeme),
				Strategy: string(cand.sig.Strategy), Stage: stage,
				Detail: reason, Progress: progress, LiqBNB: funds,
			})
			m.TrackSkip(token, id, progress)
			if isStickyToxicReject(reason) {
				m.MarkTokenDone(token)
			}
			return
		}
		m.mu.Lock()
		if tr, ok := m.trackers[token]; ok {
			if cand.sig.Strategy == types.StrategyFourMemeHotLeader {
				tr.emittedHotLeader = true
			} else if cand.sig.Strategy == types.StrategyFourMemeGraduation80 {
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
			log.Printf("[WARN] Signal queue full, dropping FourMeme signal %s", emitSig.Token.Hex())
		}
	}
}

func (m *FourMemeMonitor) earlyQualityReject(ctx context.Context, em config.FlapMomentumConfig, c *earlyCandidate) string {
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
	if em.MaxProgressJump > 0 && c.sig.FlapProgress >= 0.40 && c.progressJump > em.MaxProgressJump {
		return fmt.Sprintf("ANTI_CHASE(progress +%.0f%% in %ds > %.0f%%)", c.progressJump*100, em.RecentWindowSeconds, em.MaxProgressJump*100)
	}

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

	if em.MaxTop1HolderShare <= 0 && em.MaxTop3HolderShare <= 0 && em.MaxCreatorShare <= 0 {
		return ""
	}
	if !c.hasCreate {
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

func (m *FourMemeMonitor) isContract(ctx context.Context, addr common.Address) bool {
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

func (m *FourMemeMonitor) onLiquidityAdded(lg ethtypes.Log) {
	// LiquidityAdded(address base, uint256 offers, address quote, uint256 funds)
	if len(lg.Data) < 4*32 {
		return
	}
	token := common.BytesToAddress(lg.Data[0*32 : 1*32])
	offers := new(big.Int).SetBytes(lg.Data[1*32 : 2*32])
	quote := common.BytesToAddress(lg.Data[2*32 : 3*32])
	funds := new(big.Int).SetBytes(lg.Data[3*32 : 4*32])

	m.gradReg.Mark(token, chainabi.ZeroAddr)
	m.mu.Lock()
	if tr, ok := m.trackers[token]; ok {
		tr.graduated = true
		tr.progress = 1.0
		tr.lastUpdated = time.Now()
	}
	m.mu.Unlock()

	if quote == chainabi.ZeroAddr || quote == chainabi.WBNBAddr {
		log.Printf("[FourMeme] GRADUATED LiquidityAdded! token=%s liq=%.2f BNB", token.Hex(), chainabi.WeiToBNB(funds))
		if m.gradCh != nil {
			select {
			case m.gradCh <- types.FlapGraduationEvent{
				Token:     token,
				Pool:      chainabi.ZeroAddr, // PositionManager resolves V2 pair via Factory.getPair
				Amount:    offers,
				ETHAmount: funds,
			}:
			default:
			}
		}
	}
}

func (m *FourMemeMonitor) addPendingLocked(tr *flapTokenTracker, id string, progress float64, baselineKnown bool) {
	if id == "" || tr == nil || len(tr.pending) >= 8 {
		return
	}
	tr.pending = append(tr.pending, pendingSkip{
		id: id, at: time.Now(), baseline: progress, peak: progress, baselineSet: baselineKnown,
	})
}

func (m *FourMemeMonitor) TrackSkip(token common.Address, id string, progress float64) {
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

func (m *FourMemeMonitor) outcomeLoop(ctx context.Context) {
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

func (m *FourMemeMonitor) getOrCreateTrackerLocked(token common.Address) *flapTokenTracker {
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

func (m *FourMemeMonitor) gcLoop(ctx context.Context) {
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
