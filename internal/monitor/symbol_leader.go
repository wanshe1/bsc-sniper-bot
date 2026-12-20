package monitor

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/journal"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

type leaderEntry struct {
	reserveBNB float64
	updatedAt  time.Time
}

// SymbolLeaderRegistry tracks live BNB reserve across BOTH Flap.sh and Four.meme for each normalized symbol
// so Plan A (Hot Leader Chase) only enters the undisputed #1 leader when copycat swarms launch simultaneously.
type SymbolLeaderRegistry struct {
	mu     sync.RWMutex
	bySym  map[string]map[common.Address]leaderEntry
	lastGC time.Time
}

func NewSymbolLeaderRegistry() *SymbolLeaderRegistry {
	return &SymbolLeaderRegistry{
		bySym:  make(map[string]map[common.Address]leaderEntry),
		lastGC: time.Now(),
	}
}

func normalizeLeaderSymbol(sym string) string {
	s := strings.ToUpper(strings.TrimSpace(sym))
	s = strings.TrimPrefix(s, "$")
	return s
}

// Update records the latest BNB reserve of a token under its symbol.
func (r *SymbolLeaderRegistry) Update(symbol string, token common.Address, reserveBNB float64) {
	if r == nil || reserveBNB <= 0 {
		return
	}
	key := normalizeLeaderSymbol(symbol)
	if key == "" {
		return
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.bySym[key]
	if m == nil {
		m = make(map[common.Address]leaderEntry)
		r.bySym[key] = m
	}
	m[token] = leaderEntry{reserveBNB: reserveBNB, updatedAt: now}

	if now.Sub(r.lastGC) > 5*time.Minute {
		r.lastGC = now
		cutoff := now.Add(-20 * time.Minute)
		for sym, toks := range r.bySym {
			for a, e := range toks {
				if e.updatedAt.Before(cutoff) {
					delete(toks, a)
				}
			}
			if len(toks) == 0 {
				delete(r.bySym, sym)
			}
		}
	}
}

// IsClearLeader returns true iff token has the highest live reserve among active tokens sharing the same
// symbol (last 15m) and leads the runner-up by at least 1.5x (or no runner-up has >= 1.5 BNB).
func (r *SymbolLeaderRegistry) IsClearLeader(symbol string, token common.Address, myReserveBNB float64) (bool, float64) {
	if r == nil {
		return true, 0
	}
	key := normalizeLeaderSymbol(symbol)
	if key == "" {
		return true, 0
	}
	cutoff := time.Now().Add(-15 * time.Minute)
	r.mu.RLock()
	defer r.mu.RUnlock()
	toks := r.bySym[key]
	var maxOther float64
	for addr, e := range toks {
		if addr == token || e.updatedAt.Before(cutoff) {
			continue
		}
		if e.reserveBNB > maxOther {
			maxOther = e.reserveBNB
		}
	}
	if maxOther >= myReserveBNB {
		return false, maxOther
	}
	if maxOther >= 1.5 && myReserveBNB < maxOther*1.5 {
		return false, maxOther
	}
	return true, maxOther
}

// tryBuildHotLeaderCandidate evaluates Plan A (Inner-Market Viral Leader Chase) inside the monitor lock.
// Returns a non-nil earlyCandidate when a token in [35%, 68%] progress shows massive retail FOMO (>=14 real buyers in 60s)
// and is the undisputed #1 leader for its symbol across Flap + Four.meme.
func tryBuildHotLeaderCandidate(
	tr *flapTokenTracker,
	hl config.HotInnerLeaderConfig,
	leaderReg *SymbolLeaderRegistry,
	platform types.Platform,
	strategy types.StrategyType,
	portalAddr common.Address,
	token common.Address,
	blockNum uint64,
	progress float64,
	estReserveBNB float64,
	recentBuy float64,
	recentSell float64,
	maxRecentSell float64,
	progressJump float64,
	dustBuys map[common.Address]int,
	now time.Time,
) *earlyCandidate {
	if !hl.Enabled || tr.emittedHotLeader || now.Sub(tr.lastHotAttempt) < 15*time.Second {
		return nil
	}
	if progress < hl.MinProgress || progress > hl.MaxProgress {
		return nil
	}
	if hl.MinReserveBNB > 0 && estReserveBNB < hl.MinReserveBNB {
		return nil
	}

	winSec := hl.WindowSeconds
	if winSec <= 0 {
		winSec = 60
	}
	cutoff := now.Add(-time.Duration(winSec) * time.Second)
	realBuyers := make(map[common.Address]bool)
	buyerVol := make(map[common.Address]float64)
	buyerTxs := make(map[common.Address][]common.Hash)
	var buyBNB, sellBNB float64
	var buyCnt, sellCnt int
	for _, t := range tr.trades {
		if t.ts.Before(cutoff) {
			continue
		}
		if dustBuys != nil && dustBuys[t.actor] >= bumpExcludeDustBuys {
			continue
		}
		if t.isBuy {
			buyCnt++
			buyBNB += t.bnb
			buyerVol[t.actor] += t.bnb
			buyerTxs[t.actor] = appendUniqueTxHash(buyerTxs[t.actor], t.txHash, 8)
			if t.bnb >= 0.015 {
				realBuyers[t.actor] = true
			}
		} else {
			sellCnt++
			sellBNB += t.bnb
		}
	}

	uniqueBuyers := len(realBuyers)
	netInflow := buyBNB - sellBNB
	if uniqueBuyers < hl.MinUniqueBuyers || netInflow < hl.MinNetInflowBNB || buyBNB < sellBNB*1.5 {
		return nil
	}

	if hl.RequireSymbolLeader && leaderReg != nil && tr.symbol != "" {
		if ok, rivalBNB := leaderReg.IsClearLeader(tr.symbol, token, estReserveBNB); !ok {
			if !tr.nearMiss["HOT_COPYCAT"] {
				if tr.nearMiss == nil {
					tr.nearMiss = make(map[string]bool)
				}
				tr.nearMiss["HOT_COPYCAT"] = true
				detail := fmt.Sprintf("HOT_COPYCAT_NOT_LEADER(my=%.2f BNB vs rival=%.2f BNB)", estReserveBNB, rivalBNB)
				log.Printf("[HotLeader-Copycat] Skip %s (%s) | %s", tr.symbol, token.Hex()[:10], detail)
				journal.Record(journal.Entry{
					Token: token.Hex(), Symbol: tr.symbol, Platform: string(platform),
					Strategy: string(strategy), Stage: journal.StageHotFilter,
					Detail: detail, Progress: progress, LiqBNB: estReserveBNB,
				})
			}
			return nil
		}
	}

	// Only record attempt timestamp here; callers set tr.emittedHotLeader = true once quality checks pass.
	tr.lastHotAttempt = now

	var circ float64
	hs := make([]holderShare, 0, len(tr.holders))
	for a, v := range tr.holders {
		if v <= 0 || a == portalAddr || a == (common.Address{}) {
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
	var maxShare float64
	for a, v := range buyerVol {
		if v <= 0 || a == portalAddr || a == (common.Address{}) {
			continue
		}
		if buyBNB > 0 && v/buyBNB > maxShare {
			maxShare = v / buyBNB
		}
		bs = append(bs, holderShare{addr: a, tokens: v})
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i].tokens > bs[j].tokens })
	if len(bs) > 6 {
		bs = bs[:6]
	}

	return &earlyCandidate{
		sig: &types.TokenSignal{
			ID:             fmt.Sprintf("hotlead-%s-%d", token.Hex()[:10], blockNum),
			Platform:       platform,
			Strategy:       strategy,
			Token:          token,
			Creator:        tr.creator,
			Name:           tr.name,
			Symbol:         tr.symbol,
			MetaCID:        tr.metaCID,
			FlapProgress:   progress,
			FlapReserveBNB: estReserveBNB,
			UniqueBuyers:   uniqueBuyers,
			BuyCount:       buyCnt,
			SellCount:      sellCnt,
			NetInflowBNB:   netInflow,
			MaxBuyerShare:  maxShare,
			DetectedBlock:  blockNum,
			DetectedAt:     now,
		},
		creator:      tr.creator,
		hasCreate:    tr.hasCreate,
		topHolders:    hs,
		topBuyers:     bs,
		buyerTxHashes: buyerTxs,
		buyBNB:        buyBNB,
		winSec:       winSec,
		circulating:  circ,
		creatorHold:  tr.holders[tr.creator],
		recentBuy:    recentBuy,
		recentSell:   recentSell,
		maxSell:      maxRecentSell,
		progressJump: progressJump,
	}
}

func appendUniqueTxHash(list []common.Hash, h common.Hash, limit int) []common.Hash {
	if h == (common.Hash{}) || len(list) >= limit {
		return list
	}
	for _, x := range list {
		if x == h {
			return list
		}
	}
	return append(list, h)
}

func topBuyersSnapshot(buyerVol map[common.Address]float64, portalAddr common.Address, limit int) []holderShare {
	bs := make([]holderShare, 0, len(buyerVol))
	for a, v := range buyerVol {
		if v <= 0 || a == portalAddr || a == (common.Address{}) {
			continue
		}
		bs = append(bs, holderShare{addr: a, tokens: v})
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i].tokens > bs[j].tokens })
	if len(bs) > limit {
		bs = bs[:limit]
	}
	return bs
}

func hotBigSellLimitBNB(reserveBNB float64) float64 {
	lim := reserveBNB * 0.15
	if lim < 1.20 {
		return 1.20
	}
	return lim
}

// isMultiUserAggregator checks the real tx.from senders behind a high-share contract buyer.
// Returns true only when >= 4 unique EOAs sent transactions through the contract and no single sender > 50%.
func isMultiUserAggregator(ctx context.Context, client *ethclient.Client, txHashes []common.Hash) bool {
	if client == nil || len(txHashes) < 4 {
		return false
	}
	n := len(txHashes)
	if n > 8 {
		n = 8
	}
	senders := make([]common.Address, 0, n)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(h common.Hash) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 1100*time.Millisecond)
			defer cancel()
			var raw struct {
				From string `json:"from"`
			}
			if err := client.Client().CallContext(cctx, &raw, "eth_getTransactionByHash", h.Hex()); err != nil || !common.IsHexAddress(raw.From) {
				return
			}
			mu.Lock()
			senders = append(senders, common.HexToAddress(raw.From))
			mu.Unlock()
		}(txHashes[i])
	}
	wg.Wait()
	return isDispersionMultiUser(senders)
}

func isDispersionMultiUser(senders []common.Address) bool {
	if len(senders) < 4 {
		return false
	}
	counts := make(map[common.Address]int, len(senders))
	maxCnt := 0
	for _, s := range senders {
		counts[s]++
		if counts[s] > maxCnt {
			maxCnt = counts[s]
		}
	}
	return len(counts) >= 4 && maxCnt*2 <= len(senders)
}

// hotLeaderQualityReject enforces ultra-strict chip dispersion & anti-wash checks for Plan A hot-leader candidates.
func hotLeaderQualityReject(
	ctx context.Context,
	hl config.HotInnerLeaderConfig,
	startedAt time.Time,
	c *earlyCandidate,
	client *ethclient.Client,
	isContractFn func(context.Context, common.Address) bool,
) string {
	// 1. Order-flow sanity
	if c.recentSell >= 0.25 {
		if c.recentBuy > 0 && c.recentSell/c.recentBuy > 0.65 {
			return fmt.Sprintf("HOT_SELL_PRESSURE(recent sell/buy=%.2f > 0.65)", c.recentSell/c.recentBuy)
		}
		if c.recentBuy <= 0 {
			return fmt.Sprintf("HOT_SELL_PRESSURE(recent %.2f BNB sells, 0 buys)", c.recentSell)
		}
	}
	bigSellLimit := hotBigSellLimitBNB(c.sig.FlapReserveBNB)
	if c.maxSell >= bigSellLimit {
		return fmt.Sprintf("HOT_BIG_RECENT_SELL(%.2f BNB >= %.2f [15%% of %.1f res])", c.maxSell, bigSellLimit, c.sig.FlapReserveBNB)
	}

	// 2. Strict single-buyer & contract dispersion (only genuine distributed retail FOMO!)
	if c.buyBNB > 0 && len(c.topBuyers) > 0 {
		eoaCap := hl.MaxEOABuyerShare
		if eoaCap <= 0 {
			eoaCap = 0.25
		}
		contractCap := hl.MaxContractShare
		if contractCap <= 0 {
			contractCap = 0.40
		}
		maxEOAShare := 0.0
		for _, b := range c.topBuyers {
			share := b.tokens / c.buyBNB
			if share <= eoaCap {
				if share > maxEOAShare {
					maxEOAShare = share
				}
				break
			}
			isC := isContractFn(ctx, b.addr)
			if isC {
				if share > contractCap && !isMultiUserAggregator(ctx, client, c.buyerTxHashes[b.addr]) {
					c.sig.MaxBuyerShare = share
					return fmt.Sprintf("HOT_CONTRACT_WASH(contract %s %.0f%% > %.0f%%)", b.addr.Hex()[:10], share*100, contractCap*100)
				}
				continue
			}
			c.sig.MaxBuyerShare = share
			return fmt.Sprintf("HOT_WHALE_BUYER(EOA %s %.0f%% > %.0f%%)", b.addr.Hex()[:10], share*100, eoaCap*100)
		}
		c.sig.MaxBuyerShare = maxEOAShare
	}

	// 3. Lifetime holder dispersion
	if !c.hasCreate {
		if time.Since(startedAt) < 15*time.Minute {
			return "HOT_STARTUP_GRACE(token created before monitor start)"
		}
		return ""
	}
	if c.circulating <= 0 {
		return "HOT_EMPTY_LEDGER"
	}
	if hl.MaxCreatorShare > 0 && c.creatorHold > 0 {
		if s := c.creatorHold / c.circulating; s > hl.MaxCreatorShare {
			return fmt.Sprintf("HOT_CREATOR_BAG(dev %.0f%% > %.0f%%)", s*100, hl.MaxCreatorShare*100)
		}
	}
	eoa := make([]holderShare, 0, 3)
	for _, h := range c.topHolders {
		if len(eoa) >= 3 {
			break
		}
		if isContractFn(ctx, h.addr) {
			continue
		}
		eoa = append(eoa, h)
	}
	if len(eoa) > 0 {
		top1 := eoa[0].tokens / c.circulating
		if hl.MaxTop1HolderShare > 0 && top1 > hl.MaxTop1HolderShare {
			return fmt.Sprintf("HOT_TOP1_WHALE(%s holds %.0f%% > %.0f%%)", eoa[0].addr.Hex()[:10], top1*100, hl.MaxTop1HolderShare*100)
		}
		var top3 float64
		for _, h := range eoa {
			top3 += h.tokens
		}
		top3 /= c.circulating
		if hl.MaxTop3HolderShare > 0 && top3 > hl.MaxTop3HolderShare {
			return fmt.Sprintf("HOT_TOP3_WHALE(top3 hold %.0f%% > %.0f%%)", top3*100, hl.MaxTop3HolderShare*100)
		}
	}
	return ""
}

// graduationQualityReject prevents GRADUATION_80 from bypassing wash/sell-pressure/whale checks
// (fixes CHEPE 2026-12-19 where a token rejected by HOT_LEADER was bought 28s later by GRADUATION_80).
// Also updates c.sig.MaxBuyerShare to the highest non-aggregator EOA share so VaultPortal/routers don't trigger false LOW_SCORE penalties.
func graduationQualityReject(
	ctx context.Context,
	c *earlyCandidate,
	client *ethclient.Client,
	isContractFn func(context.Context, common.Address) bool,
) string {
	if c.recentSell >= 0.30 {
		if c.recentBuy > 0 && c.recentSell/c.recentBuy > 0.75 {
			return fmt.Sprintf("GRAD_SELL_PRESSURE(recent sell/buy=%.2f > 0.75)", c.recentSell/c.recentBuy)
		}
		if c.recentBuy <= 0 {
			return fmt.Sprintf("GRAD_SELL_PRESSURE(recent %.2f BNB sells, 0 buys)", c.recentSell)
		}
	}
	bigSellLim := c.sig.FlapReserveBNB * 0.18
	if bigSellLim < 1.50 {
		bigSellLim = 1.50
	}
	if c.maxSell >= bigSellLim {
		return fmt.Sprintf("GRAD_BIG_SELL(%.2f BNB >= %.2f)", c.maxSell, bigSellLim)
	}
	if c.buyBNB > 0 && len(c.topBuyers) > 0 {
		const (
			eoaCap      = 0.45
			contractCap = 0.55
		)
		maxEOAShare := 0.0
		for _, b := range c.topBuyers {
			share := b.tokens / c.buyBNB
			if share <= eoaCap {
				if share > maxEOAShare {
					maxEOAShare = share
				}
				break
			}
			if isContractFn(ctx, b.addr) {
				if share > contractCap && !isMultiUserAggregator(ctx, client, c.buyerTxHashes[b.addr]) {
					c.sig.MaxBuyerShare = share
					return fmt.Sprintf("GRAD_CONTRACT_WASH(contract %s %.0f%% > %.0f%%)", b.addr.Hex()[:10], share*100, contractCap*100)
				}
				continue
			}
			c.sig.MaxBuyerShare = share
			return fmt.Sprintf("GRAD_WHALE_BUYER(EOA %s %.0f%% > %.0f%%)", b.addr.Hex()[:10], share*100, eoaCap*100)
		}
		c.sig.MaxBuyerShare = maxEOAShare
	}
	return ""
}

// checkTopBuyerQuality concurrently inspects up to 5 top non-contract EOA buyers (NonceAt + BalanceAt in ~100ms)
// to catch two proven Four.meme/Flap rug patterns:
//  1. BOT_PVP_TRAP: >=3/5 (or >50%) top buyers are HFT sniper bots with nonce >= 5000 (e.g. Bin: 8/8 bots nonce 5k-91k).
//  2. EMPTY_FARM_WALLETS: >=3/5 (or >50%) top buyers have < 0.02 BNB remaining balance (exact-funded rug farm wallets like GHOST).
func checkTopBuyerQuality(
	ctx context.Context,
	client *ethclient.Client,
	topBuyers []holderShare,
	creator common.Address,
	isContractFn func(context.Context, common.Address) bool,
) string {
	if client == nil || len(topBuyers) == 0 {
		return ""
	}
	eoas := make([]common.Address, 0, 5)
	for _, b := range topBuyers {
		if len(eoas) >= 5 {
			break
		}
		if b.addr == chainabi.ZeroAddr || isContractFn(ctx, b.addr) {
			continue
		}
		eoas = append(eoas, b.addr)
	}
	if len(eoas) < 3 {
		return ""
	}

	type res struct {
		okNonce bool
		nonce   uint64
		okBal   bool
		balBNB  float64
	}
	results := make([]res, len(eoas))
	var wg sync.WaitGroup
	for i, addr := range eoas {
		wg.Add(1)
		go func(idx int, a common.Address) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 1100*time.Millisecond)
			defer cancel()
			var r res
			if n, err := client.NonceAt(cctx, a, nil); err == nil {
				r.okNonce = true
				r.nonce = n
			}
			if bal, err := client.BalanceAt(cctx, a, nil); err == nil && bal != nil {
				r.okBal = true
				r.balBNB = chainabi.WeiToBNB(bal)
			}
			results[idx] = r
		}(i, addr)
	}
	wg.Wait()

	var nChecked, botCnt, bChecked, emptyCnt int
	for _, r := range results {
		if r.okNonce {
			nChecked++
			if r.nonce >= 5000 {
				botCnt++
			}
		}
		if r.okBal {
			bChecked++
			if r.balBNB < 0.02 {
				emptyCnt++
			}
		}
	}

	if nChecked >= 3 && (botCnt >= 3 || botCnt*2 > nChecked) {
		return fmt.Sprintf("BOT_PVP_TRAP(hft_bots=%d/%d, nonce>=5000)", botCnt, nChecked)
	}
	if bChecked >= 3 && (emptyCnt >= 3 || emptyCnt*2 > bChecked) {
		return fmt.Sprintf("EMPTY_FARM_WALLETS(empty=%d/%d, bal<0.02BNB)", emptyCnt, bChecked)
	}
	return ""
}
