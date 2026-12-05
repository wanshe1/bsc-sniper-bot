package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/journal"
	"bsc-sniper-bot/internal/risk"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

// HotTrendingMonitor implements Plan B: polls GeckoTerminal's free public BSC trending & new-pool endpoints
// (zero API key) to catch deep-liquidity ($18k-$500k) PancakeSwap V2/V3 breakout tokens for +25%/+45% scalps.
type HotTrendingMonitor struct {
	httpClient   *http.Client
	ethClient    *ethclient.Client
	cfgMu        sync.RWMutex
	cfg          config.HotChaseConfig
	flapEval     *risk.FlapEvaluator
	fourMemeEval *risk.FourMemeEvaluator
	signalCh     chan<- *types.TokenSignal

	mu        sync.Mutex
	cooldown  map[common.Address]time.Time
	skipLogAt map[string]time.Time // dedup key ("0xaddr:CODE") -> last log time for transient skips
}

func NewHotTrendingMonitor(
	ethClient *ethclient.Client,
	cfg config.HotChaseConfig,
	flapEval *risk.FlapEvaluator,
	fourMemeEval *risk.FourMemeEvaluator,
	signalCh chan<- *types.TokenSignal,
) *HotTrendingMonitor {
	return &HotTrendingMonitor{
		httpClient:   &http.Client{Timeout: 10 * time.Second},
		ethClient:    ethClient,
		cfg:          cfg,
		flapEval:     flapEval,
		fourMemeEval: fourMemeEval,
		signalCh:     signalCh,
		cooldown:     make(map[common.Address]time.Time),
		skipLogAt:    make(map[string]time.Time),
	}
}

func (m *HotTrendingMonitor) UpdateConfig(cfg config.HotChaseConfig) {
	m.cfgMu.Lock()
	m.cfg = cfg
	m.cfgMu.Unlock()
}

func (m *HotTrendingMonitor) getConfig() config.HotChaseConfig {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.cfg
}

func (m *HotTrendingMonitor) Start(ctx context.Context) {
	go m.pollLoop(ctx)
}

func (m *HotTrendingMonitor) pollLoop(ctx context.Context) {
	endpoints := []string{
		"https://api.geckoterminal.com/api/v2/networks/bsc/trending_pools?duration=5m&page=1",
		"https://api.geckoterminal.com/api/v2/networks/bsc/trending_pools?duration=1h&page=1",
		"https://api.geckoterminal.com/api/v2/networks/bsc/new_pools?page=1",
	}

	// Small startup delay so RPC pool & WebUI finish init first
	select {
	case <-ctx.Done():
		return
	case <-time.After(5 * time.Second):
	}

	cycle := 0
	for {
		cfg := m.getConfig()
		intervalSec := cfg.OuterTrend.PollSeconds
		if intervalSec < 10 {
			intervalSec = 20
		}
		if cfg.Enabled && cfg.OuterTrend.Enabled {
			// Poll 1 endpoint per cycle (or 5m trending + alternating 1h/new_pools) to stay well within free rate limit
			m.scanEndpoint(ctx, endpoints[0], cfg.OuterTrend)
			m.scanEndpoint(ctx, endpoints[1+(cycle%2)], cfg.OuterTrend)
			cycle++
			m.gcCooldowns()
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(intervalSec) * time.Second):
		}
	}
}

type gtPoolsResp struct {
	Data []gtPool `json:"data"`
}

type gtPool struct {
	ID         string `json:"id"`
	Attributes struct {
		Name                  string `json:"name"`
		Address               string `json:"address"`
		PoolCreatedAt         string `json:"pool_created_at"`
		ReserveInUSD          string `json:"reserve_in_usd"`
		PriceChangePercentage struct {
			M5 string `json:"m5"`
			H1 string `json:"h1"`
		} `json:"price_change_percentage"`
		VolumeUSD struct {
			M5 string `json:"m5"`
		} `json:"volume_usd"`
		Transactions struct {
			M5 struct {
				Buys    int `json:"buys"`
				Sells   int `json:"sells"`
				Buyers  int `json:"buyers"`
				Sellers int `json:"sellers"`
			} `json:"m5"`
		} `json:"transactions"`
	} `json:"attributes"`
	Relationships struct {
		BaseToken struct {
			Data struct {
				ID string `json:"id"`
			} `json:"data"`
		} `json:"base_token"`
		QuoteToken struct {
			Data struct {
				ID string `json:"id"`
			} `json:"data"`
		} `json:"quote_token"`
		Dex struct {
			Data struct {
				ID string `json:"id"`
			} `json:"data"`
		} `json:"dex"`
	} `json:"relationships"`
}

func (m *HotTrendingMonitor) scanEndpoint(ctx context.Context, url string, cfg config.HotOuterTrendConfig) {
	rctx, cancel := context.WithTimeout(ctx, 9*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, url, nil)
	if err != nil {
		return
	}
	req.Header.Set("User-Agent", "Mozilla/5.0")
	req.Header.Set("Accept", "application/json")

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}

	var payload gtPoolsResp
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return
	}

	wbnbLower := strings.ToLower(chainabi.WBNBAddr.Hex())
	now := time.Now()
	cdDur := time.Duration(cfg.CooldownMinutes) * time.Minute
	if cdDur <= 0 {
		cdDur = 30 * time.Minute
	}

	for _, p := range payload.Data {
		dexID := strings.ToLower(p.Relationships.Dex.Data.ID)
		var platform types.Platform
		var v3Fee uint32
		switch dexID {
		case "pancakeswap_v2":
			platform = types.PlatformPancakeV2
		case "pancakeswap-v3-bsc":
			platform = types.PlatformPancakeV3
			v3Fee = parseV3FeeFromPoolName(p.Attributes.Name)
		default:
			continue // Only trade PancakeSwap V2 / V3 pools our router supports
		}

		baseAddrStr := stripNetworkPrefix(p.Relationships.BaseToken.Data.ID)
		quoteAddrStr := stripNetworkPrefix(p.Relationships.QuoteToken.Data.ID)
		if !common.IsHexAddress(baseAddrStr) || !common.IsHexAddress(quoteAddrStr) || !common.IsHexAddress(p.Attributes.Address) {
			continue
		}

		// Require WBNB as one side of the pool
		var tokenAddr common.Address
		if strings.EqualFold(quoteAddrStr, wbnbLower) {
			tokenAddr = common.HexToAddress(baseAddrStr)
		} else if strings.EqualFold(baseAddrStr, wbnbLower) {
			tokenAddr = common.HexToAddress(quoteAddrStr)
		} else {
			continue
		}
		if tokenAddr == chainabi.WBNBAddr || tokenAddr == chainabi.ZeroAddr {
			continue
		}
		// Skip well-known blue-chip stables/majors
		if isMajorBlueChip(tokenAddr) {
			continue
		}

		poolAddr := common.HexToAddress(p.Attributes.Address)
		liqUSD, _ := strconv.ParseFloat(p.Attributes.ReserveInUSD, 64)
		vol5USD, _ := strconv.ParseFloat(p.Attributes.VolumeUSD.M5, 64)
		m5Pct, _ := strconv.ParseFloat(p.Attributes.PriceChangePercentage.M5, 64)
		h1Pct, _ := strconv.ParseFloat(p.Attributes.PriceChangePercentage.H1, 64)
		buys := p.Attributes.Transactions.M5.Buys
		sells := p.Attributes.Transactions.M5.Sells
		buyers := p.Attributes.Transactions.M5.Buyers

		// Quick pre-filters (silent skip for non-trending noise)
		if liqUSD < cfg.MinLiquidityUSD || (cfg.MaxLiquidityUSD > 0 && liqUSD > cfg.MaxLiquidityUSD) {
			continue
		}
		if buys < cfg.MinM5Buys || vol5USD < cfg.MinM5VolumeUSD {
			continue
		}
		if m5Pct < cfg.MinM5ChangePct {
			continue
		}

		// Cooldown check per token
		m.mu.Lock()
		if last, ok := m.cooldown[tokenAddr]; ok && now.Sub(last) < cdDur {
			m.mu.Unlock()
			continue
		}
		m.mu.Unlock()

		sym := extractSymbolFromPoolName(p.Attributes.Name)

		// Meaningful hot-chase safety filters (recorded to journal so we can review accuracy)
		var rejectReason string
		if cfg.MinPoolAgeMin > 0 && p.Attributes.PoolCreatedAt != "" {
			if createdAt, err := time.Parse(time.RFC3339, p.Attributes.PoolCreatedAt); err == nil {
				ageMin := now.Sub(createdAt).Minutes()
				if ageMin < cfg.MinPoolAgeMin {
					rejectReason = fmt.Sprintf("HOT_TOO_YOUNG(age=%.1fm < %.1fm)", ageMin, cfg.MinPoolAgeMin)
				}
			}
		}
		if rejectReason == "" && sells < cfg.MinM5Sells {
			rejectReason = fmt.Sprintf("HOT_ZERO_OR_LOW_SELLS(m5 sells=%d < %d, possible honeypot)", sells, cfg.MinM5Sells)
		}
		if rejectReason == "" && sells > 0 && float64(buys)/float64(sells) < cfg.MinBuySellRatio {
			rejectReason = fmt.Sprintf("HOT_WEAK_BUY_RATIO(m5 %d/%d=%.2f < %.2f)", buys, sells, float64(buys)/float64(sells), cfg.MinBuySellRatio)
		}
		if rejectReason == "" && cfg.MaxM5ChangePct > 0 && m5Pct > cfg.MaxM5ChangePct {
			rejectReason = fmt.Sprintf("HOT_OVEREXTENDED_M5(+%.1f%% > +%.1f%%)", m5Pct, cfg.MaxM5ChangePct)
		}
		if rejectReason == "" && cfg.MaxH1ChangePct > 0 && h1Pct > cfg.MaxH1ChangePct {
			rejectReason = fmt.Sprintf("HOT_OVEREXTENDED_H1(+%.1f%% > +%.1f%%)", h1Pct, cfg.MaxH1ChangePct)
		}
		// On-chain BNB-denominated order flow (count-based GeckoTerminal B/S is gamed by volume-bot farms)
		if rejectReason == "" {
			flowReject, fst := checkHotPoolFlow(ctx, m.ethClient, poolAddr, tokenAddr, cfg)
			if flowReject != "" {
				rejectReason = flowReject
			} else {
				log.Printf("[HotTrend-Flow] %s OK: buy %.2f BNB (%d) / sell %.2f BNB (%d) ratio=%.2f maxBlockSell=%.2f BNB (%.1f%% of %.1f) blocks %d-%d",
					sym, fst.BuyBNB, fst.Buys, fst.SellBNB, fst.Sells, fst.SellBuyRatio(),
					fst.MaxBlockSellBNB, fst.MaxBlockSellReservePct(), fst.ReserveBNB, fst.FromBlock, fst.ToBlock)
			}
		}

		if rejectReason != "" {
			sticky := isStickyHotReject(rejectReason)
			shouldLog := true
			m.mu.Lock()
			if sticky {
				// Only apply full 30m cooldown for real rejections (overextended / confirmed wash-sell farm).
				// Transient conditions (HOT_TOO_YOUNG, HOT_WEAK_BUY_RATIO, HOT_ZERO_OR_LOW_SELLS, HOT_FLOW_UNVERIFIED)
				// must NOT lock out the pool for 30m or we miss every breakout the moment it turns 3.0m old.
				m.cooldown[tokenAddr] = now
			} else {
				logKey := tokenAddr.Hex() + ":" + journal.CodeOf(rejectReason)
				if last, ok := m.skipLogAt[logKey]; ok && now.Sub(last) < 5*time.Minute {
					shouldLog = false
				} else {
					m.skipLogAt[logKey] = now
				}
			}
			m.mu.Unlock()

			if shouldLog {
				log.Printf("[HotTrend-Filter] Skip %s (%s) liq=$%.0f m5=%+.1f%% B/S=%d/%d | %s",
					sym, tokenAddr.Hex()[:10], liqUSD, m5Pct, buys, sells, rejectReason)
				journal.Record(journal.Entry{
					Token: tokenAddr.Hex(), Symbol: sym, Platform: string(platform),
					Strategy: string(types.StrategyHotTrending), Stage: journal.StageHotFilter,
					Detail: rejectReason,
				})
			}
			continue
		}

		// Passed all filters -> put token on full cooldown before emitting buy signal.
		m.mu.Lock()
		m.cooldown[tokenAddr] = now
		m.mu.Unlock()

		// Check if token is a verified graduated Flap or Four.meme launchpad token (allows secondary breakout after dump!)
		isGrad := false
		if m.flapEval != nil && m.flapEval.IsVerifiedFlapGraduated(ctx, tokenAddr, poolAddr) {
			isGrad = true
		} else if m.fourMemeEval != nil && m.fourMemeEval.IsVerifiedFourMemeGraduated(ctx, tokenAddr) {
			isGrad = true
		}

		maxTaxBps := cfg.MaxTaxBps
		if maxTaxBps == 0 {
			maxTaxBps = 100
		}

		sig := &types.TokenSignal{
			ID:              fmt.Sprintf("hot-%s-%d", tokenAddr.Hex()[:10], now.Unix()),
			Platform:        platform,
			Strategy:        types.StrategyHotTrending,
			Token:           tokenAddr,
			Pool:            poolAddr,
			V3Fee:           v3Fee,
			Name:            sym,
			Symbol:          sym,
			UniqueBuyers:    buyers,
			BuyCount:        buys,
			SellCount:       sells,
			IsFlapGraduated: isGrad,
			MaxTaxBps:       maxTaxBps,
			DetectedAt:      now,
		}
		log.Printf("[HotTrend] Candidate %s (%s | %s) liq=$%.0f vol5=$%.0f m5=%+.1f%% 1h=%+.1f%% B/S=%d/%d grad=%v -> Risk Eval",
			sym, platform, tokenAddr.Hex(), liqUSD, vol5USD, m5Pct, h1Pct, buys, sells, isGrad)

		select {
		case m.signalCh <- sig:
		default:
			log.Printf("[WARN] Signal queue full, dropping HotTrend signal %s", tokenAddr.Hex())
		}
	}
}

func (m *HotTrendingMonitor) gcCooldowns() {
	cutoff := time.Now().Add(-2 * time.Hour)
	logCutoff := time.Now().Add(-15 * time.Minute)
	m.mu.Lock()
	for a, t := range m.cooldown {
		if t.Before(cutoff) {
			delete(m.cooldown, a)
		}
	}
	for k, t := range m.skipLogAt {
		if t.Before(logCutoff) {
			delete(m.skipLogAt, k)
		}
	}
	m.mu.Unlock()
}

// isStickyHotReject distinguishes permanent/structural rejections (worth a full 30m cooldown)
// from transient early-pool conditions (e.g. age=2.8m < 3.0m) that should be re-evaluated on the next poll.
func isStickyHotReject(reason string) bool {
	for _, prefix := range []string{
		"HOT_OVEREXTENDED_M5",
		"HOT_OVEREXTENDED_H1",
		"HOT_SELL_BURST_FARM",
		"HOT_FLOW_SELL_HEAVY",
	} {
		if strings.HasPrefix(reason, prefix) {
			return true
		}
	}
	return false
}

func stripNetworkPrefix(id string) string {
	if i := strings.IndexByte(id, '_'); i >= 0 && i+1 < len(id) {
		return id[i+1:]
	}
	return id
}

func extractSymbolFromPoolName(name string) string {
	parts := strings.Split(name, "/")
	if len(parts) == 0 {
		return name
	}
	s := strings.TrimSpace(parts[0])
	if strings.EqualFold(s, "WBNB") && len(parts) > 1 {
		s = strings.Fields(strings.TrimSpace(parts[1]))[0]
	}
	return s
}

func parseV3FeeFromPoolName(name string) uint32 {
	fields := strings.Fields(name)
	for _, f := range fields {
		if strings.HasSuffix(f, "%") {
			if v, err := strconv.ParseFloat(strings.TrimSuffix(f, "%"), 64); err == nil {
				bps := uint32(v * 10000)
				if bps == 100 || bps == 500 || bps == 2500 || bps == 10000 {
					return bps
				}
			}
		}
	}
	return 2500
}

func isMajorBlueChip(addr common.Address) bool {
	switch strings.ToLower(addr.Hex()) {
	case "0x55d398326f99059ff775485246999027b3197955", // USDT
		"0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d", // USDC
		"0xe9e7cea3dedca5984780bafc599bd69add087d56", // BUSD
		"0x0e09fabb73bd3ade0a17ecc321fd13a19e81ce82", // CAKE
		"0x2170ed0880ac9a755fd29b2688956bd959f933f8", // ETH
		"0x7130d2a12b9bcbfae4f2634d864a1df1ce3ead9c": // BTCB
		return true
	}
	return false
}
