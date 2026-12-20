package risk

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

var flapSystemCreators = map[common.Address]bool{
	chainabi.ZeroAddr:       true,
	chainabi.FlapPortalAddr: true,
	common.HexToAddress("0x90497450f2a706f1951b5bdda52B4E5d16f34C06"): true, // Flap Official VaultPortal
	// NOTE: 0x1de460f363AF910f51726DEf188F9004276Bf4bc removed — observed acting as a bump/wash-bot on Nova/TurkeyCoin.
}

type FlapEvaluator struct {
	ethClient   *ethclient.Client
	cfgMu       sync.RWMutex
	cfg         config.FlapConfig
	ipfsGateway string
	httpClient  *http.Client

	mu             sync.Mutex
	creatorHistory map[common.Address][]time.Time

	ipfsMu           sync.Mutex
	ipfsCache        map[string]ipfsCacheEntry
	ipfsCooldownTill time.Time
}

type ipfsCacheEntry struct {
	socials []string
	at      time.Time
}

func NewFlapEvaluator(ethClient *ethclient.Client, cfg config.FlapConfig, ipfsGateway string) *FlapEvaluator {
	if ipfsGateway == "" {
		ipfsGateway = "https://ipfs.io/ipfs/"
	}
	if !strings.HasSuffix(ipfsGateway, "/") {
		ipfsGateway += "/"
	}
	return &FlapEvaluator{
		ethClient:      ethClient,
		cfg:            cfg,
		ipfsGateway:    ipfsGateway,
		httpClient:     &http.Client{Timeout: 1500 * time.Millisecond},
		creatorHistory: make(map[common.Address][]time.Time),
		ipfsCache:      make(map[string]ipfsCacheEntry),
	}
}

func (e *FlapEvaluator) UpdateConfig(cfg config.FlapConfig) {
	e.cfgMu.Lock()
	e.cfg = cfg
	e.cfgMu.Unlock()
}

func (e *FlapEvaluator) getConfig() config.FlapConfig {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg
}

func IsFlapSystemProxy(addr common.Address) bool {
	return flapSystemCreators[addr]
}

func (e *FlapEvaluator) RecordCreatorDeploy(creator common.Address) int {
	if IsFlapSystemProxy(creator) {
		return 0
	}
	now := time.Now()
	cutoff := now.Add(-60 * time.Minute)

	e.mu.Lock()
	defer e.mu.Unlock()
	prev := e.creatorHistory[creator]
	kept := prev[:0]
	for _, t := range prev {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	kept = append(kept, now)
	e.creatorHistory[creator] = kept
	return len(kept)
}

func (e *FlapEvaluator) CreatorDeployCount(creator common.Address) int {
	if IsFlapSystemProxy(creator) {
		return 0
	}
	cutoff := time.Now().Add(-60 * time.Minute)
	e.mu.Lock()
	defer e.mu.Unlock()
	prev := e.creatorHistory[creator]
	if len(prev) == 0 {
		return 0
	}
	kept := prev[:0]
	for _, t := range prev {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) == 0 {
		delete(e.creatorHistory, creator)
		return 0
	}
	e.creatorHistory[creator] = kept
	return len(kept)
}

func (e *FlapEvaluator) QueryTokenStateV8(ctx context.Context, token common.Address) (*chainabi.FlapTokenStateV8, error) {
	data := make([]byte, 0, 36)
	data = append(data, chainabi.SelGetTokenV8...)
	data = append(data, common.LeftPadBytes(token.Bytes(), 32)...)

	portal := chainabi.FlapPortalAddr
	out, err := e.ethClient.CallContract(ctx, ethereum.CallMsg{
		To:   &portal,
		Data: data,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("call getTokenV8: %w", err)
	}
	return chainabi.DecodeFlapTokenStateV8(out)
}

func (e *FlapEvaluator) IsVerifiedFlapGraduated(ctx context.Context, token, pool common.Address) bool {
	cctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	st, err := e.QueryTokenStateV8(cctx, token)
	if err != nil || st == nil || st.Status == 0 {
		return false
	}
	if pool != chainabi.ZeroAddr && st.Pool != chainabi.ZeroAddr {
		return st.Pool == pool
	}
	return st.Status >= 2
}

func (e *FlapEvaluator) Evaluate(ctx context.Context, sig *types.TokenSignal) *types.RiskReport {
	start := time.Now()
	cfg := e.getConfig()
	rep := &types.RiskReport{
		CanBuy:  true,
		CanSell: true,
		Score:   55,
	}

	var (
		state      *chainabi.FlapTokenStateV8
		stateErr   error
		creatorTxs uint64
		socials    []string
		wg         sync.WaitGroup
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		state, stateErr = e.QueryTokenStateV8(cctx, sig.Token)
	}()

	isSysCreator := IsFlapSystemProxy(sig.Creator)
	if !isSysCreator {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			if n, err := e.ethClient.NonceAt(cctx, sig.Creator, nil); err == nil {
				creatorTxs = n
			}
		}()
	}

	if sig.MetaCID != "" && (cfg.Risk.RequireSocials || strings.HasPrefix(strings.TrimSpace(sig.MetaCID), "{")) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer cancel()
			socials = e.fetchIPFSSocials(cctx, sig.MetaCID)
		}()
	}

	wg.Wait()
	rep.EvalLatencyMs = time.Since(start).Milliseconds()

	if stateErr != nil || state == nil {
		rep.CanBuy = false
		rep.RejectReason = fmt.Sprintf("FLAP_STATE_QUERY_FAILED: %v", stateErr)
		return rep
	}

	rep.BuyTaxBps = state.BuyTaxBps
	rep.SellTaxBps = state.SellTaxBps
	rep.LiquidityBNB = chainabi.WeiToBNB(state.Reserve)
	rep.CreatorTxCount = creatorTxs
	rep.CreatorRecentTokens = e.CreatorDeployCount(sig.Creator)
	rep.SocialLinks = socials
	rep.HasSocials = len(socials) > 0
	rep.IsOpenSource = true
	rep.OwnerRenounced = true
	sig.FlapProgress = state.Progress
	sig.FlapReserveBNB = rep.LiquidityBNB

	if state.Status != 1 {
		rep.CanBuy = false
		rep.RejectReason = fmt.Sprintf("NOT_IN_BONDING_CURVE(status=%d)", state.Status)
		return rep
	}

	if cfg.Risk.PureBNBOnly && state.QuoteToken != chainabi.ZeroAddr && state.QuoteToken != chainabi.WBNBAddr {
		rep.CanBuy = false
		rep.RejectReason = fmt.Sprintf("NON_BNB_QUOTE_TOKEN(%s)", state.QuoteToken.Hex()[:10])
		return rep
	}

	if state.QuoteToken != chainabi.ZeroAddr && !state.NativeToQuoteSwapEnabled {
		rep.CanBuy = false
		rep.RejectReason = "NON_BNB_QUOTE_WITHOUT_AUTO_SWAP"
		return rep
	}

	if cfg.Risk.MinReserveBNB > 0 && rep.LiquidityBNB < cfg.Risk.MinReserveBNB {
		rep.RejectReason = fmt.Sprintf("LOW_CURVE_RESERVE(%.2f < %.2f BNB)", rep.LiquidityBNB, cfg.Risk.MinReserveBNB)
		return rep
	}

	if state.BuyTaxBps > cfg.Risk.MaxBuyTaxBps || state.SellTaxBps > cfg.Risk.MaxSellTaxBps {
		rep.RejectReason = fmt.Sprintf("HIGH_FLAP_TAX(buy=%dbps,sell=%dbps)", state.BuyTaxBps, state.SellTaxBps)
		return rep
	}

	if !isSysCreator {
		if cfg.Risk.MaxCreatorRecentTokens > 0 && rep.CreatorRecentTokens > cfg.Risk.MaxCreatorRecentTokens {
			rep.RejectReason = fmt.Sprintf("SERIAL_DEPLOYER(recent_tokens=%d)", rep.CreatorRecentTokens)
			return rep
		}
		if cfg.Risk.MaxCreatorNonce > 0 && creatorTxs > cfg.Risk.MaxCreatorNonce {
			rep.RejectReason = fmt.Sprintf("BOT_FACTORY_CREATOR(nonce=%d)", creatorTxs)
			return rep
		}
	}

	if cfg.Risk.RequireSocials && !rep.HasSocials {
		rep.RejectReason = "MISSING_SOCIAL_METADATA"
		return rep
	}

	// Score adjustments
	if state.BuyTaxBps == 0 && state.SellTaxBps == 0 {
		rep.Score += 12
	} else if state.BuyTaxBps <= 100 && state.SellTaxBps <= 100 {
		rep.Score += 6
	} else {
		rep.Score -= 6
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("Flap tax token (%d/%d bps)", state.BuyTaxBps, state.SellTaxBps))
	}

	if rep.HasSocials {
		rep.Score += 12
	} else if sig.MetaCID != "" {
		rep.Warnings = append(rep.Warnings, "No verified socials in IPFS metadata")
	}

	if sig.UniqueBuyers >= 8 {
		rep.Score += 14
	} else if sig.UniqueBuyers >= 5 {
		rep.Score += 9
	}

	if sig.MaxBuyerShare > 0 && sig.MaxBuyerShare <= 0.35 {
		rep.Score += 8
	} else if sig.MaxBuyerShare > 0.55 {
		rep.Score -= 15
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("High single buyer share %.0f%%", sig.MaxBuyerShare*100))
	}

	if sig.Strategy == types.StrategyFlapGraduation80 {
		if state.Progress >= 0.80 {
			rep.Score += 12
		} else if state.Progress >= 0.74 {
			rep.Score += 6
		}
	}
	if rep.LiquidityBNB >= 2.0 {
		rep.Score += 5
	}
	if rep.Score > 100 {
		rep.Score = 100
	}

	if rep.Score < cfg.Risk.MinScore {
		rep.RejectReason = fmt.Sprintf("LOW_SCORE(%d < %d)", rep.Score, cfg.Risk.MinScore)
		return rep
	}

	rep.Passed = true
	return rep
}

func (e *FlapEvaluator) fetchIPFSSocials(ctx context.Context, meta string) []string {
	cid := strings.TrimSpace(meta)
	cid = strings.TrimPrefix(cid, "ipfs://")
	if cid == "" {
		return nil
	}
	if strings.HasPrefix(cid, "{") {
		return extractSocialFields([]byte(cid))
	}

	now := time.Now()
	e.ipfsMu.Lock()
	if ent, ok := e.ipfsCache[cid]; ok && now.Sub(ent.at) < 30*time.Minute {
		e.ipfsMu.Unlock()
		return ent.socials
	}
	if now.Before(e.ipfsCooldownTill) {
		e.ipfsMu.Unlock()
		return nil
	}
	e.ipfsMu.Unlock()

	url := e.ipfsGateway + cid
	if strings.HasPrefix(cid, "http://") || strings.HasPrefix(cid, "https://") {
		url = cid
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		e.ipfsMu.Lock()
		e.ipfsCooldownTill = time.Now().Add(5 * time.Minute)
		e.ipfsMu.Unlock()
		log.Printf("[WARN] IPFS metadata HTTP 429 on gateway; backing off 5m (%s)", cid)
		return nil
	}
	if resp.StatusCode != http.StatusOK {
		log.Printf("[WARN] IPFS metadata HTTP %d for %s", resp.StatusCode, cid)
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
	if err != nil {
		return nil
	}
	links := extractSocialFields(body)
	e.ipfsMu.Lock()
	if e.ipfsCache == nil || len(e.ipfsCache) >= 1024 {
		e.ipfsCache = make(map[string]ipfsCacheEntry, 128)
	}
	e.ipfsCache[cid] = ipfsCacheEntry{socials: links, at: time.Now()}
	e.ipfsMu.Unlock()
	return links
}

func extractSocialFields(raw []byte) []string {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	var links []string
	for _, key := range []string{"twitter", "x", "telegram", "website", "url"} {
		if v, ok := m[key].(string); ok {
			v = strings.TrimSpace(v)
			if len(v) > 4 {
				links = append(links, fmt.Sprintf("%s:%s", key, v))
			}
		}
	}
	return links
}
