package risk

import (
	"context"
	"fmt"
	"math/big"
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

// FourMemeEvaluator performs fast on-chain risk evaluation for Four.meme TokenManager2 bonding-curve tokens.
type FourMemeEvaluator struct {
	ethClient *ethclient.Client
	cfgMu     sync.RWMutex
	cfg       config.FlapConfig

	creatorMu      sync.Mutex
	creatorHistory map[common.Address][]time.Time
}

func NewFourMemeEvaluator(ethClient *ethclient.Client, cfg config.FlapConfig) *FourMemeEvaluator {
	return &FourMemeEvaluator{
		ethClient:      ethClient,
		cfg:            cfg,
		creatorHistory: make(map[common.Address][]time.Time),
	}
}

func (e *FourMemeEvaluator) UpdateConfig(cfg config.FlapConfig) {
	e.cfgMu.Lock()
	e.cfg = cfg
	e.cfgMu.Unlock()
}

func (e *FourMemeEvaluator) getConfig() config.FlapConfig {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg
}

func (e *FourMemeEvaluator) RecordCreatorDeploy(creator common.Address) int {
	if creator == chainabi.ZeroAddr {
		return 0
	}
	now := time.Now()
	cutoff := now.Add(-60 * time.Minute)
	e.creatorMu.Lock()
	defer e.creatorMu.Unlock()
	prev := e.creatorHistory[creator]
	kept := prev[:0]
	for _, ts := range prev {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	kept = append(kept, now)
	e.creatorHistory[creator] = kept
	return len(kept)
}

func (e *FourMemeEvaluator) CreatorDeployCount(creator common.Address) int {
	if creator == chainabi.ZeroAddr {
		return 0
	}
	cutoff := time.Now().Add(-60 * time.Minute)
	e.creatorMu.Lock()
	defer e.creatorMu.Unlock()
	prev := e.creatorHistory[creator]
	kept := prev[:0]
	for _, ts := range prev {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) == 0 {
		delete(e.creatorHistory, creator)
		return 0
	}
	e.creatorHistory[creator] = kept
	return len(kept)
}

// QueryTokenInfo calls TokenManagerHelper3.getTokenInfo(token) on BSC Mainnet.
func (e *FourMemeEvaluator) QueryTokenInfo(ctx context.Context, token common.Address) (*chainabi.FourMemeTokenInfo, error) {
	data, err := chainabi.FourMemeHelper3ABI.Pack("getTokenInfo", token)
	if err != nil {
		return nil, err
	}
	helper := chainabi.FourMemeHelper3Addr
	out, err := e.ethClient.CallContract(ctx, ethereum.CallMsg{To: &helper, Data: data}, nil)
	if err != nil {
		return nil, err
	}
	vals, err := chainabi.FourMemeHelper3ABI.Unpack("getTokenInfo", out)
	if err != nil || len(vals) < 12 {
		return nil, fmt.Errorf("unpack getTokenInfo: err=%v len=%d", err, len(vals))
	}

	versionBig, _ := vals[0].(*big.Int)
	tmAddr, _ := vals[1].(common.Address)
	quoteAddr, _ := vals[2].(common.Address)
	lastPrice, _ := vals[3].(*big.Int)
	feeRateBig, _ := vals[4].(*big.Int)
	minFee, _ := vals[5].(*big.Int)
	launchTimeBig, _ := vals[6].(*big.Int)
	offers, _ := vals[7].(*big.Int)
	maxOffers, _ := vals[8].(*big.Int)
	funds, _ := vals[9].(*big.Int)
	maxFunds, _ := vals[10].(*big.Int)
	liqAdded, _ := vals[11].(bool)

	var version, feeRate, launchTime uint64
	if versionBig != nil {
		version = versionBig.Uint64()
	}
	if feeRateBig != nil {
		feeRate = feeRateBig.Uint64()
	}
	if launchTimeBig != nil {
		launchTime = launchTimeBig.Uint64()
	}

	return &chainabi.FourMemeTokenInfo{
		Version:        version,
		TokenManager:   tmAddr,
		Quote:          quoteAddr,
		LastPrice:      lastPrice,
		TradingFeeRate: feeRate,
		MinTradingFee:  minFee,
		LaunchTime:     launchTime,
		Offers:         offers,
		MaxOffers:      maxOffers,
		Funds:          funds,
		MaxFunds:       maxFunds,
		LiquidityAdded: liqAdded,
	}, nil
}

// QueryTokenTaxBps checks if a Four.meme token is a TaxToken (exposes feeRate() in bps).
// Non-tax tokens revert on feeRate() -> returns (0, nil). Transport/RPC errors return non-nil error (fail-closed).
func (e *FourMemeEvaluator) QueryTokenTaxBps(ctx context.Context, token common.Address) (uint64, error) {
	data, err := chainabi.FourMemeTaxTokenABI.Pack("feeRate")
	if err != nil {
		return 0, err
	}
	out, err := e.ethClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: data}, nil)
	if err != nil {
		low := strings.ToLower(err.Error())
		if strings.Contains(low, "revert") || strings.Contains(low, "invalid opcode") || strings.Contains(low, "execution aborted") {
			return 0, nil // standard non-tax token without feeRate()
		}
		return 0, err
	}
	if len(out) < 32 {
		return 0, nil
	}
	v := new(big.Int).SetBytes(out[:32])
	if v.Cmp(big.NewInt(10000)) > 0 {
		return 0, fmt.Errorf("invalid feeRate %s", v.String())
	}
	return v.Uint64(), nil
}

// QueryPancakeV2Pair resolves the PancakeSwap V2 WBNB pair for a graduated Four.meme token.
func (e *FourMemeEvaluator) QueryPancakeV2Pair(ctx context.Context, token common.Address) common.Address {
	data, err := chainabi.PancakeV2FactoryABI.Pack("getPair", token, chainabi.WBNBAddr)
	if err != nil {
		return chainabi.ZeroAddr
	}
	fac := chainabi.PancakeV2FactoryAddr
	out, err := e.ethClient.CallContract(ctx, ethereum.CallMsg{To: &fac, Data: data}, nil)
	if err != nil || len(out) < 32 {
		return chainabi.ZeroAddr
	}
	return common.BytesToAddress(out[12:32])
}

// IsVerifiedFourMemeGraduated reports whether token is a genuine Four.meme token that graduated to PancakeSwap.
func (e *FourMemeEvaluator) IsVerifiedFourMemeGraduated(ctx context.Context, token common.Address) bool {
	cctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	info, err := e.QueryTokenInfo(cctx, token)
	if err != nil || info == nil {
		return false
	}
	return info.Version > 0 && info.TokenManager != chainabi.ZeroAddr && info.LiquidityAdded
}

func (e *FourMemeEvaluator) Evaluate(ctx context.Context, sig *types.TokenSignal) *types.RiskReport {
	start := time.Now()
	cfg := e.getConfig()
	rep := &types.RiskReport{
		Score:          55,
		IsOpenSource:   true,
		OwnerRenounced: true,
		CanBuy:         true,
		CanSell:        true,
	}

	var (
		info        *chainabi.FourMemeTokenInfo
		infoErr     error
		tokenTaxBps uint64
		taxErr      error
		creatorTxs  uint64
		wg          sync.WaitGroup
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		cctx, cancel := context.WithTimeout(ctx, 1800*time.Millisecond)
		defer cancel()
		info, infoErr = e.QueryTokenInfo(cctx, sig.Token)
	}()
	go func() {
		defer wg.Done()
		cctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer cancel()
		tokenTaxBps, taxErr = e.QueryTokenTaxBps(cctx, sig.Token)
	}()

	if sig.Creator != chainabi.ZeroAddr {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
			defer cancel()
			if n, err := e.ethClient.NonceAt(cctx, sig.Creator, nil); err == nil {
				creatorTxs = n
			}
		}()
	}
	wg.Wait()

	rep.EvalLatencyMs = time.Since(start).Milliseconds()

	if infoErr != nil || info == nil {
		rep.CanBuy = false
		rep.CanSell = false
		rep.RejectReason = fmt.Sprintf("FOURMEME_STATE_QUERY_FAILED: %v", infoErr)
		return rep
	}
	if taxErr != nil {
		rep.CanBuy = false
		rep.CanSell = false
		rep.RejectReason = fmt.Sprintf("FOURMEME_TAX_QUERY_FAILED: %v", taxErr)
		return rep
	}

	if info.Version != 2 || info.TokenManager != chainabi.FourMemeManager2Addr {
		rep.CanBuy = false
		rep.CanSell = false
		rep.RejectReason = fmt.Sprintf("UNSUPPORTED_FOURMEME_VERSION(v=%d,tm=%s)", info.Version, info.TokenManager.Hex()[:10])
		return rep
	}

	if info.LiquidityAdded {
		rep.RejectReason = "NOT_IN_BONDING_CURVE(graduated)"
		return rep
	}

	// Only native BNB quote pools (quote == 0x0) are supported directly; reject USD1/USDT/ASTER quote pools.
	if cfg.Risk.PureBNBOnly && info.Quote != chainabi.ZeroAddr {
		rep.RejectReason = fmt.Sprintf("NON_BNB_QUOTE_TOKEN(%s)", info.Quote.Hex()[:10])
		return rep
	}

	totalTaxBps := info.TradingFeeRate + tokenTaxBps
	rep.BuyTaxBps = totalTaxBps
	rep.SellTaxBps = totalTaxBps
	rep.LiquidityBNB = chainabi.WeiToBNB(info.Funds)
	rep.CreatorTxCount = creatorTxs
	rep.CreatorRecentTokens = e.CreatorDeployCount(sig.Creator)
	sig.FlapProgress = info.Progress()
	sig.FlapReserveBNB = rep.LiquidityBNB

	if rep.LiquidityBNB < cfg.Risk.MinReserveBNB {
		rep.RejectReason = fmt.Sprintf("LOW_CURVE_RESERVE(%.2f < %.2f BNB)", rep.LiquidityBNB, cfg.Risk.MinReserveBNB)
		return rep
	}

	if totalTaxBps > cfg.Risk.MaxBuyTaxBps || totalTaxBps > cfg.Risk.MaxSellTaxBps {
		rep.RejectReason = fmt.Sprintf("HIGH_FOURMEME_TAX(fee=%dbps,tokenTax=%dbps)", info.TradingFeeRate, tokenTaxBps)
		return rep
	}

	if sig.Creator != chainabi.ZeroAddr {
		if cfg.Risk.MaxCreatorRecentTokens > 0 && rep.CreatorRecentTokens > cfg.Risk.MaxCreatorRecentTokens {
			rep.RejectReason = fmt.Sprintf("SERIAL_DEPLOYER(recent_tokens=%d)", rep.CreatorRecentTokens)
			return rep
		}
		if cfg.Risk.MaxCreatorNonce > 0 && creatorTxs > cfg.Risk.MaxCreatorNonce {
			rep.RejectReason = fmt.Sprintf("BOT_FACTORY_CREATOR(nonce=%d)", creatorTxs)
			return rep
		}
	}

	// Score calculation (aligned with FlapEvaluator)
	if totalTaxBps == 0 {
		rep.Score += 12
	} else if totalTaxBps <= 100 {
		rep.Score += 6
	} else {
		rep.Score -= 4
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("Four.meme tax token (%d bps)", totalTaxBps))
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

	if sig.Strategy == types.StrategyFourMemeGraduation80 && sig.FlapProgress >= 0.80 {
		rep.Score += 12
	}
	if rep.LiquidityBNB >= 3.0 {
		rep.Score += 8
	} else if rep.LiquidityBNB >= 2.0 {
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
