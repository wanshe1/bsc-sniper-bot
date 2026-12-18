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
	"github.com/ethereum/go-ethereum/rpc"
)

type PancakeEvaluator struct {
	ethClient *ethclient.Client
	simulator *InspectorSimulator
	goplus    *GoPlusClient

	cfgMu sync.RWMutex
	cfg   config.PancakeRiskConfig
}

func NewPancakeEvaluator(ethClient *ethclient.Client, rpcClient *rpc.Client, cfg config.PancakeRiskConfig) *PancakeEvaluator {
	return &PancakeEvaluator{
		ethClient: ethClient,
		simulator: NewInspectorSimulator(rpcClient),
		goplus:    NewGoPlusClient(),
		cfg:       cfg,
	}
}

func (p *PancakeEvaluator) UpdateConfig(cfg config.PancakeRiskConfig) {
	p.cfgMu.Lock()
	p.cfg = cfg
	p.cfgMu.Unlock()
}

func (p *PancakeEvaluator) getConfig() config.PancakeRiskConfig {
	p.cfgMu.RLock()
	defer p.cfgMu.RUnlock()
	return p.cfg
}

// FindBestPancakePool checks PancakeSwap V2 and V3 factories to locate the deepest WBNB pool for manual inspection/buying.
func (p *PancakeEvaluator) FindBestPancakePool(ctx context.Context, token common.Address) (types.Platform, common.Address, uint32, float64) {
	bestPlatform := types.PlatformPancakeV2
	bestPool := chainabi.ZeroAddr
	var bestFee uint32
	var bestLiq float64

	// Check V2 Pair
	if v2Data, err := chainabi.PancakeV2FactoryABI.Pack("getPair", chainabi.WBNBAddr, token); err == nil {
		fac := chainabi.PancakeV2FactoryAddr
		if out, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &fac, Data: v2Data}, nil); err == nil && len(out) >= 32 {
			pair := common.BytesToAddress(out[:32])
			if pair != chainabi.ZeroAddr {
				liq := p.QueryPoolWBNB(ctx, pair)
				bestPlatform = types.PlatformPancakeV2
				bestPool = pair
				bestLiq = liq
			}
		}
	}

	// Check V3 Pools across standard fee tiers
	facV3 := chainabi.PancakeV3FactoryAddr
	for _, fee := range []uint32{2500, 10000, 500, 100} {
		v3Data, err := chainabi.PancakeV3FactoryABI.Pack("getPool", chainabi.WBNBAddr, token, big.NewInt(int64(fee)))
		if err != nil {
			continue
		}
		out, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &facV3, Data: v3Data}, nil)
		if err != nil || len(out) < 32 {
			continue
		}
		pool := common.BytesToAddress(out[:32])
		if pool == chainabi.ZeroAddr {
			continue
		}
		liq := p.QueryPoolWBNB(ctx, pool)
		if liq > bestLiq {
			bestPlatform = types.PlatformPancakeV3
			bestPool = pool
			bestFee = fee
			bestLiq = liq
		}
	}

	return bestPlatform, bestPool, bestFee, bestLiq
}

func (p *PancakeEvaluator) FetchSymbolName(ctx context.Context, token common.Address) (string, string) {
	var sym, name string
	if symData, err := chainabi.ERC20ABI.Pack("symbol"); err == nil {
		if out, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: symData}, nil); err == nil && len(out) > 0 {
			_ = chainabi.ERC20ABI.UnpackIntoInterface(&sym, "symbol", out)
		}
	}
	if nameData, err := chainabi.ERC20ABI.Pack("name"); err == nil {
		if out, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: nameData}, nil); err == nil && len(out) > 0 {
			_ = chainabi.ERC20ABI.UnpackIntoInterface(&name, "name", out)
		}
	}
	if sym == "" {
		sym = token.Hex()[:8]
	}
	return sym, name
}

func (p *PancakeEvaluator) Evaluate(ctx context.Context, sig *types.TokenSignal) *types.RiskReport {
	start := time.Now()
	cfg := p.getConfig()
	rep := &types.RiskReport{
		Score: 50,
	}

	// Block fresh launchpad-graduated DEX pools where inner-market 10x holders dump in the first seconds
	if cfg.SkipLaunchpadGraduated && sig.Strategy == types.StrategyPancakeNewPool {
		isFourMeme := strings.HasSuffix(strings.ToLower(sig.Token.Hex()), "4444")
		if sig.IsFlapGraduated || isFourMeme {
			rep.RejectReason = "SKIP_GRADUATION_DUMP_TRAP(fresh_launchpad_migration)"
			return rep
		}
	}

	var (
		liqBNB            float64
		ownerRenounced    bool
		lpBurnedPct       float64
		poolTokenSharePct float64
		simRes            *SimResult
		simErr            error
		gpInfo            *GoPlusInfo
		wg                sync.WaitGroup
	)

	simWei := chainabi.BNBToWei(cfg.SimBuyBNB)
	if simWei.Sign() <= 0 {
		simWei = chainabi.BNBToWei(0.02)
	}

	// 1. Atomic EVM Honeypot & Tax Simulation
	wg.Add(1)
	go func() {
		defer wg.Done()
		cctx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		defer cancel()
		if sig.Platform == types.PlatformPancakeV3 {
			simRes, simErr = p.simulator.SimulateV3(cctx, sig.Token, sig.V3Fee, simWei)
		} else {
			simRes, simErr = p.simulator.SimulateV2(cctx, sig.Token, simWei)
		}
	}()

	// 2. On-chain Liquidity Depth, Owner Renounce & V2 LP Burn checks
	wg.Add(1)
	go func() {
		defer wg.Done()
		cctx, cancel := context.WithTimeout(ctx, 2000*time.Millisecond)
		defer cancel()
		if sig.Pool != chainabi.ZeroAddr {
			if wbnbBal, err := p.erc20BalanceOf(cctx, chainabi.WBNBAddr, sig.Pool); err == nil {
				liqBNB = chainabi.WeiToBNB(wbnbBal)
			}
			if sig.Platform == types.PlatformPancakeV2 {
				lpBurnedPct = p.queryV2LPBurnedPct(cctx, sig.Pool)
			}
			poolTokenSharePct = p.queryPoolTokenSharePct(cctx, sig.Token, sig.Pool)
		}
		ownerRenounced = p.checkOwnerRenounced(cctx, sig.Token)
	}()

	// 3. Optional non-blocking GoPlus Security Check
	if cfg.UseGoPlus {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 1100*time.Millisecond)
			defer cancel()
			if info, err := p.goplus.FetchBSCTokenSecurity(cctx, sig.Token); err == nil {
				gpInfo = info
			}
		}()
	}

	wg.Wait()
	rep.EvalLatencyMs = time.Since(start).Milliseconds()
	rep.LiquidityBNB = liqBNB
	rep.OwnerRenounced = ownerRenounced
	rep.LPBurnedPct = lpBurnedPct
	rep.PoolTokenSharePct = poolTokenSharePct

	if simErr != nil || simRes == nil {
		rep.RejectReason = fmt.Sprintf("SIMULATION_ERROR: %v", simErr)
		return rep
	}

	rep.CanBuy = simRes.CanBuy
	rep.CanSell = simRes.CanSell
	rep.BuyTaxBps = simRes.BuyTaxBps
	rep.SellTaxBps = simRes.SellTaxBps
	rep.BuyGas = simRes.BuyGasUsed
	rep.SellGas = simRes.SellGasUsed

	if !simRes.CanBuy || !simRes.CanSell {
		rep.RejectReason = fmt.Sprintf("HONEYPOT_OR_UNTRADABLE(%s)", simRes.FailReason)
		return rep
	}

	if liqBNB < cfg.MinLiquidityBNB {
		rep.RejectReason = fmt.Sprintf("LOW_LIQUIDITY(%.2f < %.2f BNB)", liqBNB, cfg.MinLiquidityBNB)
		return rep
	}

	maxBuyTax, maxSellTax := effectiveTaxCaps(cfg.MaxBuyTaxBps, cfg.MaxSellTaxBps, sig.MaxTaxBps)
	if simRes.BuyTaxBps > maxBuyTax || simRes.SellTaxBps > maxSellTax {
		if sig.Strategy == types.StrategyHotTrending {
			rep.RejectReason = fmt.Sprintf("HOT_EXCESSIVE_TAX(buy=%dbps,sell=%dbps > %d)", simRes.BuyTaxBps, simRes.SellTaxBps, maxSellTax)
		} else {
			rep.RejectReason = fmt.Sprintf("EXCESSIVE_TAX(buy=%dbps,sell=%dbps)", simRes.BuyTaxBps, simRes.SellTaxBps)
		}
		return rep
	}

	if cfg.MaxSellGas > 0 && simRes.SellGasUsed > cfg.MaxSellGas {
		rep.RejectReason = fmt.Sprintf("GAS_BOMB_SELL(%d > %d)", simRes.SellGasUsed, cfg.MaxSellGas)
		return rep
	}

	// GoPlus flags if indexed
	if gpInfo != nil && gpInfo.Found {
		if gpInfo.LockedLPPct > rep.LPBurnedPct {
			rep.LPBurnedPct = gpInfo.LockedLPPct
		}
		rep.IsOpenSource = gpInfo.IsOpenSource
		if gpInfo.IsHoneypot {
			rep.RejectReason = "GOPLUS_FLAGGED_HONEYPOT"
			return rep
		}
		if cfg.RejectMintable && gpInfo.IsMintable {
			rep.RejectReason = "GOPLUS_MINTABLE_CONTRACT"
			return rep
		}
		if cfg.RejectBlacklist && gpInfo.IsBlacklisted {
			rep.RejectReason = "GOPLUS_BLACKLIST_FUNCTION"
			return rep
		}
		if gpInfo.SlippageModifiable {
			rep.Score -= 15
			rep.Warnings = append(rep.Warnings, "Tax/slippage modifiable by owner")
		}
		if gpInfo.CanTakeBackOwner {
			rep.Score -= 20
			rep.Warnings = append(rep.Warnings, "Owner can reclaim ownership")
		}
		if gpInfo.CannotSellAll {
			rep.RejectReason = "GOPLUS_CANNOT_SELL_ALL"
			return rep
		}
		if gpInfo.TransferPausable {
			rep.RejectReason = "GOPLUS_TRANSFER_PAUSABLE"
			return rep
		}
		if gpInfo.SelfDestruct {
			rep.RejectReason = "GOPLUS_SELFDESTRUCT"
			return rep
		}
		if gpInfo.HiddenOwner {
			rep.Score -= 15
			rep.Warnings = append(rep.Warnings, "Hidden owner detected")
		}
		if gpInfo.IsProxy {
			rep.Score -= 12
			rep.Warnings = append(rep.Warnings, "Upgradeable proxy contract")
		}
		if gpInfo.IsAntiWhale {
			rep.Score -= 5
			rep.Warnings = append(rep.Warnings, "Anti-whale restriction enabled")
		}
		if gpInfo.ExternalCall {
			rep.Score -= 10
			rep.Warnings = append(rep.Warnings, "External call in token logic")
		}
		if gpInfo.IsOpenSource {
			rep.Score += 10
		} else {
			rep.Score -= 15
			rep.Warnings = append(rep.Warnings, "Unverified contract source")
		}
	} else {
		rep.Warnings = append(rep.Warnings, "GoPlus not indexed yet (relied on atomic EVM sim)")
	}

	// Mandatory LP Lock/Burn Gate for wild PancakeSwap V2 pools (and V3 when GoPlus explicitly reports lock%)
	if sig.Platform == types.PlatformPancakeV2 && !sig.IsFlapGraduated && cfg.MinLPBurnedPct > 0 {
		if rep.LPBurnedPct < cfg.MinLPBurnedPct {
			rep.RejectReason = fmt.Sprintf("UNLOCKED_LP_RUG_RISK(locked=%.1f%% < %.0f%%)", rep.LPBurnedPct, cfg.MinLPBurnedPct)
			return rep
		}
	} else if sig.Platform == types.PlatformPancakeV3 && !sig.IsFlapGraduated && cfg.MinLPBurnedPct > 0 {
		if gpInfo != nil && gpInfo.Found {
			if rep.LPBurnedPct < cfg.MinLPBurnedPct {
				rep.RejectReason = fmt.Sprintf("UNLOCKED_V3_LP_RISK(locked=%.1f%% < %.0f%%)", rep.LPBurnedPct, cfg.MinLPBurnedPct)
				return rep
			}
		} else {
			rep.Score -= 10
			rep.Warnings = append(rep.Warnings, "V3 LP lock status unverified")
		}
	}

	// Mandatory Pool Circulating Supply Share Gate (fail-closed if RPC couldn't read pool/supply share)
	if sig.Strategy == types.StrategyPancakeNewPool && cfg.MinPoolTokenSharePct > 0 {
		if poolTokenSharePct <= 0 {
			rep.RejectReason = "POOL_SHARE_QUERY_FAILED"
			return rep
		}
		if poolTokenSharePct < cfg.MinPoolTokenSharePct {
			rep.RejectReason = fmt.Sprintf("OUTSIDE_INSIDER_SUPPLY(pool_holds=%.1f%% < %.0f%%)", poolTokenSharePct, cfg.MinPoolTokenSharePct)
			return rep
		}
	}

	// Scoring bonuses
	if sig.IsFlapGraduated {
		rep.IsOpenSource = true
		rep.Score += 20
	}
	if ownerRenounced {
		rep.Score += 12
	}
	if simRes.BuyTaxBps == 0 && simRes.SellTaxBps == 0 {
		rep.Score += 10
	} else if simRes.BuyTaxBps <= 300 && simRes.SellTaxBps <= 300 {
		rep.Score += 5
	}
	if liqBNB >= 20 {
		rep.Score += 12
	} else if liqBNB >= 10 {
		rep.Score += 6
	}
	if rep.LPBurnedPct >= 90 {
		rep.Score += 12
	} else if rep.LPBurnedPct >= 50 {
		rep.Score += 6
	}

	if rep.Score > 100 {
		rep.Score = 100
	}
	if rep.Score < cfg.MinScore {
		rep.RejectReason = fmt.Sprintf("LOW_SCORE(%d < %d)", rep.Score, cfg.MinScore)
		return rep
	}

	rep.Passed = true
	return rep
}

func (p *PancakeEvaluator) QueryPoolWBNB(ctx context.Context, pool common.Address) float64 {
	v, err := p.QueryPoolWBNBChecked(ctx, pool)
	if err != nil {
		return 0
	}
	return v
}

// QueryPoolWBNBChecked distinguishes a real 0-BNB drained pool from a transient RPC error.
func (p *PancakeEvaluator) QueryPoolWBNBChecked(ctx context.Context, pool common.Address) (float64, error) {
	if pool == chainabi.ZeroAddr {
		return 0, fmt.Errorf("zero pool address")
	}
	bal, err := p.erc20BalanceOf(ctx, chainabi.WBNBAddr, pool)
	if err != nil {
		return 0, err
	}
	return chainabi.WeiToBNB(bal), nil
}

// QuickSimCheck runs an atomic eth_call stateOverride buy+sell simulation to detect mid-hold delayed honeypots or dynamic tax hikes.
func (p *PancakeEvaluator) QuickSimCheck(ctx context.Context, platform types.Platform, token common.Address, v3Fee uint32) (*SimResult, error) {
	simWei := chainabi.BNBToWei(0.01)
	if platform == types.PlatformPancakeV3 {
		fee := v3Fee
		if fee == 0 {
			fee = 2500
		}
		return p.simulator.SimulateV3(ctx, token, fee, simWei)
	}
	return p.simulator.SimulateV2(ctx, token, simWei)
}

func (p *PancakeEvaluator) erc20BalanceOf(ctx context.Context, token, holder common.Address) (*big.Int, error) {
	data, err := chainabi.ERC20ABI.Pack("balanceOf", holder)
	if err != nil {
		return nil, err
	}
	out, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: data}, nil)
	if err != nil || len(out) < 32 {
		return nil, fmt.Errorf("balanceOf failed: %w", err)
	}
	return new(big.Int).SetBytes(out[:32]), nil
}

func (p *PancakeEvaluator) checkOwnerRenounced(ctx context.Context, token common.Address) bool {
	data, err := chainabi.ERC20ABI.Pack("owner")
	if err != nil {
		return false
	}
	out, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: data}, nil)
	if err != nil || len(out) < 32 {
		return false
	}
	owner := common.BytesToAddress(out[:32])
	return owner == chainabi.ZeroAddr || owner == chainabi.DeadAddr
}

func (p *PancakeEvaluator) queryV2LPBurnedPct(ctx context.Context, pair common.Address) float64 {
	tsData, _ := chainabi.ERC20ABI.Pack("totalSupply")
	tsOut, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &pair, Data: tsData}, nil)
	if err != nil || len(tsOut) < 32 {
		return 0
	}
	totalSupply := new(big.Int).SetBytes(tsOut[:32])
	if totalSupply.Sign() <= 0 {
		return 0
	}
	// Check burn addresses + major BSC LP Locker contracts (PinkLock V2, PinkLock V1, Mudra) directly on-chain
	lockHolders := []common.Address{
		chainabi.DeadAddr,
		chainabi.ZeroAddr,
		common.HexToAddress("0x407993575c91ce7643a4d4ccacc9a98c36ee1bbe"), // PinkLock02 BSC
		common.HexToAddress("0x7ee058420e5937496f5a2096f04caA7721cF70cc"), // PinkLock V1 BSC
		common.HexToAddress("0xae7e6cabad8d80f0b4e1c4dde2a5db7201ef1252"), // Mudra BSC Locker
	}
	locked := big.NewInt(0)
	for _, holder := range lockHolders {
		if bal, err := p.erc20BalanceOf(ctx, pair, holder); err == nil && bal != nil {
			locked.Add(locked, bal)
		}
	}
	fBurn := new(big.Float).SetInt(locked)
	fTotal := new(big.Float).SetInt(totalSupply)
	ratio, _ := new(big.Float).Quo(fBurn, fTotal).Float64()
	if ratio > 1.0 {
		ratio = 1.0
	}
	return ratio * 100.0
}

// queryPoolTokenSharePct returns (token.balanceOf(pool) / circulatingSupply) * 100.
func (p *PancakeEvaluator) queryPoolTokenSharePct(ctx context.Context, token, pool common.Address) float64 {
	tsData, _ := chainabi.ERC20ABI.Pack("totalSupply")
	tsOut, err := p.ethClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: tsData}, nil)
	if err != nil || len(tsOut) < 32 {
		return 0
	}
	totalSupply := new(big.Int).SetBytes(tsOut[:32])
	if totalSupply.Sign() <= 0 {
		return 0
	}
	poolBal, err := p.erc20BalanceOf(ctx, token, pool)
	if err != nil || poolBal == nil || poolBal.Sign() <= 0 {
		return 0
	}
	deadBal, _ := p.erc20BalanceOf(ctx, token, chainabi.DeadAddr)
	zeroBal, _ := p.erc20BalanceOf(ctx, token, chainabi.ZeroAddr)
	circ := new(big.Int).Set(totalSupply)
	if deadBal != nil {
		circ.Sub(circ, deadBal)
	}
	if zeroBal != nil {
		circ.Sub(circ, zeroBal)
	}
	if circ.Sign() <= 0 {
		return 0
	}
	r, _ := new(big.Float).Quo(new(big.Float).SetInt(poolBal), new(big.Float).SetInt(circ)).Float64()
	if r > 1.0 {
		r = 1.0
	}
	return r * 100.0
}

func effectiveTaxCaps(cfgBuy, cfgSell, sigCap uint64) (uint64, uint64) {
	if sigCap == 0 {
		return cfgBuy, cfgSell
	}
	if cfgBuy == 0 || sigCap < cfgBuy {
		cfgBuy = sigCap
	}
	if cfgSell == 0 || sigCap < cfgSell {
		cfgSell = sigCap
	}
	return cfgBuy, cfgSell
}
