package trader

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"log"
	"math/big"
	"strings"
	"sync"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/risk"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
)

type BuyResult struct {
	TokensReceived *big.Int
	CostBNB        float64
	GasBNB         float64
	TxHash         string
}

type SellResult struct {
	BNBReceived float64
	GasBNB      float64
	TokensSold  *big.Int
	TxHash      string
}

// ReceiptTimeoutError is returned when a live transaction was already broadcast but its receipt
// did not arrive within the synchronous wait window. Callers MUST treat the tx as in-flight
// (never blindly retry/re-buy) and reconcile it asynchronously via ReconcileBuyReceipt / ReconcileSellReceipt.
type ReceiptTimeoutError struct {
	TxHash         string
	ReservedGasBNB float64
	GasPrice       *big.Int
	IsBuy          bool
	BuyBNB         float64
	BuyBalBefore   *big.Int
	TxMinOut       *big.Int
	Token          common.Address
	Spender        common.Address
	Platform       types.Platform
	PreApprove     bool
	SellAmount     *big.Int
	QuotedT0       *big.Int
	BNBBefore      *big.Int
}

func (e *ReceiptTimeoutError) Error() string {
	return fmt.Sprintf("timeout waiting receipt for %s", e.TxHash)
}

type WalletStatus struct {
	DryRun        bool    `json:"dry_run"`
	StrictSim     bool    `json:"strict_sim"`
	HasPrivateKey bool    `json:"has_private_key"`
	WalletAddress string  `json:"wallet_address"`
	BalanceBNB    float64 `json:"balance_bnb"`
}

type flapQuoteParams struct {
	InputToken  common.Address
	OutputToken common.Address
	InputAmount *big.Int
}

type flapSwapParams struct {
	InputToken      common.Address
	OutputToken     common.Address
	InputAmount     *big.Int
	MinOutputAmount *big.Int
	PermitData      []byte
}

type v3QuoteSingleParams struct {
	TokenIn           common.Address
	TokenOut          common.Address
	AmountIn          *big.Int
	Fee               *big.Int
	SqrtPriceLimitX96 *big.Int
}

type v3ExactInputSingleParams struct {
	TokenIn           common.Address
	TokenOut          common.Address
	Fee               *big.Int
	Recipient         common.Address
	AmountIn          *big.Int
	AmountOutMinimum  *big.Int
	SqrtPriceLimitX96 *big.Int
}

type Executor struct {
	httpClient     *ethclient.Client
	antiMevClients []*ethclient.Client
	pancakeEval    *risk.PancakeEvaluator
	chainID        *big.Int

	cfgMu      sync.RWMutex
	cfg        config.ExecutionConfig
	privKey    *ecdsa.PrivateKey
	walletAddr common.Address

	txMu      sync.Mutex
	nonceMu   sync.Mutex
	nextNonce uint64
	nonceInit bool

	approveMu       sync.Mutex
	approveInFlight map[string]chan struct{}

	guard *txGuard
}

func NewExecutor(
	httpClient *ethclient.Client,
	antiMevClients []*ethclient.Client,
	pancakeEval *risk.PancakeEvaluator,
	cfg config.ExecutionConfig,
	chainID int64,
) (*Executor, error) {
	ex := &Executor{
		httpClient:      httpClient,
		antiMevClients:  antiMevClients,
		pancakeEval:     pancakeEval,
		chainID:         big.NewInt(chainID),
		approveInFlight: make(map[string]chan struct{}),
		guard:           newTxGuard(""),
	}
	if err := ex.UpdateConfig(cfg); err != nil {
		return nil, err
	}
	return ex, nil
}

// SetGuardDataDir attaches persistent storage for the global gas/revert circuit breaker (tx_guard.json).
func (e *Executor) SetGuardDataDir(dir string) {
	if e.guard != nil {
		e.guard.SetDataDir(dir)
	}
}

func (e *Executor) GuardStatus() TxGuardStatus {
	e.cfgMu.RLock()
	cfg := e.cfg
	e.cfgMu.RUnlock()
	if e.guard == nil {
		return TxGuardStatus{}
	}
	return e.guard.Status(time.Now(), cfg.MaxDailyGasBNB, cfg.MaxConsecReverts, cfg.MaxLiveTxPerMinute)
}

func (e *Executor) ResetGuard(resetDailyGas bool) {
	if e.guard != nil {
		e.guard.Reset(resetDailyGas)
	}
}

// SetGuardAlertFunc registers a callback invoked when the global live TxGuard trips.
func (e *Executor) SetGuardAlertFunc(fn func(reason string)) {
	if e.guard != nil {
		e.guard.SetOnTrip(fn)
	}
}

func (e *Executor) ChainID() int64 {
	if e.chainID == nil {
		return 0
	}
	return e.chainID.Int64()
}

func (e *Executor) UpdateConfig(cfg config.ExecutionConfig) error {
	var pk *ecdsa.PrivateKey
	var addr common.Address
	rawKey := strings.TrimPrefix(strings.TrimSpace(cfg.PrivateKey), "0x")
	if rawKey != "" && rawKey != "********" {
		parsed, err := crypto.HexToECDSA(rawKey)
		if err != nil {
			return fmt.Errorf("私钥格式无效: %w", err)
		}
		pk = parsed
		addr = crypto.PubkeyToAddress(parsed.PublicKey)
	}

	e.cfgMu.Lock()
	if rawKey == "********" {
		cfg.PrivateKey = e.cfg.PrivateKey
		pk = e.privKey
		addr = e.walletAddr
	}
	if !cfg.DryRun && pk == nil {
		e.cfgMu.Unlock()
		return errors.New("开启实盘模式必须先填入有效的热钱包私钥")
	}
	prevAddr := e.walletAddr
	e.cfg = cfg
	e.privKey = pk
	e.walletAddr = addr
	e.cfgMu.Unlock()

	if addr != prevAddr {
		e.resetNonce()
		if prevAddr != (common.Address{}) && addr != (common.Address{}) && e.guard != nil {
			e.guard.Reset(true)
		}
	}
	if pk != nil {
		log.Printf("[Executor] Config active: wallet=%s dry_run=%v(strict) buy=%.4f BNB", addr.Hex(), cfg.DryRun, cfg.BuyAmountBNB)
	} else {
		log.Printf("[Executor] Config active: STRICT-SIM mode (next-block fill + live gas + dynamic honeypot check, buy=%.4f BNB)", cfg.BuyAmountBNB)
	}
	return nil
}

func (e *Executor) IsDryRun() bool {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg.DryRun
}

func (e *Executor) GetWalletStatus(ctx context.Context) WalletStatus {
	e.cfgMu.RLock()
	cfg := e.cfg
	hasKey := e.privKey != nil
	addr := e.walletAddr
	e.cfgMu.RUnlock()

	st := WalletStatus{
		DryRun:        cfg.DryRun,
		StrictSim:     cfg.DryRun,
		HasPrivateKey: hasKey,
	}
	if hasKey {
		st.WalletAddress = addr.Hex()
		cctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		if bal, err := e.httpClient.BalanceAt(cctx, addr, nil); err == nil {
			st.BalanceBNB = chainabi.WeiToBNB(bal)
		}
		cancel()
	}
	return st
}

// waitNextBSCBlock enforces realistic mempool broadcast -> next BSC block sealing latency.
func (e *Executor) waitNextBSCBlock(ctx context.Context) (uint64, uint64) {
	b0, _ := e.httpClient.BlockNumber(ctx)
	start := time.Now()
	// Minimum propagation + sealing latency (~800ms on BSC)
	select {
	case <-ctx.Done():
		return b0, b0
	case <-time.After(800 * time.Millisecond):
	}

	deadline := start.Add(2200 * time.Millisecond)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		b1, err := e.httpClient.BlockNumber(ctx)
		if err == nil && b0 > 0 && b1 > b0 {
			return b0, b1
		}
		if time.Now().After(deadline) {
			return b0, b0 + 1
		}
		select {
		case <-ctx.Done():
			return b0, b0
		case <-ticker.C:
		}
	}
}

func (e *Executor) estimateGasCostBNB(ctx context.Context, cfg config.ExecutionConfig, gasUnits uint64) float64 {
	if gasUnits == 0 {
		gasUnits = 150000
	}
	gp, err := e.suggestBoostedGasPrice(ctx, cfg)
	if err != nil || gp.Sign() <= 0 {
		gp = big.NewInt(100_000_000) // 0.1 Gwei conservative BSC fallback for dry-run estimation
	}
	feeWei := new(big.Int).Mul(gp, new(big.Int).SetUint64(gasUnits))
	return chainabi.WeiToBNB(feeWei)
}

func (e *Executor) QuoteBuyTokens(ctx context.Context, platform types.Platform, token common.Address, v3Fee uint32, buyWei *big.Int) (*big.Int, error) {
	switch platform {
	case types.PlatformFlap:
		data, err := chainabi.FlapPortalABI.Pack("quoteExactInput", flapQuoteParams{
			InputToken:  chainabi.ZeroAddr,
			OutputToken: token,
			InputAmount: buyWei,
		})
		if err != nil {
			return nil, err
		}
		portal := chainabi.FlapPortalAddr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &portal, Data: data}, nil)
		if err != nil || len(out) < 32 {
			return nil, fmt.Errorf("flap quote buy failed: %w", err)
		}
		return new(big.Int).SetBytes(out[:32]), nil

	case types.PlatformFourMeme:
		data, err := chainabi.FourMemeHelper3ABI.Pack("tryBuy", token, big.NewInt(0), buyWei)
		if err != nil {
			return nil, err
		}
		helper := chainabi.FourMemeHelper3Addr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &helper, Data: data}, nil)
		if err != nil {
			return nil, fmt.Errorf("fourmeme tryBuy failed: %w", err)
		}
		vals, err := chainabi.FourMemeHelper3ABI.Unpack("tryBuy", out)
		if err != nil || len(vals) < 3 {
			return nil, fmt.Errorf("unpack fourmeme tryBuy: %w", err)
		}
		estAmt, _ := vals[2].(*big.Int)
		if estAmt == nil || estAmt.Sign() <= 0 {
			return nil, errors.New("fourmeme tryBuy returned 0 tokens")
		}
		return estAmt, nil

	case types.PlatformPancakeV2:
		path := []common.Address{chainabi.WBNBAddr, token}
		data, err := chainabi.PancakeV2RouterABI.Pack("getAmountsOut", buyWei, path)
		if err != nil {
			return nil, err
		}
		router := chainabi.PancakeV2RouterAddr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &router, Data: data}, nil)
		if err != nil {
			return nil, fmt.Errorf("v2 getAmountsOut buy failed: %w", err)
		}
		var amounts []*big.Int
		if err := chainabi.PancakeV2RouterABI.UnpackIntoInterface(&amounts, "getAmountsOut", out); err != nil || len(amounts) < 2 {
			return nil, fmt.Errorf("unpack getAmountsOut: %w", err)
		}
		return amounts[1], nil

	case types.PlatformPancakeV3:
		fee := v3Fee
		if fee == 0 {
			fee = 2500
		}
		data, err := chainabi.PancakeV3QuoterABI.Pack("quoteExactInputSingle", v3QuoteSingleParams{
			TokenIn:           chainabi.WBNBAddr,
			TokenOut:          token,
			AmountIn:          buyWei,
			Fee:               big.NewInt(int64(fee)),
			SqrtPriceLimitX96: big.NewInt(0),
		})
		if err != nil {
			return nil, err
		}
		quoter := chainabi.PancakeV3QuoterV2Addr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &quoter, Data: data}, nil)
		if err != nil || len(out) < 32 {
			return nil, fmt.Errorf("v3 quote buy failed: %w", err)
		}
		return new(big.Int).SetBytes(out[:32]), nil

	default:
		return nil, fmt.Errorf("unsupported platform %s", platform)
	}
}

func (e *Executor) QuoteSellBNB(ctx context.Context, platform types.Platform, token common.Address, v3Fee uint32, tokenAmt *big.Int) (*big.Int, error) {
	if tokenAmt == nil || tokenAmt.Sign() <= 0 {
		return big.NewInt(0), nil
	}
	switch platform {
	case types.PlatformFlap:
		data, err := chainabi.FlapPortalABI.Pack("quoteExactInput", flapQuoteParams{
			InputToken:  token,
			OutputToken: chainabi.ZeroAddr,
			InputAmount: tokenAmt,
		})
		if err != nil {
			return nil, err
		}
		portal := chainabi.FlapPortalAddr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &portal, Data: data}, nil)
		if err != nil || len(out) < 32 {
			return nil, fmt.Errorf("flap quote sell failed: %w", err)
		}
		return new(big.Int).SetBytes(out[:32]), nil

	case types.PlatformFourMeme:
		data, err := chainabi.FourMemeHelper3ABI.Pack("trySell", token, tokenAmt)
		if err != nil {
			return nil, err
		}
		helper := chainabi.FourMemeHelper3Addr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &helper, Data: data}, nil)
		if err != nil {
			return nil, fmt.Errorf("fourmeme trySell failed: %w", err)
		}
		vals, err := chainabi.FourMemeHelper3ABI.Unpack("trySell", out)
		if err != nil || len(vals) < 4 {
			return nil, fmt.Errorf("unpack fourmeme trySell: %w", err)
		}
		funds, _ := vals[2].(*big.Int)
		fee, _ := vals[3].(*big.Int)
		if funds == nil {
			return big.NewInt(0), nil
		}
		net := new(big.Int).Set(funds)
		if fee != nil && fee.Sign() > 0 && net.Cmp(fee) > 0 {
			net.Sub(net, fee)
		}
		return net, nil

	case types.PlatformPancakeV2:
		path := []common.Address{token, chainabi.WBNBAddr}
		data, err := chainabi.PancakeV2RouterABI.Pack("getAmountsOut", tokenAmt, path)
		if err != nil {
			return nil, err
		}
		router := chainabi.PancakeV2RouterAddr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &router, Data: data}, nil)
		if err != nil {
			return nil, fmt.Errorf("v2 getAmountsOut sell failed: %w", err)
		}
		var amounts []*big.Int
		if err := chainabi.PancakeV2RouterABI.UnpackIntoInterface(&amounts, "getAmountsOut", out); err != nil || len(amounts) < 2 {
			return nil, fmt.Errorf("unpack getAmountsOut sell: %w", err)
		}
		return amounts[1], nil

	case types.PlatformPancakeV3:
		fee := v3Fee
		if fee == 0 {
			fee = 2500
		}
		data, err := chainabi.PancakeV3QuoterABI.Pack("quoteExactInputSingle", v3QuoteSingleParams{
			TokenIn:           token,
			TokenOut:          chainabi.WBNBAddr,
			AmountIn:          tokenAmt,
			Fee:               big.NewInt(int64(fee)),
			SqrtPriceLimitX96: big.NewInt(0),
		})
		if err != nil {
			return nil, err
		}
		quoter := chainabi.PancakeV3QuoterV2Addr
		out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &quoter, Data: data}, nil)
		if err != nil || len(out) < 32 {
			return nil, fmt.Errorf("v3 quote sell failed: %w", err)
		}
		return new(big.Int).SetBytes(out[:32]), nil

	default:
		return nil, fmt.Errorf("unsupported platform %s", platform)
	}
}

func (e *Executor) ExecuteBuy(ctx context.Context, sig *types.TokenSignal, rep *types.RiskReport) (*BuyResult, error) {
	e.cfgMu.RLock()
	cfg := e.cfg
	e.cfgMu.RUnlock()
	var amt float64
	var slip uint64
	if sig != nil {
		if sig.Strategy.IsHotChase() {
			amt = cfg.HotLeaderBuyBNB
			slip = cfg.HotLeaderMaxSlippageBps
		} else if sig.Strategy == types.StrategyFlapGraduation80 || sig.Strategy == types.StrategyFourMemeGraduation80 {
			amt = cfg.GradBuyBNB
			slip = cfg.GradMaxSlippageBps
		}
	}
	return e.ExecuteBuyWithSlippage(ctx, sig, rep, amt, slip)
}

func (e *Executor) ExecuteBuyCustom(ctx context.Context, sig *types.TokenSignal, rep *types.RiskReport, overrideAmountBNB float64) (*BuyResult, error) {
	return e.ExecuteBuyWithSlippage(ctx, sig, rep, overrideAmountBNB, 0)
}

func (e *Executor) ExecuteBuyWithSlippage(ctx context.Context, sig *types.TokenSignal, rep *types.RiskReport, overrideAmountBNB float64, overrideSlippageBps uint64) (*BuyResult, error) {
	e.cfgMu.RLock()
	cfg := e.cfg
	walletAddr := e.walletAddr
	e.cfgMu.RUnlock()

	var buyTaxBps, buyGasUnits uint64
	if rep != nil {
		buyTaxBps = rep.BuyTaxBps
		buyGasUnits = rep.BuyGas
	}
	if buyGasUnits == 0 {
		buyGasUnits = 155000
	}

	buyBNB := cfg.BuyAmountBNB
	if overrideAmountBNB > 0 {
		buyBNB = overrideAmountBNB
	}
	maxSlip := cfg.MaxSlippageBps
	if overrideSlippageBps > 0 {
		maxSlip = overrideSlippageBps
	}
	buyWei := chainabi.BNBToWei(buyBNB)

	// Step 1: Broadcast-moment quote (T0) & slippage floor calculation
	quotedT0, err := e.QuoteBuyTokens(ctx, sig.Platform, sig.Token, sig.V3Fee, buyWei)
	if err != nil || quotedT0.Sign() <= 0 {
		return nil, fmt.Errorf("buy T0 quote failed: %w", err)
	}

	slippageBps := maxSlip
	if buyTaxBps+300 > slippageBps {
		slippageBps = buyTaxBps + 300
	}
	if slippageBps > 4900 {
		slippageBps = 4900
	}
	// Pre-tax AMM output floor for slippage check across block boundary
	ammMinOutT0 := applySlippage(quotedT0, maxSlip)
	txMinOut := applySlippage(quotedT0, slippageBps)

	// STRICT REALISTIC SIMULATION MODE
	if cfg.DryRun {
		b0, b1 := e.waitNextBSCBlock(ctx)

		// Re-quote at the actual next block B1 where real tx would be mined!
		quotedT1, err := e.QuoteBuyTokens(ctx, sig.Platform, sig.Token, sig.V3Fee, buyWei)
		if err != nil || quotedT1.Sign() <= 0 {
			return nil, fmt.Errorf("strict-sim next-block (#%d->#%d) quote failed: %w", b0, b1, err)
		}
		if quotedT1.Cmp(ammMinOutT0) < 0 {
			return nil, fmt.Errorf("严苛仿真滑点拒单: 广播区块#%d->打包区块#%d 期间被抢跑拉盘，报价低于滑点下限 (%d bps)", b0, b1, maxSlip)
		}

		actualTokens := new(big.Int).Set(quotedT1)
		if sig.Platform != types.PlatformFlap && sig.Platform != types.PlatformFourMeme && buyTaxBps > 0 && buyTaxBps < 10000 {
			actualTokens.Mul(actualTokens, big.NewInt(int64(10000-buyTaxBps)))
			actualTokens.Div(actualTokens, big.NewInt(10000))
		}

		totalGasUnits := buyGasUnits
		if cfg.PreApprove {
			totalGasUnits += 46000 // Real ERC20 approve gas cost
		}
		gasBNB := e.estimateGasCostBNB(ctx, cfg, totalGasUnits)
		totalCostBNB := buyBNB + gasBNB

		fakeHash := fmt.Sprintf("0xstrict_buy_b%d_%s", b1, strings.ToLower(sig.Token.Hex()[2:8]))
		log.Printf("[StrictSim-BUY] %s filled at next block #%d->#%d | Principal=%.4f + Gas=%.5f = %.5f BNB",
			sig.Symbol, b0, b1, buyBNB, gasBNB, totalCostBNB)

		return &BuyResult{
			TokensReceived: actualTokens,
			CostBNB:        totalCostBNB,
			GasBNB:         gasBNB,
			TxHash:         fakeHash,
		}, nil
	}

	// LIVE ON-CHAIN EXECUTION
	// Enforce 0.015 BNB untouchable gas safety cushion (fail-closed on BalanceAt RPC error).
	wBal, bErr := e.httpClient.BalanceAt(ctx, walletAddr, nil)
	if bErr != nil || wBal == nil {
		return nil, fmt.Errorf("实盘余额查询失败，拒绝盲买: %w", bErr)
	}
	minRequiredBNB := buyBNB + 0.015
	haveBNB := chainabi.WeiToBNB(wBal)
	if haveBNB < minRequiredBNB {
		return nil, fmt.Errorf("实盘余额保护拦截: 当前钱包 %.4f BNB 低于 买入(%.4f)+Gas保底(0.0150)=%.4f BNB", haveBNB, buyBNB, minRequiredBNB)
	}

	balBefore, _ := e.erc20Balance(ctx, sig.Token, walletAddr)

	var (
		toAddr   common.Address
		calldata []byte
		spender  common.Address
	)

	switch sig.Platform {
	case types.PlatformFlap:
		toAddr = chainabi.FlapPortalAddr
		spender = chainabi.FlapPortalAddr
		calldata, err = chainabi.FlapPortalABI.Pack("swapExactInput", flapSwapParams{
			InputToken:      chainabi.ZeroAddr,
			OutputToken:     sig.Token,
			InputAmount:     buyWei,
			MinOutputAmount: txMinOut,
			PermitData:      []byte{},
		})
	case types.PlatformFourMeme:
		toAddr = chainabi.FourMemeManager2Addr
		spender = chainabi.FourMemeManager2Addr
		calldata, err = chainabi.FourMemeManager2ABI.Pack("buyTokenAMAP", sig.Token, buyWei, txMinOut)
	case types.PlatformPancakeV2:
		toAddr = chainabi.PancakeV2RouterAddr
		spender = chainabi.PancakeV2RouterAddr
		deadline := big.NewInt(time.Now().Add(90 * time.Second).Unix())
		calldata, err = chainabi.PancakeV2RouterABI.Pack(
			"swapExactETHForTokensSupportingFeeOnTransferTokens",
			txMinOut,
			[]common.Address{chainabi.WBNBAddr, sig.Token},
			walletAddr,
			deadline,
		)
	case types.PlatformPancakeV3:
		toAddr = chainabi.PancakeV3SmartRouterAddr
		spender = chainabi.PancakeV3SmartRouterAddr
		fee := sig.V3Fee
		if fee == 0 {
			fee = 2500
		}
		calldata, err = chainabi.PancakeV3RouterABI.Pack("exactInputSingle", v3ExactInputSingleParams{
			TokenIn:           chainabi.WBNBAddr,
			TokenOut:          sig.Token,
			Fee:               big.NewInt(int64(fee)),
			Recipient:         walletAddr,
			AmountIn:          buyWei,
			AmountOutMinimum:  txMinOut,
			SqrtPriceLimitX96: big.NewInt(0),
		})
	default:
		return nil, fmt.Errorf("unsupported platform %s", sig.Platform)
	}
	if err != nil {
		return nil, fmt.Errorf("pack buy tx: %w", err)
	}

	// Zero-gas pre-broadcast simulation from our REAL wallet address (catches already-graduated, paused,
	// or over-slippage buys before wasting gas on an on-chain revert).
	buySimCtx, buySimCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	_, buySimErr := e.httpClient.CallContract(buySimCtx, ethereum.CallMsg{
		From:  walletAddr,
		To:    &toAddr,
		Gas:   cfg.BuyGasLimit,
		Value: buyWei,
		Data:  calldata,
	}, nil)
	buySimCancel()
	if buySimErr != nil && isEVMRevertError(buySimErr) {
		return nil, fmt.Errorf("BUY_SIM_REVERTED(%v)", buySimErr)
	}

	txHash, receipt, err := e.sendAndConfirm(ctx, toAddr, buyWei, calldata, cfg.BuyGasLimit, true)
	if err != nil {
		var te *ReceiptTimeoutError
		if errors.As(err, &te) {
			te.IsBuy = true
			te.BuyBNB = buyBNB
			if balBefore != nil {
				te.BuyBalBefore = new(big.Int).Set(balBefore)
			} else {
				te.BuyBalBefore = big.NewInt(0)
			}
			te.TxMinOut = new(big.Int).Set(txMinOut)
			te.Token = sig.Token
			te.Spender = spender
			te.Platform = sig.Platform
			te.PreApprove = cfg.PreApprove
			return nil, te
		}
		return nil, err
	}
	if receipt.Status != ethtypes.ReceiptStatusSuccessful {
		return nil, fmt.Errorf("buy tx reverted on-chain: %s", txHash)
	}

	gasBNB := e.receiptGasBNB(receipt, nil)

	received := extractBuyTokensFromReceipt(sig.Token, walletAddr, receipt)
	var lastBalErr error
	if received == nil || received.Sign() <= 0 {
		for attempt := 0; attempt < 3; attempt++ {
			if attempt > 0 {
				time.Sleep(500 * time.Millisecond)
			}
			balAfter, err := e.erc20Balance(ctx, sig.Token, walletAddr)
			if err != nil {
				lastBalErr = err
				continue
			}
			diff := new(big.Int).Sub(balAfter, balBefore)
			if diff.Sign() > 0 {
				received = diff
				break
			}
		}
	}
	if received == nil || received.Sign() <= 0 {
		log.Printf("[WARN] Post-buy balance lag for %s (err=%v), falling back to txMinOut=%s", sig.Token.Hex(), lastBalErr, txMinOut.String())
		received = txMinOut
	}

	if cfg.PreApprove {
		go func(tok, sp common.Address, amt *big.Int) {
			actx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := e.EnsureAllowance(actx, tok, sp, amt); err != nil {
				log.Printf("[WARN] Pre-approve failed for %s: %v", tok.Hex(), err)
			} else {
				log.Printf("[Executor] Pre-approved %s for instant 1-tx exit", tok.Hex())
			}
		}(sig.Token, spender, new(big.Int).Set(received))
	}

	return &BuyResult{
		TokensReceived: received,
		CostBNB:        buyBNB + gasBNB,
		GasBNB:         gasBNB,
		TxHash:         txHash,
	}, nil
}

func (e *Executor) ExecuteSell(
	ctx context.Context,
	pos *types.Position,
	sellAmount *big.Int,
	emergency bool,
) (*SellResult, error) {
	if sellAmount == nil || sellAmount.Sign() <= 0 {
		return nil, errors.New("sellAmount must be > 0")
	}

	e.cfgMu.RLock()
	cfg := e.cfg
	walletAddr := e.walletAddr
	e.cfgMu.RUnlock()

	quotedT0, quoteErr := e.QuoteSellBNB(ctx, pos.Platform, pos.Token, pos.V3Fee, sellAmount)
	if (quoteErr != nil || quotedT0.Sign() == 0) && (pos.Platform == types.PlatformFlap || pos.Platform == types.PlatformFourMeme) {
		if v2Out, err2 := e.QuoteSellBNB(ctx, types.PlatformPancakeV2, pos.Token, 0, sellAmount); err2 == nil && v2Out.Sign() > 0 {
			pos.Platform = types.PlatformPancakeV2
			pos.IsFlapGraduated = true
			if pos.Pool == chainabi.ZeroAddr && e.pancakeEval != nil {
				pctx, pcancel := context.WithTimeout(ctx, 1200*time.Millisecond)
				if _, pair, _, _ := e.pancakeEval.FindBestPancakePool(pctx, pos.Token); pair != chainabi.ZeroAddr {
					pos.Pool = pair
				}
				pcancel()
			}
			quotedT0 = v2Out
			quoteErr = nil
		}
	}

	// STRICT REALISTIC SIMULATION SELL
	if pos.DryRun || cfg.DryRun {
		if quoteErr != nil || quotedT0 == nil {
			return nil, fmt.Errorf("strict-sim T0 sell quote failed: %w", quoteErr)
		}
		ammMinOutT0 := big.NewInt(0)
		if !emergency {
			ammMinOutT0 = applySlippage(quotedT0, cfg.MaxSlippageBps)
		}

		// Wait for real next BSC block to be mined
		b0, b1 := e.waitNextBSCBlock(ctx)

		// Live delayed-honeypot & dynamic tax check at execution block B1 for wild PancakeSwap tokens
		liveSellTax := pos.SellTaxBps
		if pos.Platform != types.PlatformFlap && pos.Platform != types.PlatformFourMeme && !pos.IsFlapGraduated && e.pancakeEval != nil {
			sctx, scancel := context.WithTimeout(ctx, 2200*time.Millisecond)
			simRes, simErr := e.pancakeEval.QuickSimCheck(sctx, pos.Platform, pos.Token, pos.V3Fee)
			scancel()
			if simErr == nil && simRes != nil {
				if !simRes.CanSell {
					return nil, fmt.Errorf("HONEYPOT_TRAPPED(%s)", simRes.FailReason)
				}
				liveSellTax = simRes.SellTaxBps
				pos.SellTaxBps = liveSellTax
			}
		}

		quotedT1, err := e.QuoteSellBNB(ctx, pos.Platform, pos.Token, pos.V3Fee, sellAmount)
		if err != nil || quotedT1 == nil {
			return nil, fmt.Errorf("strict-sim next-block (#%d->#%d) sell quote failed: %w", b0, b1, err)
		}
		if !emergency && quotedT1.Cmp(ammMinOutT0) < 0 {
			return nil, fmt.Errorf("严苛仿真卖单滑点拒单: 区块#%d->#%d 期间遭砸盘超出滑点限制", b0, b1)
		}

		netWei := new(big.Int).Set(quotedT1)
		if pos.Platform != types.PlatformFlap && pos.Platform != types.PlatformFourMeme && liveSellTax > 0 && liveSellTax < 10000 {
			netWei.Mul(netWei, big.NewInt(int64(10000-liveSellTax)))
			netWei.Div(netWei, big.NewInt(10000))
		}
		grossBNB := chainabi.WeiToBNB(netWei)

		sellGasUnits := pos.SellGas
		if sellGasUnits == 0 {
			sellGasUnits = 115000
		}
		gasBNB := e.estimateGasCostBNB(ctx, cfg, sellGasUnits)
		netBNB := grossBNB - gasBNB
		if netBNB < 0 {
			netBNB = 0
		}

		fakeHash := fmt.Sprintf("0xstrict_sell_b%d_%s", b1, strings.ToLower(pos.Token.Hex()[2:8]))
		log.Printf("[StrictSim-SELL] %s filled at next block #%d->#%d | Gross=%.4f - Gas=%.5f = %.5f BNB (Tax=%dbps)",
			pos.Symbol, b0, b1, grossBNB, gasBNB, netBNB, liveSellTax)

		return &SellResult{
			BNBReceived: netBNB,
			GasBNB:      gasBNB,
			TokensSold:  new(big.Int).Set(sellAmount),
			TxHash:      fakeHash,
		}, nil
	}

	// LIVE ON-CHAIN SELL
	// Clamp sellAmount to actual live ERC20 balance to avoid 1-wei rounding/reflection reverts
	if liveTokBal, tbErr := e.erc20Balance(ctx, pos.Token, walletAddr); tbErr == nil {
		if liveTokBal.Sign() <= 0 {
			return nil, errors.New("on-chain token balance is already 0")
		}
		if sellAmount.Cmp(liveTokBal) > 0 {
			sellAmount = liveTokBal
		}
	}

	minBNBOut := big.NewInt(0)
	if !emergency && quotedT0 != nil && quotedT0.Sign() > 0 {
		slippage := cfg.MaxSlippageBps + pos.SellTaxBps
		if slippage > 4900 {
			slippage = 4900
		}
		minBNBOut = applySlippage(quotedT0, slippage)
	}

	spender := spenderForPlatform(pos.Platform)
	if err := e.EnsureAllowance(ctx, pos.Token, spender, sellAmount); err != nil {
		return nil, fmt.Errorf("approve before sell: %w", err)
	}

	var (
		toAddr   common.Address
		calldata []byte
		err      error
	)

	switch pos.Platform {
	case types.PlatformFlap:
		toAddr = chainabi.FlapPortalAddr
		calldata, err = chainabi.FlapPortalABI.Pack("swapExactInput", flapSwapParams{
			InputToken:      pos.Token,
			OutputToken:     chainabi.ZeroAddr,
			InputAmount:     sellAmount,
			MinOutputAmount: minBNBOut,
			PermitData:      []byte{},
		})
	case types.PlatformFourMeme:
		toAddr = chainabi.FourMemeManager2Addr
		calldata, err = chainabi.FourMemeManager2ABI.Pack("sellToken", big.NewInt(0), pos.Token, sellAmount, minBNBOut)
	case types.PlatformPancakeV2:
		toAddr = chainabi.PancakeV2RouterAddr
		deadline := big.NewInt(time.Now().Add(90 * time.Second).Unix())
		calldata, err = chainabi.PancakeV2RouterABI.Pack(
			"swapExactTokensForETHSupportingFeeOnTransferTokens",
			sellAmount,
			minBNBOut,
			[]common.Address{pos.Token, chainabi.WBNBAddr},
			walletAddr,
			deadline,
		)
	case types.PlatformPancakeV3:
		toAddr = chainabi.PancakeV3SmartRouterAddr
		fee := pos.V3Fee
		if fee == 0 {
			fee = 2500
		}
		calldata, err = chainabi.PancakeV3RouterABI.Pack("exactInputSingle", v3ExactInputSingleParams{
			TokenIn:           pos.Token,
			TokenOut:          chainabi.WBNBAddr,
			Fee:               big.NewInt(int64(fee)),
			Recipient:         walletAddr,
			AmountIn:          sellAmount,
			AmountOutMinimum:  minBNBOut,
			SqrtPriceLimitX96: big.NewInt(0),
		})
	default:
		return nil, fmt.Errorf("unsupported platform %s", pos.Platform)
	}
	if err != nil {
		return nil, fmt.Errorf("pack sell tx: %w", err)
	}

	// Mandatory zero-gas pre-broadcast simulation from our REAL wallet address.
	// Return retryable SELL_SIM_REVERTED so a single transient RPC/curve glitch never
	// permanently writes off a healthy position; true honeypots still auto-close after 3 fails.
	simCtx, simCancel := context.WithTimeout(ctx, 2000*time.Millisecond)
	_, simErr := e.httpClient.CallContract(simCtx, ethereum.CallMsg{
		From: walletAddr,
		To:   &toAddr,
		Gas:  cfg.SellGasLimit,
		Data: calldata,
	}, nil)
	simCancel()
	if simErr != nil && isEVMRevertError(simErr) {
		return nil, fmt.Errorf("SELL_SIM_REVERTED(emergency=%v: %v)", emergency, simErr)
	}

	// Serialize balance snapshot + live sell tx so concurrent trades never cross-pollute BNBReceived.
	e.txMu.Lock()
	bnbBefore, bBeforeErr := e.httpClient.BalanceAt(ctx, walletAddr, nil)
	txHash, receipt, err := e.sendAndConfirmLocked(ctx, toAddr, big.NewInt(0), calldata, cfg.SellGasLimit, true)
	if err != nil {
		e.txMu.Unlock()
		var te *ReceiptTimeoutError
		if errors.As(err, &te) {
			te.IsBuy = false
			te.Token = pos.Token
			te.Platform = pos.Platform
			te.SellAmount = new(big.Int).Set(sellAmount)
			if quotedT0 != nil {
				te.QuotedT0 = new(big.Int).Set(quotedT0)
			}
			if bBeforeErr == nil && bnbBefore != nil {
				te.BNBBefore = new(big.Int).Set(bnbBefore)
			}
			return nil, te
		}
		return nil, err
	}
	if receipt.Status != ethtypes.ReceiptStatusSuccessful {
		e.txMu.Unlock()
		return nil, fmt.Errorf("sell tx reverted: %s", txHash)
	}

	gasBNB := e.receiptGasBNB(receipt, nil)

	var unwrapReceipt *ethtypes.Receipt
	if pos.Platform == types.PlatformPancakeV3 {
		if wbnbBal, wErr := e.erc20Balance(ctx, chainabi.WBNBAddr, walletAddr); wErr == nil && wbnbBal.Sign() > 0 {
			if uwData, uErr := chainabi.ERC20ABI.Pack("withdraw", wbnbBal); uErr == nil {
				uwHash, uwRec, uwErr := e.sendAndConfirmLocked(ctx, chainabi.WBNBAddr, big.NewInt(0), uwData, 90000, false)
				if uwErr != nil {
					log.Printf("[WARN] PancakeV3 WBNB unwrap failed for %s: %v", pos.Symbol, uwErr)
				} else if uwRec != nil {
					unwrapReceipt = uwRec
					gasBNB += e.receiptGasBNB(uwRec, nil)
					if uwRec.Status != ethtypes.ReceiptStatusSuccessful {
						log.Printf("[WARN] PancakeV3 WBNB unwrap reverted: %s", uwHash)
					}
				}
			}
		}
	}

	var bnbAfter *big.Int
	var bAfterErr error
	grossFromLogs := extractSellGrossBNBFromReceipt(pos.Platform, pos.Token, walletAddr, receipt, unwrapReceipt)
	if grossFromLogs == nil || grossFromLogs.Sign() <= 0 {
		targetBlock := receipt.BlockNumber
		if unwrapReceipt != nil && unwrapReceipt.BlockNumber != nil {
			targetBlock = unwrapReceipt.BlockNumber
		}
		bnbAfter, bAfterErr = e.httpClient.BalanceAt(ctx, walletAddr, targetBlock)
		if bAfterErr != nil || bnbAfter == nil {
			bnbAfter, bAfterErr = e.httpClient.BalanceAt(ctx, walletAddr, nil)
		}
	}
	e.txMu.Unlock()

	bnbGot := e.resolveSellProceedsBNB(
		ctx, pos.Platform, pos.Token, walletAddr, pos.Symbol,
		receipt, unwrapReceipt, grossFromLogs,
		bnbBefore, bBeforeErr, bnbAfter, bAfterErr,
		quotedT0, gasBNB, false,
	)

	return &SellResult{
		BNBReceived: bnbGot,
		GasBNB:      gasBNB,
		TokensSold:  new(big.Int).Set(sellAmount),
		TxHash:      txHash,
	}, nil
}

func (e *Executor) EnsureAllowance(ctx context.Context, token, spender common.Address, needed *big.Int) error {
	// Deduplicate concurrent approve calls (e.g. background PreApprove vs immediate ExecuteSell).
	key := token.Hex() + ":" + spender.Hex()
	for {
		e.approveMu.Lock()
		ch, busy := e.approveInFlight[key]
		if !busy {
			ch = make(chan struct{})
			e.approveInFlight[key] = ch
			e.approveMu.Unlock()
			defer func() {
				e.approveMu.Lock()
				delete(e.approveInFlight, key)
				close(ch)
				e.approveMu.Unlock()
			}()
			break
		}
		e.approveMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}

	e.cfgMu.RLock()
	walletAddr := e.walletAddr
	e.cfgMu.RUnlock()

	allowData, err := chainabi.ERC20ABI.Pack("allowance", walletAddr, spender)
	if err != nil {
		return err
	}
	out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: allowData}, nil)
	if err != nil || len(out) < 32 {
		return fmt.Errorf("query allowance failed: %w", err)
	}
	cur := new(big.Int).SetBytes(out[:32])
	if cur.Cmp(needed) >= 0 {
		return nil
	}

	maxUint := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	appData, err := chainabi.ERC20ABI.Pack("approve", spender, maxUint)
	if err != nil {
		return err
	}
	simCtx, simCancel := context.WithTimeout(ctx, 1800*time.Millisecond)
	_, appSimErr := e.httpClient.CallContract(simCtx, ethereum.CallMsg{
		From: walletAddr,
		To:   &token,
		Gas:  100000,
		Data: appData,
	}, nil)
	simCancel()
	if appSimErr != nil && isEVMRevertError(appSimErr) {
		return fmt.Errorf("APPROVE_SIM_REVERTED(%v)", appSimErr)
	}
	txHash, receipt, err := e.sendAndConfirm(ctx, token, big.NewInt(0), appData, 100000, false)
	if err != nil {
		return err
	}
	if receipt.Status != ethtypes.ReceiptStatusSuccessful {
		return fmt.Errorf("approve reverted: %s", txHash)
	}
	return nil
}

func (e *Executor) sendAndConfirm(
	ctx context.Context,
	to common.Address,
	value *big.Int,
	data []byte,
	gasLimit uint64,
	useAntiMEV bool,
) (string, *ethtypes.Receipt, error) {
	e.txMu.Lock()
	defer e.txMu.Unlock()
	return e.sendAndConfirmLocked(ctx, to, value, data, gasLimit, useAntiMEV)
}

func (e *Executor) sendAndConfirmLocked(
	ctx context.Context,
	to common.Address,
	value *big.Int,
	data []byte,
	gasLimit uint64,
	useAntiMEV bool,
) (string, *ethtypes.Receipt, error) {
	e.cfgMu.RLock()
	privKey := e.privKey
	walletAddr := e.walletAddr
	cfg := e.cfg
	e.cfgMu.RUnlock()

	if privKey == nil {
		return "", nil, errors.New("no private key configured for live tx")
	}

	gasPrice, err := e.suggestBoostedGasPrice(ctx, cfg)
	if err != nil {
		return "", nil, err
	}

	reservedGasBNB := chainabi.WeiToBNB(new(big.Int).Mul(gasPrice, new(big.Int).SetUint64(gasLimit)))
	if e.guard != nil {
		if gErr := e.guard.Reserve(time.Now(), reservedGasBNB, cfg.MaxDailyGasBNB, cfg.MaxConsecReverts, cfg.MaxLiveTxPerMinute); gErr != nil {
			log.Printf("[CRITICAL] [TxGuard] Blocked live broadcast to %s: %v", to.Hex()[:10], gErr)
			return "", nil, gErr
		}
	}
	broadcasted := false
	gotReceipt := false
	reverted := false
	actualGasBNB := 0.0
	defer func() {
		if e.guard != nil {
			e.guard.Settle(time.Now(), reservedGasBNB, actualGasBNB, broadcasted, gotReceipt, reverted, cfg.MaxConsecReverts)
		}
	}()

	nonce, err := e.acquireNonce(ctx, walletAddr)
	if err != nil {
		return "", nil, err
	}

	tx := ethtypes.NewTx(&ethtypes.LegacyTx{
		Nonce:    nonce,
		GasPrice: gasPrice,
		Gas:      gasLimit,
		To:       &to,
		Value:    value,
		Data:     data,
	})

	signer := ethtypes.NewEIP155Signer(e.chainID)
	signedTx, err := ethtypes.SignTx(tx, signer, privKey)
	if err != nil {
		e.resetNonce()
		return "", nil, fmt.Errorf("sign tx: %w", err)
	}

	if useAntiMEV && len(e.antiMevClients) > 0 {
		var okCnt int
		var lastSendErr error
		var wg sync.WaitGroup
		var mu sync.Mutex
		for _, cli := range e.antiMevClients {
			wg.Add(1)
			go func(c *ethclient.Client) {
				defer wg.Done()
				bctx, bcancel := context.WithTimeout(ctx, 3*time.Second)
				defer bcancel()
				err := c.SendTransaction(bctx, signedTx)
				mu.Lock()
				if err == nil || strings.Contains(strings.ToLower(err.Error()), "already known") {
					okCnt++
				} else {
					lastSendErr = err
				}
				mu.Unlock()
			}(cli)
		}
		wg.Wait()
		if okCnt == 0 {
			log.Printf("[WARN] All Anti-MEV RPC broadcasts failed (%v), falling back to RPC pool", lastSendErr)
			if err := e.httpClient.SendTransaction(ctx, signedTx); err != nil {
				e.resetNonce()
				return "", nil, fmt.Errorf("broadcast tx: %w", err)
			}
		}
	} else {
		if err := e.httpClient.SendTransaction(ctx, signedTx); err != nil {
			e.resetNonce()
			return "", nil, fmt.Errorf("broadcast tx: %w", err)
		}
	}

	broadcasted = true
	txHash := signedTx.Hash()
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	ticker := time.NewTicker(600 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-waitCtx.Done():
			e.resetNonce()
			return txHash.Hex(), nil, &ReceiptTimeoutError{
				TxHash:         txHash.Hex(),
				ReservedGasBNB: reservedGasBNB,
				GasPrice:       new(big.Int).Set(gasPrice),
			}
		case <-ticker.C:
			rec, err := e.httpClient.TransactionReceipt(waitCtx, txHash)
			if err == nil && rec != nil {
				gotReceipt = true
				reverted = rec.Status != ethtypes.ReceiptStatusSuccessful
				effGP := rec.EffectiveGasPrice
				if effGP == nil || effGP.Sign() <= 0 {
					effGP = gasPrice
				}
				actualGasBNB = chainabi.WeiToBNB(new(big.Int).Mul(effGP, new(big.Int).SetUint64(rec.GasUsed)))
				return txHash.Hex(), rec, nil
			}
		}
	}
}

func (e *Executor) suggestBoostedGasPrice(ctx context.Context, cfg config.ExecutionConfig) (*big.Int, error) {
	base, err := e.httpClient.SuggestGasPrice(ctx)
	if err != nil || base == nil || base.Sign() <= 0 {
		return nil, fmt.Errorf("suggest gas price failed: %w", err)
	}
	multBps := int64(cfg.GasPriceMultiplier * 10000)
	if multBps < 10000 {
		multBps = 10000
	}
	boosted := new(big.Int).Mul(base, big.NewInt(multBps))
	boosted.Div(boosted, big.NewInt(10000))

	maxWei := big.NewInt(int64(cfg.MaxGasGwei * 1e9))
	if maxWei.Sign() > 0 && boosted.Cmp(maxWei) > 0 {
		boosted = maxWei
	}
	return boosted, nil
}

func (e *Executor) acquireNonce(ctx context.Context, walletAddr common.Address) (uint64, error) {
	e.nonceMu.Lock()
	defer e.nonceMu.Unlock()
	if !e.nonceInit {
		n, err := e.httpClient.PendingNonceAt(ctx, walletAddr)
		if err != nil {
			return 0, fmt.Errorf("fetch pending nonce: %w", err)
		}
		e.nextNonce = n
		e.nonceInit = true
	}
	n := e.nextNonce
	e.nextNonce++
	return n, nil
}

func (e *Executor) resetNonce() {
	e.nonceMu.Lock()
	e.nonceInit = false
	e.nonceMu.Unlock()
}

// PreCheckLiveSell performs a zero-gas eth_call sellability simulation from our real hot wallet
// (when allowance already covers sellAmt) to detect selective wallet blacklists before exit time.
func (e *Executor) PreCheckLiveSell(ctx context.Context, pos *types.Position, sellAmt *big.Int) error {
	if pos == nil || sellAmt == nil || sellAmt.Sign() <= 0 {
		return nil
	}
	e.cfgMu.RLock()
	cfg := e.cfg
	walletAddr := e.walletAddr
	e.cfgMu.RUnlock()
	if cfg.DryRun || walletAddr == (common.Address{}) {
		return nil
	}
	spender := spenderForPlatform(pos.Platform)
	allowData, err := chainabi.ERC20ABI.Pack("allowance", walletAddr, spender)
	if err != nil {
		return nil
	}
	out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &pos.Token, Data: allowData}, nil)
	if err != nil || len(out) < 32 || new(big.Int).SetBytes(out[:32]).Cmp(sellAmt) < 0 {
		return nil // not yet approved; skip without false alarm
	}
	var (
		toAddr   common.Address
		calldata []byte
	)
	switch pos.Platform {
	case types.PlatformPancakeV2:
		toAddr = chainabi.PancakeV2RouterAddr
		calldata, err = chainabi.PancakeV2RouterABI.Pack(
			"swapExactTokensForETHSupportingFeeOnTransferTokens",
			sellAmt, big.NewInt(0),
			[]common.Address{pos.Token, chainabi.WBNBAddr},
			walletAddr, big.NewInt(time.Now().Add(90*time.Second).Unix()),
		)
	case types.PlatformPancakeV3:
		toAddr = chainabi.PancakeV3SmartRouterAddr
		fee := pos.V3Fee
		if fee == 0 {
			fee = 2500
		}
		calldata, err = chainabi.PancakeV3RouterABI.Pack("exactInputSingle", v3ExactInputSingleParams{
			TokenIn: pos.Token, TokenOut: chainabi.WBNBAddr,
			Fee: big.NewInt(int64(fee)), Recipient: walletAddr,
			AmountIn: sellAmt, AmountOutMinimum: big.NewInt(0), SqrtPriceLimitX96: big.NewInt(0),
		})
	default:
		return nil
	}
	if err != nil {
		return nil
	}
	_, simErr := e.httpClient.CallContract(ctx, ethereum.CallMsg{
		From: walletAddr, To: &toAddr, Gas: cfg.SellGasLimit, Data: calldata,
	}, nil)
	if simErr != nil && isEVMRevertError(simErr) {
		return simErr
	}
	return nil
}

func (e *Executor) waitDelayedReceipt(ctx context.Context, txHash common.Hash) (*ethtypes.Receipt, error) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		rec, err := e.httpClient.TransactionReceipt(ctx, txHash)
		if err == nil && rec != nil {
			return rec, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (e *Executor) receiptGasBNB(rec *ethtypes.Receipt, fallbackGP *big.Int) float64 {
	if rec == nil {
		return 0
	}
	effGP := rec.EffectiveGasPrice
	if effGP == nil || effGP.Sign() <= 0 {
		effGP = fallbackGP
	}
	if effGP == nil || effGP.Sign() <= 0 {
		return 0
	}
	return chainabi.WeiToBNB(new(big.Int).Mul(effGP, new(big.Int).SetUint64(rec.GasUsed)))
}

// ReconcileBuyReceipt polls for a late buy receipt and reconciles TxGuard + token balance.
// Returned status is one of "confirmed", "reverted", or "pending".
func (e *Executor) ReconcileBuyReceipt(ctx context.Context, te *ReceiptTimeoutError) (string, *BuyResult, error) {
	if te == nil || te.TxHash == "" {
		return "pending", nil, errors.New("empty timeout error")
	}
	e.cfgMu.RLock()
	cfg := e.cfg
	walletAddr := e.walletAddr
	e.cfgMu.RUnlock()

	rec, err := e.waitDelayedReceipt(ctx, common.HexToHash(te.TxHash))
	if err != nil {
		return "pending", nil, err
	}
	reverted := rec.Status != ethtypes.ReceiptStatusSuccessful
	gasBNB := e.receiptGasBNB(rec, te.GasPrice)
	if e.guard != nil {
		e.guard.ReconcileDelayed(time.Now(), te.ReservedGasBNB, gasBNB, reverted, cfg.MaxConsecReverts)
	}
	if reverted {
		return "reverted", nil, nil
	}

	balBefore := te.BuyBalBefore
	if balBefore == nil {
		balBefore = big.NewInt(0)
	}
	received := extractBuyTokensFromReceipt(te.Token, walletAddr, rec)
	if received == nil || received.Sign() <= 0 {
		for attempt := 0; attempt < 3; attempt++ {
			if attempt > 0 {
				time.Sleep(500 * time.Millisecond)
			}
			bctx, bcancel := context.WithTimeout(context.Background(), 2*time.Second)
			balAfter, bErr := e.erc20Balance(bctx, te.Token, walletAddr)
			bcancel()
			if bErr != nil {
				continue
			}
			if diff := new(big.Int).Sub(balAfter, balBefore); diff.Sign() > 0 {
				received = diff
				break
			}
		}
	}
	if received == nil || received.Sign() <= 0 {
		if te.TxMinOut != nil && te.TxMinOut.Sign() > 0 {
			received = new(big.Int).Set(te.TxMinOut)
		} else {
			received = big.NewInt(0)
		}
		log.Printf("[WARN] Delayed buy balance lag for %s, falling back to txMinOut=%s", te.Token.Hex(), received.String())
	}

	if te.PreApprove && received.Sign() > 0 {
		go func(tok, sp common.Address, amt *big.Int) {
			actx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := e.EnsureAllowance(actx, tok, sp, amt); err != nil {
				log.Printf("[WARN] Pre-approve after delayed buy failed for %s: %v", tok.Hex(), err)
			} else {
				log.Printf("[Executor] Pre-approved %s after delayed buy receipt", tok.Hex())
			}
		}(te.Token, te.Spender, new(big.Int).Set(received))
	}

	return "confirmed", &BuyResult{
		TokensReceived: received,
		CostBNB:        te.BuyBNB + gasBNB,
		GasBNB:         gasBNB,
		TxHash:         te.TxHash,
	}, nil
}

// ReconcileSellReceipt polls for a late sell receipt and reconciles TxGuard + proceeds.
// Returned status is one of "confirmed", "reverted", or "pending".
func (e *Executor) ReconcileSellReceipt(ctx context.Context, pos *types.Position, te *ReceiptTimeoutError) (string, *SellResult, error) {
	if te == nil || te.TxHash == "" {
		return "pending", nil, errors.New("empty timeout error")
	}
	e.cfgMu.RLock()
	cfg := e.cfg
	walletAddr := e.walletAddr
	e.cfgMu.RUnlock()

	rec, err := e.waitDelayedReceipt(ctx, common.HexToHash(te.TxHash))
	if err != nil {
		return "pending", nil, err
	}
	reverted := rec.Status != ethtypes.ReceiptStatusSuccessful
	gasBNB := e.receiptGasBNB(rec, te.GasPrice)
	if e.guard != nil {
		e.guard.ReconcileDelayed(time.Now(), te.ReservedGasBNB, gasBNB, reverted, cfg.MaxConsecReverts)
	}
	if reverted {
		return "reverted", nil, nil
	}

	platform := te.Platform
	token := te.Token
	sym := token.Hex()
	if pos != nil {
		if platform == "" {
			platform = pos.Platform
		}
		if token == (common.Address{}) {
			token = pos.Token
		}
		if pos.Symbol != "" {
			sym = pos.Symbol
		}
	}

	var unwrapReceipt *ethtypes.Receipt
	if platform == types.PlatformPancakeV3 {
		wctx, wcancel := context.WithTimeout(context.Background(), 30*time.Second)
		if wbnbBal, wErr := e.erc20Balance(wctx, chainabi.WBNBAddr, walletAddr); wErr == nil && wbnbBal.Sign() > 0 {
			if uwData, uErr := chainabi.ERC20ABI.Pack("withdraw", wbnbBal); uErr == nil {
				if _, uwRec, uwErr := e.sendAndConfirm(wctx, chainabi.WBNBAddr, big.NewInt(0), uwData, 90000, false); uwErr == nil && uwRec != nil {
					unwrapReceipt = uwRec
					gasBNB += e.receiptGasBNB(uwRec, te.GasPrice)
				}
			}
		}
		wcancel()
	}

	grossFromLogs := extractSellGrossBNBFromReceipt(platform, token, walletAddr, rec, unwrapReceipt)
	bctx, bcancel := context.WithTimeout(context.Background(), 4*time.Second)
	bnbGot := e.resolveSellProceedsBNB(
		bctx, platform, token, walletAddr, sym,
		rec, unwrapReceipt, grossFromLogs,
		te.BNBBefore, nil, nil, nil,
		te.QuotedT0, gasBNB, true,
	)
	bcancel()

	sold := te.SellAmount
	if sold == nil {
		sold = big.NewInt(0)
	}
	return "confirmed", &SellResult{
		BNBReceived: bnbGot,
		GasBNB:      gasBNB,
		TokensSold:  new(big.Int).Set(sold),
		TxHash:      te.TxHash,
	}, nil
}

// extractSellGrossBNBFromReceipt parses exact gross BNB proceeds (in wei, before tx gas fee) directly from
// on-chain receipt logs so sell accounting is immune to RPC load-balancer block skew and concurrent transfers.
func extractSellGrossBNBFromReceipt(
	platform types.Platform,
	token, wallet common.Address,
	rec, unwrapRec *ethtypes.Receipt,
) *big.Int {
	if rec == nil {
		return nil
	}
	switch platform {
	case types.PlatformPancakeV2:
		// PancakeV2Router.swapExactTokensForETHSupportingFeeOnTransferTokens calls WBNB.withdraw(amountOut)
		// after all token _transfer hooks complete, so the LAST WBNB Withdrawal(PancakeV2Router, wad) is exact.
		var lastWad *big.Int
		for _, lg := range rec.Logs {
			if lg == nil || lg.Address != chainabi.WBNBAddr || len(lg.Topics) < 2 || len(lg.Data) < 32 {
				continue
			}
			if lg.Topics[0] != chainabi.TopicWBNBWithdrawal {
				continue
			}
			if common.BytesToAddress(lg.Topics[1].Bytes()) != chainabi.PancakeV2RouterAddr {
				continue
			}
			wad := new(big.Int).SetBytes(lg.Data[:32])
			if wad.Sign() > 0 {
				lastWad = wad
			}
		}
		return lastWad

	case types.PlatformPancakeV3:
		// exactInputSingle sends WBNB directly to wallet; sum WBNB Transfer(_, wallet, wad) in swap receipt.
		// This stays accurate even if wallet held prior WBNB dust or if the follow-up unwrap tx failed.
		total := big.NewInt(0)
		for _, lg := range rec.Logs {
			if lg == nil || lg.Address != chainabi.WBNBAddr || len(lg.Topics) < 3 || len(lg.Data) < 32 {
				continue
			}
			if lg.Topics[0] != chainabi.TopicERC20Transfer {
				continue
			}
			if common.BytesToAddress(lg.Topics[2].Bytes()) == wallet {
				total.Add(total, new(big.Int).SetBytes(lg.Data[:32]))
			}
		}
		if total.Sign() > 0 {
			return total
		}
		if unwrapRec != nil {
			for _, lg := range unwrapRec.Logs {
				if lg == nil || lg.Address != chainabi.WBNBAddr || len(lg.Topics) < 2 || len(lg.Data) < 32 {
					continue
				}
				if lg.Topics[0] == chainabi.TopicWBNBWithdrawal && common.BytesToAddress(lg.Topics[1].Bytes()) == wallet {
					total.Add(total, new(big.Int).SetBytes(lg.Data[:32]))
				}
			}
			if total.Sign() > 0 {
				return total
			}
		}
		return nil

	case types.PlatformFlap:
		// FlapPortal TokenSold(ts, token, seller, amount, eth, fee, postPrice):
		// Verified on-chain that `eth` (word 4) is already net of protocol fee paid to seller.
		total := big.NewInt(0)
		for _, lg := range rec.Logs {
			if lg == nil || lg.Address != chainabi.FlapPortalAddr || len(lg.Topics) < 1 || len(lg.Data) < 7*32 {
				continue
			}
			if lg.Topics[0] != chainabi.TopicFlapTokenSold {
				continue
			}
			evToken := common.BytesToAddress(lg.Data[1*32 : 2*32])
			evSeller := common.BytesToAddress(lg.Data[2*32 : 3*32])
			if evToken == token && evSeller == wallet {
				total.Add(total, new(big.Int).SetBytes(lg.Data[4*32:5*32]))
			}
		}
		if total.Sign() > 0 {
			return total
		}
		return nil

	case types.PlatformFourMeme:
		// FourMeme TokenManager2 TokenSale(token, account, price, amount, cost, fee, offers, funds):
		// Verified on-chain that seller receives exact `cost - fee` (word 4 minus word 5).
		total := big.NewInt(0)
		for _, lg := range rec.Logs {
			if lg == nil || lg.Address != chainabi.FourMemeManager2Addr || len(lg.Topics) < 1 || len(lg.Data) < 8*32 {
				continue
			}
			if lg.Topics[0] != chainabi.TopicFourMemeTokenSale {
				continue
			}
			evToken := common.BytesToAddress(lg.Data[0*32 : 1*32])
			evAccount := common.BytesToAddress(lg.Data[1*32 : 2*32])
			if evToken == token && evAccount == wallet {
				cost := new(big.Int).SetBytes(lg.Data[4*32 : 5*32])
				fee := new(big.Int).SetBytes(lg.Data[5*32 : 6*32])
				if cost.Cmp(fee) > 0 {
					total.Add(total, new(big.Int).Sub(cost, fee))
				}
			}
		}
		if total.Sign() > 0 {
			return total
		}
		return nil
	}
	return nil
}

// extractBuyTokensFromReceipt parses exact net ERC20 tokens credited to wallet from buy receipt Transfer logs.
func extractBuyTokensFromReceipt(token, wallet common.Address, rec *ethtypes.Receipt) *big.Int {
	if rec == nil || token == (common.Address{}) || wallet == (common.Address{}) {
		return nil
	}
	net := big.NewInt(0)
	for _, lg := range rec.Logs {
		if lg == nil || lg.Address != token || len(lg.Topics) < 3 || len(lg.Data) < 32 {
			continue
		}
		if lg.Topics[0] != chainabi.TopicERC20Transfer {
			continue
		}
		from := common.BytesToAddress(lg.Topics[1].Bytes())
		to := common.BytesToAddress(lg.Topics[2].Bytes())
		val := new(big.Int).SetBytes(lg.Data[:32])
		if to == wallet && from != wallet {
			net.Add(net, val)
		} else if from == wallet && to != wallet {
			net.Sub(net, val)
		}
	}
	if net.Sign() > 0 {
		return net
	}
	return nil
}

// resolveSellProceedsBNB determines net wallet BNB proceeds (after gas) using a 3-tier hierarchy:
// 1. Exact receipt log payout minus gasBNB (immune to RPC skew & concurrent balance changes).
// 2. BalanceAt delta at receipt block / retried latest (with optional 1.5x cap on delayed reconciles).
// 3. Quoted T0 fallback minus gasBNB when RPC balance reads lag or fail (prevents silent 0.0000 BNB writes).
func (e *Executor) resolveSellProceedsBNB(
	ctx context.Context,
	platform types.Platform,
	token, walletAddr common.Address,
	symbol string,
	rec, unwrapRec *ethtypes.Receipt,
	grossFromLogs *big.Int,
	bnbBefore *big.Int,
	bBeforeErr error,
	bnbAfter *big.Int,
	bAfterErr error,
	quotedT0 *big.Int,
	gasBNB float64,
	delayed bool,
) float64 {
	if grossFromLogs != nil && grossFromLogs.Sign() > 0 {
		net := chainabi.WeiToBNB(grossFromLogs) - gasBNB
		if net < 0 {
			net = 0
		}
		return net
	}

	if bBeforeErr == nil && bnbBefore != nil {
		if bAfterErr != nil || bnbAfter == nil || bnbAfter.Cmp(bnbBefore) <= 0 {
			var targetBlock *big.Int
			if unwrapRec != nil && unwrapRec.BlockNumber != nil {
				targetBlock = unwrapRec.BlockNumber
			} else if rec != nil && rec.BlockNumber != nil {
				targetBlock = rec.BlockNumber
			}
			for attempt := 0; attempt < 3; attempt++ {
				if attempt > 0 {
					select {
					case <-ctx.Done():
						break
					case <-time.After(500 * time.Millisecond):
					}
					if ctx.Err() != nil {
						break
					}
				}
				var cur *big.Int
				var err error
				if attempt == 0 && targetBlock != nil && bnbAfter == nil {
					cur, err = e.httpClient.BalanceAt(ctx, walletAddr, targetBlock)
					if err != nil || cur == nil {
						cur, err = e.httpClient.BalanceAt(ctx, walletAddr, nil)
					}
				} else {
					cur, err = e.httpClient.BalanceAt(ctx, walletAddr, nil)
				}
				if err != nil {
					bAfterErr = err
					continue
				}
				bnbAfter = cur
				bAfterErr = nil
				if bnbAfter.Cmp(bnbBefore) > 0 {
					break
				}
			}
		}

		if bAfterErr == nil && bnbAfter != nil && bnbAfter.Cmp(bnbBefore) > 0 {
			delta := chainabi.WeiToBNB(new(big.Int).Sub(bnbAfter, bnbBefore))
			if !delayed || quotedT0 == nil || quotedT0.Sign() == 0 || delta <= chainabi.WeiToBNB(quotedT0)*1.5 {
				return delta
			}
		}
	}

	if quotedT0 != nil && quotedT0.Sign() > 0 {
		log.Printf("[WARN] Sell proceeds log & balance delta unavailable for %s (platform=%s bErr=%v/%v), estimating from quote",
			symbol, platform, bBeforeErr, bAfterErr)
		est := chainabi.WeiToBNB(quotedT0) - gasBNB
		if est < 0 {
			est = 0
		}
		return est
	}
	return 0
}

func (e *Executor) erc20Balance(ctx context.Context, token, holder common.Address) (*big.Int, error) {
	data, err := chainabi.ERC20ABI.Pack("balanceOf", holder)
	if err != nil {
		return nil, err
	}
	out, err := e.httpClient.CallContract(ctx, ethereum.CallMsg{To: &token, Data: data}, nil)
	if err != nil || len(out) < 32 {
		return big.NewInt(0), err
	}
	return new(big.Int).SetBytes(out[:32]), nil
}

func spenderForPlatform(p types.Platform) common.Address {
	switch p {
	case types.PlatformFlap:
		return chainabi.FlapPortalAddr
	case types.PlatformFourMeme:
		return chainabi.FourMemeManager2Addr
	case types.PlatformPancakeV3:
		return chainabi.PancakeV3SmartRouterAddr
	default:
		return chainabi.PancakeV2RouterAddr
	}
}

func applySlippage(amount *big.Int, slippageBps uint64) *big.Int {
	if slippageBps >= 10000 {
		return big.NewInt(0)
	}
	out := new(big.Int).Mul(amount, big.NewInt(int64(10000-slippageBps)))
	return out.Div(out, big.NewInt(10000))
}

func isEVMRevertError(err error) bool {
	if err == nil {
		return false
	}
	low := strings.ToLower(err.Error())
	for _, kw := range []string{
		"execution reverted",
		"revert",
		"transfer_from_failed",
		"insufficient_output",
		"insufficient_liquidity",
		"pancake:",
		"invalid opcode",
		"arithmetic",
	} {
		if strings.Contains(low, kw) {
			return true
		}
	}
	return false
}
