package risk

import (
	"context"
	"testing"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

func TestFourMemeHelper3Live(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cli, err := ethclient.DialContext(ctx, "https://bsc-rpc.publicnode.com")
	if err != nil {
		t.Skip("rpc unavailable:", err)
	}
	defer cli.Close()

	ev := NewFourMemeEvaluator(cli, config.DefaultConfig().FourMeme)
	tok := common.HexToAddress("0x87f8ac4d0aa5cb191ece6d4b647354d32e62ffff")
	info, err := ev.QueryTokenInfo(ctx, tok)
	if err != nil {
		t.Fatalf("QueryTokenInfo failed: %v", err)
	}
	t.Logf("TokenInfo: v=%d tm=%s quote=%s feeRate=%d funds=%.4f maxFunds=%.4f prog=%.2f%% liqAdded=%v",
		info.Version, info.TokenManager.Hex(), info.Quote.Hex(), info.TradingFeeRate,
		chainabi.WeiToBNB(info.Funds), chainabi.WeiToBNB(info.MaxFunds), info.Progress()*100, info.LiquidityAdded)
	if info.Version != 2 || info.TokenManager != chainabi.FourMemeManager2Addr {
		t.Fatalf("unexpected version/tm: %+v", info)
	}
	sig := &types.TokenSignal{Platform: types.PlatformFourMeme, Strategy: types.StrategyFourMemeEarlyMomentum, Token: tok, UniqueBuyers: 6}
	rep := ev.Evaluate(ctx, sig)
	t.Logf("Eval: passed=%v reason=%s score=%d liq=%.4f tax=%d/%d latency=%dms",
		rep.Passed, rep.RejectReason, rep.Score, rep.LiquidityBNB, rep.BuyTaxBps, rep.SellTaxBps, rep.EvalLatencyMs)
}
