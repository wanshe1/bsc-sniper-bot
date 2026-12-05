package monitor

import (
	"context"
	"testing"
	"time"

	"bsc-sniper-bot/internal/config"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

// TestHotFlowPNUTLive replays the exact on-chain window before our PNUT entry (block #135809390, 2026-11-26)
// and asserts the volume-bot farm (drip buys + 4-sell cluster at #135809307) is rejected.
func TestHotFlowPNUTLive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := ethclient.DialContext(ctx, "https://bsc-rpc.publicnode.com")
	if err != nil {
		t.Skipf("rpc unavailable: %v", err)
	}
	defer client.Close()

	pool := common.HexToAddress("0x6f81aad86ea1022c46dbd474cf8aa231637875ea")
	token := common.HexToAddress("0xd1b499b8a23bc623590fbc0af7866b746e6cffff")
	st, err := analyzePoolFlow(ctx, client, pool, token, 135809389-300, 135809389)
	if err != nil {
		t.Skipf("getLogs unavailable: %v", err)
	}
	t.Logf("PNUT flow: buys=%d (%.2f BNB) sells=%d (%.2f BNB) ratio=%.2f reserve=%.2f maxBlockSell=%.2f BNB x%d @#%d (%.1f%%) clusters=%d",
		st.Buys, st.BuyBNB, st.Sells, st.SellBNB, st.SellBuyRatio(), st.ReserveBNB,
		st.MaxBlockSellBNB, st.MaxBlockSellNum, st.MaxBlockSellAt, st.MaxBlockSellReservePct(), st.SellClusterBlock)

	if st.Buys == 0 && st.Sells == 0 {
		t.Skipf("publicnode pruned historical logs for old block #135809389; covered offline by TestEvaluateHotFlowPNUTReplay")
	}
	reason := evaluateHotFlow(st, config.HotOuterTrendConfig{FlowLookbackBlocks: 300, MaxFlowSellBuyRatio: 0.70, MaxBlockSellReservePct: 4.0})
	if reason == "" {
		t.Fatalf("PNUT farm pool should be rejected, but passed: %+v", st)
	}
	t.Logf("PNUT rejected: %s", reason)
}

func TestEvaluateHotFlowPNUTReplay(t *testing.T) {
	// Exact on-chain stats captured from PNUT blocks #135809089-#135809389 (2026-11-26).
	pnut := HotFlowStats{
		FromBlock:        135809089,
		ToBlock:          135809389,
		Buys:             36,
		Sells:            12,
		BuyBNB:           14.72,
		SellBNB:          7.22,
		ReserveBNB:       41.91,
		MaxBlockSellBNB:  3.56,
		MaxBlockSellNum:  4,
		MaxBlockSellAt:   135809307,
		SellClusterBlock: 2,
	}
	reason := evaluateHotFlow(pnut, config.HotOuterTrendConfig{FlowLookbackBlocks: 300, MaxFlowSellBuyRatio: 0.70, MaxBlockSellReservePct: 4.0})
	if reason == "" {
		t.Fatal("PNUT farm stats should be rejected")
	}
}

func TestEvaluateHotFlowHealthy(t *testing.T) {
	cfg := config.HotOuterTrendConfig{MaxFlowSellBuyRatio: 0.70, MaxBlockSellReservePct: 4.0}
	healthy := HotFlowStats{Buys: 40, Sells: 10, BuyBNB: 8, SellBNB: 3, ReserveBNB: 60, MaxBlockSellBNB: 0.9, MaxBlockSellNum: 1}
	if r := evaluateHotFlow(healthy, cfg); r != "" {
		t.Fatalf("healthy pool rejected: %s", r)
	}
	heavy := healthy
	heavy.SellBNB = 7
	if r := evaluateHotFlow(heavy, cfg); r == "" {
		t.Fatal("sell-heavy pool should be rejected")
	}
	burst := healthy
	burst.MaxBlockSellBNB = 3.0
	if r := evaluateHotFlow(burst, cfg); r == "" {
		t.Fatal("burst pool should be rejected")
	}
	if v := decodeInt256(common.FromHex("0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff9c")); v.Int64() != -100 {
		t.Fatalf("decodeInt256 = %s, want -100", v)
	}
}

func TestIsStickyHotReject(t *testing.T) {
	for _, transient := range []string{
		"HOT_TOO_YOUNG(age=2.8m < 3.0m)",
		"HOT_WEAK_BUY_RATIO(m5 37/24=1.54 < 1.60)",
		"HOT_ZERO_OR_LOW_SELLS(m5 sells=2 < 3)",
		"HOT_FLOW_UNVERIFIED(logs: timeout)",
		"HOT_FLOW_NO_BUYS(blocks 1-300)",
	} {
		if isStickyHotReject(transient) {
			t.Fatalf("expected transient reject %q to NOT trigger 30m cooldown", transient)
		}
	}
	for _, sticky := range []string{
		"HOT_OVEREXTENDED_M5(+92.0% > +38.0%)",
		"HOT_OVEREXTENDED_H1(+180.0% > +150.0%)",
		"HOT_SELL_BURST_FARM(block #1: 4 sells)",
		"HOT_FLOW_SELL_HEAVY(sell 5.0 / buy 4.0)",
	} {
		if !isStickyHotReject(sticky) {
			t.Fatalf("expected sticky reject %q to trigger 30m cooldown", sticky)
		}
	}
}
