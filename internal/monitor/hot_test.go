package monitor

import (
	"context"
	"strings"
	"testing"
	"time"

	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

func TestSymbolLeaderRegistry(t *testing.T) {
	reg := NewSymbolLeaderRegistry()
	a := common.HexToAddress("0x1111111111111111111111111111111111111111")
	b := common.HexToAddress("0x2222222222222222222222222222222222222222")

	reg.Update("豆甜", a, 6.0)
	reg.Update("$豆甜", b, 3.0)

	if ok, _ := reg.IsClearLeader("豆甜", a, 6.0); !ok {
		t.Fatal("expected A (6 BNB) to be clear leader over B (3 BNB)")
	}
	if ok, _ := reg.IsClearLeader("豆甜", b, 3.0); ok {
		t.Fatal("expected copycat B (3 BNB) to be rejected")
	}

	// Runner-up catches up to 5.0 BNB -> no longer 1.5x clear leader
	reg.Update("豆甜", b, 5.0)
	if ok, _ := reg.IsClearLeader("豆甜", a, 6.0); ok {
		t.Fatal("expected A (6 BNB) vs B (5 BNB) to fail 1.5x clear-leader margin")
	}
}

func TestHotPoolNameParsers(t *testing.T) {
	if s := extractSymbolFromPoolName("AKE / WBNB 0.01%"); s != "AKE" {
		t.Fatalf("got %q", s)
	}
	if s := extractSymbolFromPoolName("WBNB / 豆甜"); s != "豆甜" {
		t.Fatalf("got %q", s)
	}
	if f := parseV3FeeFromPoolName("FXIon / WBNB 0.25%"); f != 2500 {
		t.Fatalf("got fee %d", f)
	}
	if f := parseV3FeeFromPoolName("AKE / WBNB 0.01%"); f != 100 {
		t.Fatalf("got fee %d", f)
	}
}

func TestCheckTopBuyerQualityLive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cli, err := ethclient.DialContext(ctx, "https://bsc-rpc.publicnode.com")
	if err != nil {
		t.Skip("rpc unavailable:", err)
	}
	defer cli.Close()
	noContract := func(context.Context, common.Address) bool { return false }

	// Real GHOST rug farm wallets (drained to 0 BNB)
	ghost := []holderShare{
		{addr: common.HexToAddress("0x3cfd4ba5e2312a31243c9d38be374b90ff8fa526"), tokens: 1},
		{addr: common.HexToAddress("0xf736258bb9bb10c8a2d46224623c182242b6c999"), tokens: 1},
		{addr: common.HexToAddress("0x489f6928fb138a93f8f58ce993a6d893c59bd106"), tokens: 1},
		{addr: common.HexToAddress("0x03289d38449f008eb21c79d17cc791417f74de5e"), tokens: 1},
	}
	if got := checkTopBuyerQuality(ctx, cli, ghost, common.Address{}, noContract); !strings.HasPrefix(got, "EMPTY_FARM_WALLETS") {
		t.Fatalf("expected EMPTY_FARM_WALLETS for GHOST wallets, got %q", got)
	}

	// Real Bin HFT sniper bot wallets (nonce 5,200 ~ 91,700)
	bin := []holderShare{
		{addr: common.HexToAddress("0xf0b3c8a2f3585c8ed0fd893d67144272f181be50"), tokens: 1},
		{addr: common.HexToAddress("0xf0ca0bc01cbbc14288456630cd4c1f5b5745eb05"), tokens: 1},
		{addr: common.HexToAddress("0x64b23c2987aca16b3d3c55ad6f694058783c72ea"), tokens: 1},
		{addr: common.HexToAddress("0x62b9a7fb365c7a265fca806d7e629f3bf22c71c7"), tokens: 1},
	}
	if got := checkTopBuyerQuality(ctx, cli, bin, common.Address{}, noContract); !strings.HasPrefix(got, "BOT_PVP_TRAP") {
		t.Fatalf("expected BOT_PVP_TRAP for Bin wallets, got %q", got)
	}
}

func TestHotBigSellLimitAndMultiUserDispersion(t *testing.T) {
	if lim := hotBigSellLimitBNB(5.0); lim != 1.20 {
		t.Fatalf("expected 1.20 floor on 5 BNB reserve, got %.2f", lim)
	}
	if lim := hotBigSellLimitBNB(10.0); lim != 1.50 {
		t.Fatalf("expected 1.50 (15%%) on 10 BNB reserve, got %.2f", lim)
	}

	e1 := common.HexToAddress("0x1000000000000000000000000000000000000001")
	e2 := common.HexToAddress("0x1000000000000000000000000000000000000002")
	e3 := common.HexToAddress("0x1000000000000000000000000000000000000003")
	e4 := common.HexToAddress("0x1000000000000000000000000000000000000004")

	if !isDispersionMultiUser([]common.Address{e1, e2, e3, e4}) {
		t.Fatal("expected 4 distinct senders to pass aggregator dispersion")
	}
	if isDispersionMultiUser([]common.Address{e1, e1, e1, e2}) {
		t.Fatal("expected 3/4 single sender to fail aggregator dispersion")
	}
	if isDispersionMultiUser([]common.Address{e1, e2, e3}) {
		t.Fatal("expected <4 samples to fail aggregator dispersion")
	}
}

func TestGraduationQualityReject(t *testing.T) {
	ctx := context.Background()
	noContract := func(context.Context, common.Address) bool { return false }
	whale := common.HexToAddress("0x2000000000000000000000000000000000000001")
	contract := common.HexToAddress("0x2000000000000000000000000000000000000002")

	// Sell pressure blocks graduation chase
	c1 := &earlyCandidate{
		sig:        &types.TokenSignal{FlapReserveBNB: 12.0},
		recentSell: 1.0, recentBuy: 1.0,
	}
	if r := graduationQualityReject(ctx, c1, nil, noContract); !strings.HasPrefix(r, "GRAD_SELL_PRESSURE") {
		t.Fatalf("expected GRAD_SELL_PRESSURE, got %q", r)
	}

	// Big single sell blocks graduation chase (18% of 12 = 2.16 BNB)
	c2 := &earlyCandidate{
		sig:     &types.TokenSignal{FlapReserveBNB: 12.0},
		maxSell: 2.5,
	}
	if r := graduationQualityReject(ctx, c2, nil, noContract); !strings.HasPrefix(r, "GRAD_BIG_SELL") {
		t.Fatalf("expected GRAD_BIG_SELL, got %q", r)
	}

	// Single whale EOA > 45% blocked
	c3 := &earlyCandidate{
		sig:       &types.TokenSignal{FlapReserveBNB: 12.0},
		buyBNB:    10.0,
		topBuyers: []holderShare{{addr: whale, tokens: 6.0}},
	}
	if r := graduationQualityReject(ctx, c3, nil, noContract); !strings.HasPrefix(r, "GRAD_WHALE_BUYER") {
		t.Fatalf("expected GRAD_WHALE_BUYER, got %q", r)
	}

	// Unverified high-share contract > 55% blocked when txHash dispersion cannot be proven
	isC := func(_ context.Context, a common.Address) bool { return a == contract }
	c4 := &earlyCandidate{
		sig:       &types.TokenSignal{FlapReserveBNB: 12.0},
		buyBNB:    10.0,
		topBuyers: []holderShare{{addr: contract, tokens: 7.0}, {addr: whale, tokens: 2.0}},
	}
	if r := graduationQualityReject(ctx, c4, nil, isC); !strings.HasPrefix(r, "GRAD_CONTRACT_WASH") {
		t.Fatalf("expected GRAD_CONTRACT_WASH, got %q", r)
	}

	// Contract at 50% (<=55% cap) passes and MaxBuyerShare reflects EOA (20%), not contract (50%)
	c5 := &earlyCandidate{
		sig:       &types.TokenSignal{FlapReserveBNB: 12.0, MaxBuyerShare: 0.50},
		buyBNB:    10.0,
		topBuyers: []holderShare{{addr: contract, tokens: 5.0}, {addr: whale, tokens: 2.0}},
	}
	if r := graduationQualityReject(ctx, c5, nil, isC); r != "" {
		t.Fatalf("expected pass for 50%% contract + 20%% EOA, got %q", r)
	}
	if c5.sig.MaxBuyerShare != 0.20 {
		t.Fatalf("expected MaxBuyerShare updated to EOA 0.20, got %.2f", c5.sig.MaxBuyerShare)
	}
}
