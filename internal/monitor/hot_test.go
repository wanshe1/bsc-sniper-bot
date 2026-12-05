package monitor

import (
	"context"
	"strings"
	"testing"
	"time"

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
