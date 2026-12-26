package trader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

func TestIsEVMRevertError(t *testing.T) {
	for _, msg := range []string{
		"execution reverted",
		"execution reverted: TransferHelper: TRANSFER_FROM_FAILED",
		"Pancake: INSUFFICIENT_OUTPUT_AMOUNT",
		"vm execution error: revert",
	} {
		if !isEVMRevertError(errors.New(msg)) {
			t.Fatalf("expected revert match for %q", msg)
		}
	}
	for _, msg := range []string{
		"context deadline exceeded",
		"EOF",
		"429 Too Many Requests",
		"insufficient funds for gas * price + value",
	} {
		if isEVMRevertError(errors.New(msg)) {
			t.Fatalf("should NOT treat transport/gas error %q as EVM revert", msg)
		}
	}
}

func TestReconcileBuyReceiptConfirmsLateTx(t *testing.T) {
	var recCalls atomic.Int32
	txHash := "0x1111111111111111111111111111111111111111111111111111111111111111"
	tok := common.HexToAddress("0x2222222222222222222222222222222222222222")
	balHex := fmt.Sprintf("0x%064x", big.NewInt(5000))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), `"eth_getTransactionReceipt"`) {
			if recCalls.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":null}`))
				return
			}
			// gasUsed = 0x186a0 (100000), effectiveGasPrice = 0x3b9aca00 (1 Gwei) => 0.0001 BNB
			_, _ = w.Write([]byte(fmt.Sprintf(
				`{"jsonrpc":"2.0","id":1,"result":{"status":"0x1","transactionHash":"%s","blockNumber":"0x10","blockHash":"0x%s","transactionIndex":"0x0","gasUsed":"0x186a0","cumulativeGasUsed":"0x186a0","effectiveGasPrice":"0x3b9aca00","logs":[],"logsBloom":"0x%s","type":"0x0"}}`,
				txHash, strings.Repeat("aa", 32), strings.Repeat("00", 256),
			)))
			return
		}
		if strings.Contains(string(body), `"eth_call"`) {
			_, _ = w.Write([]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":"%s"}`, balHex)))
			return
		}
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x0"}`))
	}))
	defer srv.Close()

	cli, err := ethclient.Dial(srv.URL)
	if err != nil {
		t.Fatalf("dial mock rpc: %v", err)
	}
	defer cli.Close()

	ex, err := NewExecutor(cli, nil, nil, config.DefaultConfig().Execution, 56)
	if err != nil {
		t.Fatalf("NewExecutor: %v", err)
	}
	ex.guard.SetDataDir(t.TempDir())
	// Simulate reserved gas held conservatively on initial timeout
	_ = ex.guard.Reserve(time.Now(), 0.002, 0.005, 3, 6)
	ex.guard.Settle(time.Now(), 0.002, 0, true, false, false, 3)

	te := &ReceiptTimeoutError{
		TxHash:         txHash,
		ReservedGasBNB: 0.002,
		GasPrice:       big.NewInt(1_000_000_000),
		IsBuy:          true,
		BuyBNB:         0.03,
		BuyBalBefore:   big.NewInt(1000),
		TxMinOut:       big.NewInt(3000),
		Token:          tok,
		Platform:       types.PlatformFlap,
		PreApprove:     false,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	status, res, err := ex.ReconcileBuyReceipt(ctx, te)
	if err != nil || status != "confirmed" || res == nil {
		t.Fatalf("expected confirmed, got status=%s res=%v err=%v", status, res, err)
	}
	if res.TokensReceived.Cmp(big.NewInt(4000)) != 0 {
		t.Fatalf("expected net tokens 4000 (5000-1000), got %s", res.TokensReceived.String())
	}
	if st := ex.GuardStatus(); st.DailyGasSpentBNB < 0.00009 || st.DailyGasSpentBNB > 0.00011 {
		t.Fatalf("expected guard gas reconciled to ~0.0001 BNB, got %f", st.DailyGasSpentBNB)
	}
}

func padWord(v *big.Int) []byte {
	out := make([]byte, 32)
	if v != nil {
		b := v.Bytes()
		if len(b) <= 32 {
			copy(out[32-len(b):], b)
		}
	}
	return out
}

func padAddrWord(a common.Address) []byte {
	out := make([]byte, 32)
	copy(out[12:], a.Bytes())
	return out
}

func TestExtractSellGrossBNBFromReceipt_AllPlatforms(t *testing.T) {
	wallet := common.HexToAddress("0x71De91f11C29ae071351cFAdeC0035B9C9be1703")
	token := common.HexToAddress("0x941919BdcB8Ab171CCB6008f7638cbA14d707777")
	other := common.HexToAddress("0x3333333333333333333333333333333333333333")

	// 1. PancakeV2: ignores earlier token internal swapBack Withdrawal & non-router Withdrawal, picks last router Withdrawal
	expectedV2 := big.NewInt(11858604922755720) // real 火羊 WBNB Withdrawal wad
	recV2 := &ethtypes.Receipt{
		Logs: []*ethtypes.Log{
			{
				Address: chainabi.WBNBAddr,
				Topics:  []common.Hash{chainabi.TopicWBNBWithdrawal, common.BytesToHash(chainabi.PancakeV2RouterAddr.Bytes())},
				Data:    padWord(big.NewInt(1_000_000_000_000_000)), // earlier internal tax swapBack
			},
			{
				Address: chainabi.WBNBAddr,
				Topics:  []common.Hash{chainabi.TopicWBNBWithdrawal, common.BytesToHash(other.Bytes())},
				Data:    padWord(big.NewInt(500_000_000_000_000_000)), // unrelated addr
			},
			{
				Address: chainabi.WBNBAddr,
				Topics:  []common.Hash{chainabi.TopicWBNBWithdrawal, common.BytesToHash(chainabi.PancakeV2RouterAddr.Bytes())},
				Data:    padWord(expectedV2),
			},
		},
	}
	gotV2 := extractSellGrossBNBFromReceipt(types.PlatformPancakeV2, token, wallet, recV2, nil)
	if gotV2 == nil || gotV2.Cmp(expectedV2) != 0 {
		t.Fatalf("PancakeV2 mismatch: want %s got %v", expectedV2, gotV2)
	}

	// 2. PancakeV3: reads WBNB Transfer to wallet in swap receipt (ignoring fee transfers)
	expectedV3 := big.NewInt(25_000_000_000_000_000)
	recV3 := &ethtypes.Receipt{
		Logs: []*ethtypes.Log{
			{
				Address: chainabi.WBNBAddr,
				Topics:  []common.Hash{chainabi.TopicERC20Transfer, common.BytesToHash(other.Bytes()), common.BytesToHash(other.Bytes())},
				Data:    padWord(big.NewInt(9_000_000_000_000_000)),
			},
			{
				Address: chainabi.WBNBAddr,
				Topics:  []common.Hash{chainabi.TopicERC20Transfer, common.BytesToHash(other.Bytes()), common.BytesToHash(wallet.Bytes())},
				Data:    padWord(expectedV3),
			},
		},
	}
	gotV3 := extractSellGrossBNBFromReceipt(types.PlatformPancakeV3, token, wallet, recV3, nil)
	if gotV3 == nil || gotV3.Cmp(expectedV3) != 0 {
		t.Fatalf("PancakeV3 Transfer mismatch: want %s got %v", expectedV3, gotV3)
	}
	// PancakeV3 fallback to unwrapRec Withdrawal when swap receipt lacks Transfer
	unwrapRec := &ethtypes.Receipt{
		Logs: []*ethtypes.Log{
			{
				Address: chainabi.WBNBAddr,
				Topics:  []common.Hash{chainabi.TopicWBNBWithdrawal, common.BytesToHash(wallet.Bytes())},
				Data:    padWord(expectedV3),
			},
		},
	}
	gotV3Fallback := extractSellGrossBNBFromReceipt(types.PlatformPancakeV3, token, wallet, &ethtypes.Receipt{}, unwrapRec)
	if gotV3Fallback == nil || gotV3Fallback.Cmp(expectedV3) != 0 {
		t.Fatalf("PancakeV3 unwrap fallback mismatch: want %s got %v", expectedV3, gotV3Fallback)
	}

	// 3. Flap.sh: TokenSold eth (word 4) is already net of protocol fee
	flapEth := big.NewInt(24831075600000000)
	flapFee := big.NewInt(253378300000000)
	var flapData []byte
	flapData = append(flapData, padWord(big.NewInt(1798252759))...)
	flapData = append(flapData, padAddrWord(token)...)
	flapData = append(flapData, padAddrWord(wallet)...)
	flapData = append(flapData, padWord(big.NewInt(1000))...)
	flapData = append(flapData, padWord(flapEth)...)
	flapData = append(flapData, padWord(flapFee)...)
	flapData = append(flapData, padWord(big.NewInt(18534745797))...)
	recFlap := &ethtypes.Receipt{
		Logs: []*ethtypes.Log{
			{
				Address: chainabi.FlapPortalAddr,
				Topics:  []common.Hash{chainabi.TopicFlapTokenSold},
				Data:    flapData,
			},
		},
	}
	gotFlap := extractSellGrossBNBFromReceipt(types.PlatformFlap, token, wallet, recFlap, nil)
	if gotFlap == nil || gotFlap.Cmp(flapEth) != 0 {
		t.Fatalf("Flap TokenSold mismatch: want %s got %v", flapEth, gotFlap)
	}

	// 4. Four.meme: TokenSale wallet payout is cost (word 4) - fee (word 5)
	fmCost := big.NewInt(33105884900000000)
	fmFee := big.NewInt(331058800000000)
	expectedFM := new(big.Int).Sub(fmCost, fmFee)
	var fmData []byte
	fmData = append(fmData, padAddrWord(token)...)
	fmData = append(fmData, padAddrWord(wallet)...)
	fmData = append(fmData, padWord(big.NewInt(41382769622))...)
	fmData = append(fmData, padWord(big.NewInt(798384))...)
	fmData = append(fmData, padWord(fmCost)...)
	fmData = append(fmData, padWord(fmFee)...)
	fmData = append(fmData, padWord(big.NewInt(1))...)
	fmData = append(fmData, padWord(big.NewInt(1))...)
	recFM := &ethtypes.Receipt{
		Logs: []*ethtypes.Log{
			{
				Address: chainabi.FourMemeManager2Addr,
				Topics:  []common.Hash{chainabi.TopicFourMemeTokenSale},
				Data:    fmData,
			},
		},
	}
	gotFM := extractSellGrossBNBFromReceipt(types.PlatformFourMeme, token, wallet, recFM, nil)
	if gotFM == nil || gotFM.Cmp(expectedFM) != 0 {
		t.Fatalf("Four.meme TokenSale mismatch: want %s got %v", expectedFM, gotFM)
	}
}

func TestExtractBuyTokensFromReceipt(t *testing.T) {
	wallet := common.HexToAddress("0x71De91f11C29ae071351cFAdeC0035B9C9be1703")
	token := common.HexToAddress("0x941919BdcB8Ab171CCB6008f7638cbA14d707777")
	pair := common.HexToAddress("0xab7b37cce2c3e5dee6e686e9bf89fe2054428c0b")
	feeAddr := common.HexToAddress("0x4444444444444444444444444444444444444444")

	rec := &ethtypes.Receipt{
		Logs: []*ethtypes.Log{
			{
				Address: token,
				Topics:  []common.Hash{chainabi.TopicERC20Transfer, common.BytesToHash(pair.Bytes()), common.BytesToHash(wallet.Bytes())},
				Data:    padWord(big.NewInt(10000)),
			},
			{
				Address: token,
				Topics:  []common.Hash{chainabi.TopicERC20Transfer, common.BytesToHash(pair.Bytes()), common.BytesToHash(feeAddr.Bytes())},
				Data:    padWord(big.NewInt(500)),
			},
			{
				Address: chainabi.WBNBAddr, // different token, must ignore
				Topics:  []common.Hash{chainabi.TopicERC20Transfer, common.BytesToHash(pair.Bytes()), common.BytesToHash(wallet.Bytes())},
				Data:    padWord(big.NewInt(99999)),
			},
			{
				Address: token,
				Topics:  []common.Hash{chainabi.TopicERC20Transfer, common.BytesToHash(wallet.Bytes()), common.BytesToHash(feeAddr.Bytes())},
				Data:    padWord(big.NewInt(100)),
			},
		},
	}
	got := extractBuyTokensFromReceipt(token, wallet, rec)
	if got == nil || got.Cmp(big.NewInt(9900)) != 0 {
		t.Fatalf("expected 9900 net tokens, got %v", got)
	}
}

func TestResolveSellProceedsBNB_StaleBalanceFallsBackToQuote(t *testing.T) {
	staleBal := big.NewInt(100_000_000_000_000_000) // 0.1 BNB unchanged (lagging RPC node)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":"0x%x"}`, staleBal)))
	}))
	defer srv.Close()

	cli, err := ethclient.Dial(srv.URL)
	if err != nil {
		t.Fatalf("dial mock rpc: %v", err)
	}
	defer cli.Close()

	ex, err := NewExecutor(cli, nil, nil, config.DefaultConfig().Execution, 56)
	if err != nil {
		t.Fatalf("NewExecutor: %v", err)
	}
	quoted := big.NewInt(11_860_000_000_000_000) // 0.01186 BNB
	gasBNB := 0.000014
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	got := ex.resolveSellProceedsBNB(
		ctx, types.PlatformPancakeV2,
		common.HexToAddress("0x941919BdcB8Ab171CCB6008f7638cbA14d707777"),
		common.HexToAddress("0x71De91f11C29ae071351cFAdeC0035B9C9be1703"),
		"火羊", &ethtypes.Receipt{BlockNumber: big.NewInt(141402803)}, nil,
		nil, staleBal, nil, staleBal, nil, quoted, gasBNB, false,
	)
	want := 0.01186 - gasBNB
	if got < want-1e-8 || got > want+1e-8 {
		t.Fatalf("expected quote fallback %.8f when balance lags, got %.8f", want, got)
	}
}

func TestReconcileSellReceipt_UsesReceiptLogsIgnoringStaleBalance(t *testing.T) {
	txHash := "0xbac82586842d0f5dcce8d044e14071d8a3d5681003543371567113c084209e15"
	tok := common.HexToAddress("0x941919BdcB8Ab171CCB6008f7638cbA14d707777")
	staleBal := big.NewInt(100_000_000_000_000_000)
	wadHex := fmt.Sprintf("0x%064x", big.NewInt(11858604922755720))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), `"eth_getTransactionReceipt"`) {
			// gasUsed = 0x26c34 (158772), effectiveGasPrice = 0x55d4a80 (90000000) => gasBNB = 0.00001428948
			_, _ = w.Write([]byte(fmt.Sprintf(
				`{"jsonrpc":"2.0","id":1,"result":{"status":"0x1","transactionHash":"%s","blockNumber":"0x86dc073","blockHash":"0x%s","transactionIndex":"0x0","gasUsed":"0x26c34","cumulativeGasUsed":"0x26c34","effectiveGasPrice":"0x55d4a80","logs":[{"address":"%s","topics":["%s","0x000000000000000000000000%s"],"data":"%s","blockNumber":"0x86dc073","transactionHash":"%s","transactionIndex":"0x0","blockHash":"0x%s","logIndex":"0x7","removed":false}],"logsBloom":"0x%s","type":"0x0"}}`,
				txHash, strings.Repeat("aa", 32),
				chainabi.WBNBAddr.Hex(),
				chainabi.TopicWBNBWithdrawal.Hex(),
				strings.ToLower(chainabi.PancakeV2RouterAddr.Hex()[2:]),
				wadHex,
				txHash, strings.Repeat("aa", 32),
				strings.Repeat("00", 256),
			)))
			return
		}
		_, _ = w.Write([]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":"0x%x"}`, staleBal)))
	}))
	defer srv.Close()

	cli, err := ethclient.Dial(srv.URL)
	if err != nil {
		t.Fatalf("dial mock rpc: %v", err)
	}
	defer cli.Close()

	ex, err := NewExecutor(cli, nil, nil, config.DefaultConfig().Execution, 56)
	if err != nil {
		t.Fatalf("NewExecutor: %v", err)
	}
	ex.guard.SetDataDir(t.TempDir())
	_ = ex.guard.Reserve(time.Now(), 0.001, 0.005, 3, 6)
	ex.guard.Settle(time.Now(), 0.001, 0, true, false, false, 3)

	pos := &types.Position{Symbol: "火羊", Token: tok, Platform: types.PlatformPancakeV2}
	te := &ReceiptTimeoutError{
		TxHash:         txHash,
		ReservedGasBNB: 0.001,
		GasPrice:       big.NewInt(90_000_000),
		Token:          tok,
		Platform:       types.PlatformPancakeV2,
		SellAmount:     big.NewInt(1000),
		QuotedT0:       big.NewInt(11_000_000_000_000_000),
		BNBBefore:      staleBal,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	status, res, err := ex.ReconcileSellReceipt(ctx, pos, te)
	if err != nil || status != "confirmed" || res == nil {
		t.Fatalf("expected confirmed, got status=%s res=%v err=%v", status, res, err)
	}
	wantNet := 0.01185860492275572 - 0.00001428948
	if res.BNBReceived < wantNet-1e-9 || res.BNBReceived > wantNet+1e-9 {
		t.Fatalf("expected exact net BNB %.10f from WBNB Withdrawal log, got %.10f", wantNet, res.BNBReceived)
	}
}
