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

	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/types"

	"github.com/ethereum/go-ethereum/common"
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
