package risk

import (
	"context"
	"fmt"
	"math/big"

	"bsc-sniper-bot/internal/chainabi"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rpc"
)

type SimResult struct {
	CanBuy          bool
	CanSell         bool
	ExpectedBuyOut  *big.Int
	ActualBuyOut    *big.Int
	ExpectedSellOut *big.Int
	ActualSellOut   *big.Int
	BuyTaxBps       uint64
	SellTaxBps      uint64
	BuyGasUsed      uint64
	SellGasUsed     uint64
	FailReason      string
}

type InspectorSimulator struct {
	rpcClient *rpc.Client
}

func NewInspectorSimulator(rpcClient *rpc.Client) *InspectorSimulator {
	return &InspectorSimulator{rpcClient: rpcClient}
}

func (s *InspectorSimulator) SimulateV2(ctx context.Context, token common.Address, buyAmountWei *big.Int) (*SimResult, error) {
	calldata, err := chainabi.InspectorABI.Pack(
		"inspectV2",
		chainabi.PancakeV2RouterAddr,
		chainabi.WBNBAddr,
		token,
		buyAmountWei,
	)
	if err != nil {
		return nil, fmt.Errorf("pack inspectV2: %w", err)
	}
	return s.execOverrideCall(ctx, "inspectV2", calldata)
}

func (s *InspectorSimulator) SimulateV3(ctx context.Context, token common.Address, fee uint32, buyAmountWei *big.Int) (*SimResult, error) {
	calldata, err := chainabi.InspectorABI.Pack(
		"inspectV3",
		chainabi.PancakeV3SmartRouterAddr,
		chainabi.PancakeV3QuoterV2Addr,
		chainabi.WBNBAddr,
		token,
		big.NewInt(int64(fee)),
		buyAmountWei,
	)
	if err != nil {
		return nil, fmt.Errorf("pack inspectV3: %w", err)
	}
	return s.execOverrideCall(ctx, "inspectV3", calldata)
}

func (s *InspectorSimulator) execOverrideCall(ctx context.Context, method string, calldata []byte) (*SimResult, error) {
	simAddrHex := chainabi.InspectorSimAddr.Hex()
	tenBNB := new(big.Int).Mul(big.NewInt(10), big.NewInt(1e18))

	txArg := map[string]any{
		"to":   simAddrHex,
		"data": hexutil.Encode(calldata),
		"gas":  hexutil.EncodeUint64(4_000_000),
	}
	stateOverride := map[string]any{
		simAddrHex: map[string]any{
			"balance": hexutil.EncodeBig(tenBNB),
			"code":    chainabi.InspectorRuntimeHex(),
		},
	}

	var resultHex string
	if err := s.rpcClient.CallContext(ctx, &resultHex, "eth_call", txArg, "latest", stateOverride); err != nil {
		return nil, fmt.Errorf("eth_call %s stateOverride: %w", method, err)
	}

	rawBytes, err := hexutil.Decode(resultHex)
	if err != nil {
		return nil, fmt.Errorf("decode %s hex: %w", method, err)
	}

	type rawTuple struct {
		Res struct {
			CanBuy          bool
			CanSell         bool
			ExpectedBuyOut  *big.Int
			ActualBuyOut    *big.Int
			ExpectedSellOut *big.Int
			ActualSellOut   *big.Int
			BuyTaxBps       *big.Int
			SellTaxBps      *big.Int
			BuyGasUsed      *big.Int
			SellGasUsed     *big.Int
			FailReason      string
		}
	}

	var decoded rawTuple
	if err := chainabi.InspectorABI.UnpackIntoInterface(&decoded, method, rawBytes); err != nil {
		return nil, fmt.Errorf("unpack %s: %w", method, err)
	}

	r := decoded.Res
	return &SimResult{
		CanBuy:          r.CanBuy,
		CanSell:         r.CanSell,
		ExpectedBuyOut:  r.ExpectedBuyOut,
		ActualBuyOut:    r.ActualBuyOut,
		ExpectedSellOut: r.ExpectedSellOut,
		ActualSellOut:   r.ActualSellOut,
		BuyTaxBps:       r.BuyTaxBps.Uint64(),
		SellTaxBps:      r.SellTaxBps.Uint64(),
		BuyGasUsed:      r.BuyGasUsed.Uint64(),
		SellGasUsed:     r.SellGasUsed.Uint64(),
		FailReason:      r.FailReason,
	}, nil
}
