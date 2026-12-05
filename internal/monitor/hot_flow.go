package monitor

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

// PancakeSwap V2 / V3 pool events used for on-chain BNB-denominated order-flow analysis.
var (
	topicV2Swap = common.HexToHash("0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822")
	topicV2Sync = common.HexToHash("0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1")
	// Uniswap-V3 style Swap(address,address,int256,int256,uint160,uint128,int24)
	topicV3SwapUni = common.HexToHash("0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67")
	// PancakeSwap V3 Swap(address,address,int256,int256,uint160,uint128,int24,uint128,uint128)
	topicV3SwapCake = common.HexToHash("0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83")
)

// HotFlowStats summarizes real BNB order-flow on a DEX pool over a recent block window.
// GeckoTerminal's m5 buy/sell ratio is COUNT-based and is trivially gamed by volume-bot farms
// (many tiny drip buys + a few large clustered sells, e.g. PNUT 2026-11-26), so we verify on-chain.
type HotFlowStats struct {
	FromBlock        uint64
	ToBlock          uint64
	Buys             int
	Sells            int
	BuyBNB           float64
	SellBNB          float64
	ReserveBNB       float64
	MaxBlockSellBNB  float64
	MaxBlockSellNum  int
	MaxBlockSellAt   uint64
	SellClusterBlock int // blocks containing >= 3 sells
}

func (s HotFlowStats) SellBuyRatio() float64 {
	if s.BuyBNB <= 0 {
		if s.SellBNB > 0 {
			return 99
		}
		return 0
	}
	return s.SellBNB / s.BuyBNB
}

func (s HotFlowStats) MaxBlockSellReservePct() float64 {
	if s.ReserveBNB <= 0 {
		return 0
	}
	return s.MaxBlockSellBNB / s.ReserveBNB * 100.0
}

func decodeInt256(b []byte) *big.Int {
	v := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		v.Sub(v, new(big.Int).Lsh(big.NewInt(1), uint(len(b)*8)))
	}
	return v
}

// analyzePoolFlow scans Swap logs of a PancakeSwap V2/V3 WBNB pool within [fromBlock, toBlock].
func analyzePoolFlow(ctx context.Context, client *ethclient.Client, pool, token common.Address, fromBlock, toBlock uint64) (HotFlowStats, error) {
	st := HotFlowStats{FromBlock: fromBlock, ToBlock: toBlock}
	wbnbIs0 := bytes.Compare(chainabi.WBNBAddr.Bytes(), token.Bytes()) < 0

	q := ethereum.FilterQuery{
		FromBlock: new(big.Int).SetUint64(fromBlock),
		Addresses: []common.Address{pool},
		Topics:    [][]common.Hash{{topicV2Swap, topicV2Sync, topicV3SwapUni, topicV3SwapCake}},
	}
	if toBlock > 0 {
		q.ToBlock = new(big.Int).SetUint64(toBlock)
	}
	logs, err := client.FilterLogs(ctx, q)
	if err != nil {
		return st, err
	}

	blockSell := make(map[uint64]float64)
	blockSellN := make(map[uint64]int)
	lastSyncReserve := -1.0
	for _, lg := range logs {
		if len(lg.Topics) == 0 {
			continue
		}
		switch lg.Topics[0] {
		case topicV2Sync:
			if len(lg.Data) >= 64 {
				r := lg.Data[32:64]
				if wbnbIs0 {
					r = lg.Data[0:32]
				}
				lastSyncReserve = chainabi.WeiToBNB(new(big.Int).SetBytes(r))
			}
		case topicV2Swap:
			if len(lg.Data) < 128 {
				continue
			}
			a0In := new(big.Int).SetBytes(lg.Data[0:32])
			a1In := new(big.Int).SetBytes(lg.Data[32:64])
			a0Out := new(big.Int).SetBytes(lg.Data[64:96])
			a1Out := new(big.Int).SetBytes(lg.Data[96:128])
			bnbIn, bnbOut := a1In, a1Out
			if wbnbIs0 {
				bnbIn, bnbOut = a0In, a0Out
			}
			if bnbIn.Sign() > 0 {
				st.Buys++
				st.BuyBNB += chainabi.WeiToBNB(bnbIn)
			} else if bnbOut.Sign() > 0 {
				v := chainabi.WeiToBNB(bnbOut)
				st.Sells++
				st.SellBNB += v
				blockSell[lg.BlockNumber] += v
				blockSellN[lg.BlockNumber]++
			}
		case topicV3SwapUni, topicV3SwapCake:
			if len(lg.Data) < 64 {
				continue
			}
			amt := decodeInt256(lg.Data[32:64])
			if wbnbIs0 {
				amt = decodeInt256(lg.Data[0:32])
			}
			// Pool perspective: positive = WBNB paid INTO pool (buy), negative = WBNB out (sell)
			if amt.Sign() > 0 {
				st.Buys++
				st.BuyBNB += chainabi.WeiToBNB(amt)
			} else if amt.Sign() < 0 {
				v := chainabi.WeiToBNB(new(big.Int).Neg(amt))
				st.Sells++
				st.SellBNB += v
				blockSell[lg.BlockNumber] += v
				blockSellN[lg.BlockNumber]++
			}
		}
	}

	for b, v := range blockSell {
		if v > st.MaxBlockSellBNB {
			st.MaxBlockSellBNB = v
			st.MaxBlockSellNum = blockSellN[b]
			st.MaxBlockSellAt = b
		}
		if blockSellN[b] >= 3 {
			st.SellClusterBlock++
		}
	}

	if lastSyncReserve > 0 {
		st.ReserveBNB = lastSyncReserve
	} else {
		st.ReserveBNB = queryWBNBBalance(ctx, client, pool)
	}
	return st, nil
}

func queryWBNBBalance(ctx context.Context, client *ethclient.Client, holder common.Address) float64 {
	data := make([]byte, 0, 36)
	data = append(data, 0x70, 0xa0, 0x82, 0x31) // balanceOf(address)
	data = append(data, common.LeftPadBytes(holder.Bytes(), 32)...)
	wbnb := chainabi.WBNBAddr
	out, err := client.CallContract(ctx, ethereum.CallMsg{To: &wbnb, Data: data}, nil)
	if err != nil || len(out) < 32 {
		return 0
	}
	return chainabi.WeiToBNB(new(big.Int).SetBytes(out[:32]))
}

// evaluateHotFlow applies the on-chain flow gates; returns "" when the pool passes.
func evaluateHotFlow(st HotFlowStats, cfg config.HotOuterTrendConfig) string {
	maxRatio := cfg.MaxFlowSellBuyRatio
	if maxRatio <= 0 {
		maxRatio = 0.70
	}
	maxBurst := cfg.MaxBlockSellReservePct
	if maxBurst <= 0 {
		maxBurst = 4.0
	}
	if st.BuyBNB <= 0 {
		return fmt.Sprintf("HOT_FLOW_NO_BUYS(blocks %d-%d)", st.FromBlock, st.ToBlock)
	}
	if st.ReserveBNB > 0 && st.MaxBlockSellReservePct() >= maxBurst {
		return fmt.Sprintf("HOT_SELL_BURST_FARM(block #%d: %d sells %.2f BNB = %.1f%% of %.1f BNB reserve >= %.1f%%)",
			st.MaxBlockSellAt, st.MaxBlockSellNum, st.MaxBlockSellBNB, st.MaxBlockSellReservePct(), st.ReserveBNB, maxBurst)
	}
	if st.SellBuyRatio() > maxRatio {
		return fmt.Sprintf("HOT_FLOW_SELL_HEAVY(sell %.2f / buy %.2f BNB = %.2f > %.2f)",
			st.SellBNB, st.BuyBNB, st.SellBuyRatio(), maxRatio)
	}
	return ""
}

// checkHotPoolFlow runs the on-chain BNB order-flow verification on the latest N blocks.
// Fails CLOSED: any RPC error rejects the candidate (we never chase blind).
func checkHotPoolFlow(ctx context.Context, client *ethclient.Client, pool, token common.Address, cfg config.HotOuterTrendConfig) (string, HotFlowStats) {
	if client == nil {
		return "HOT_FLOW_UNVERIFIED(no rpc client)", HotFlowStats{}
	}
	lookback := uint64(cfg.FlowLookbackBlocks)
	if lookback < 60 {
		lookback = 300
	}
	cctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	head, err := client.BlockNumber(cctx)
	if err != nil {
		return fmt.Sprintf("HOT_FLOW_UNVERIFIED(head: %v)", err), HotFlowStats{}
	}
	from := uint64(0)
	if head > lookback {
		from = head - lookback
	}
	// Pass toBlock=0 ("latest") to avoid cross-node head skew between BlockNumber and eth_getLogs nodes.
	st, err := analyzePoolFlow(cctx, client, pool, token, from, 0)
	st.ToBlock = head
	if err != nil {
		return fmt.Sprintf("HOT_FLOW_UNVERIFIED(logs: %v)", err), st
	}
	return evaluateHotFlow(st, cfg), st
}
