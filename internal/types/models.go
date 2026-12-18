package types

import (
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

type Platform string

const (
	PlatformFlap      Platform = "FLAP"
	PlatformFourMeme  Platform = "FOURMEME"
	PlatformPancakeV2 Platform = "PANCAKE_V2"
	PlatformPancakeV3 Platform = "PANCAKE_V3"
)

type StrategyType string

const (
	StrategyFlapEarlyMomentum     StrategyType = "FLAP_EARLY_MOMENTUM"
	StrategyFlapGraduation80      StrategyType = "FLAP_GRADUATION_80"
	StrategyFlapHotLeader         StrategyType = "FLAP_HOT_LEADER"
	StrategyFourMemeEarlyMomentum StrategyType = "FOURMEME_EARLY_MOMENTUM"
	StrategyFourMemeGraduation80  StrategyType = "FOURMEME_GRADUATION_80"
	StrategyFourMemeHotLeader     StrategyType = "FOURMEME_HOT_LEADER"
	StrategyPancakeNewPool        StrategyType = "PANCAKE_NEW_POOL"
	StrategyHotTrending           StrategyType = "BSC_HOT_TRENDING"
)

func (s StrategyType) IsHotChase() bool {
	return s == StrategyFlapHotLeader || s == StrategyFourMemeHotLeader || s == StrategyHotTrending
}

type PositionStatus string

const (
	PositionOpen      PositionStatus = "OPEN"
	PositionPartialTP PositionStatus = "PARTIAL_TP"
	PositionClosed    PositionStatus = "CLOSED"
)

// TokenSignal represents a real-time entry candidate discovered by Flap or Pancake monitors.
type TokenSignal struct {
	ID              string         `json:"id"`
	Platform        Platform       `json:"platform"`
	Strategy        StrategyType   `json:"strategy"`
	Token           common.Address `json:"token"`
	Pool            common.Address `json:"pool"`
	V3Fee           uint32         `json:"v3_fee,omitempty"`
	Creator         common.Address `json:"creator"`
	Name            string         `json:"name"`
	Symbol          string         `json:"symbol"`
	MetaCID         string         `json:"meta_cid,omitempty"`
	FlapProgress    float64        `json:"flap_progress,omitempty"`
	FlapReserveBNB  float64        `json:"flap_reserve_bnb,omitempty"`
	UniqueBuyers    int            `json:"unique_buyers,omitempty"`
	BuyCount        int            `json:"buy_count,omitempty"`
	SellCount       int            `json:"sell_count,omitempty"`
	NetInflowBNB    float64        `json:"net_inflow_bnb,omitempty"`
	MaxBuyerShare   float64        `json:"max_buyer_share,omitempty"`
	IsFlapGraduated bool           `json:"is_flap_graduated,omitempty"`
	MaxTaxBps       uint64         `json:"max_tax_bps,omitempty"` // optional stricter per-side tax cap (bps) enforced by evaluator
	DetectedBlock   uint64         `json:"detected_block"`
	DetectedAt      time.Time      `json:"detected_at"`
}

// FlapGraduationEvent notifies PositionManager when a held Flap token migrates to PancakeSwap.
type FlapGraduationEvent struct {
	Token     common.Address
	Pool      common.Address
	Amount    *big.Int
	ETHAmount *big.Int
}

// RiskReport holds comprehensive security & alpha evaluation metrics.
type RiskReport struct {
	Passed              bool     `json:"passed"`
	Score               int      `json:"score"`
	RejectReason        string   `json:"reject_reason,omitempty"`
	Warnings            []string `json:"warnings,omitempty"`
	CanBuy              bool     `json:"can_buy"`
	CanSell             bool     `json:"can_sell"`
	BuyTaxBps           uint64   `json:"buy_tax_bps"`
	SellTaxBps          uint64   `json:"sell_tax_bps"`
	BuyGas              uint64   `json:"buy_gas"`
	SellGas             uint64   `json:"sell_gas"`
	LiquidityBNB        float64  `json:"liquidity_bnb"`
	CreatorTxCount      uint64   `json:"creator_tx_count,omitempty"`
	CreatorRecentTokens int      `json:"creator_recent_tokens,omitempty"`
	HasSocials          bool     `json:"has_socials"`
	SocialLinks         []string `json:"social_links,omitempty"`
	IsOpenSource        bool     `json:"is_open_source"`
	OwnerRenounced      bool     `json:"owner_renounced"`
	LPBurnedPct         float64  `json:"lp_burned_pct"`
	PoolTokenSharePct   float64  `json:"pool_token_share_pct,omitempty"`
	EvalLatencyMs       int64    `json:"eval_latency_ms"`
}

// Position tracks an active or historical token holding managed by TP/SL engine.
type Position struct {
	ID               string         `json:"id"`
	Token            common.Address `json:"token"`
	Name             string         `json:"name"`
	Symbol           string         `json:"symbol"`
	Platform         Platform       `json:"platform"`
	Strategy         StrategyType   `json:"strategy"`
	Pool             common.Address `json:"pool"`
	V3Fee            uint32         `json:"v3_fee,omitempty"`
	Status           PositionStatus `json:"status"`
	DryRun           bool           `json:"dry_run"`
	EntryTime        time.Time      `json:"entry_time"`
	InitialCostBNB   float64        `json:"initial_cost_bnb"`
	RemainingCostBNB float64        `json:"remaining_cost_bnb"`
	InitialTokensStr string         `json:"initial_tokens"`
	TokenBalanceStr  string         `json:"token_balance"`
	RealizedBNB      float64        `json:"realized_bnb"`
	PeakPnlPct       float64        `json:"peak_pnl_pct"`
	PeakBagPnlPct    float64        `json:"peak_bag_pnl_pct,omitempty"`
	LastPnlPct       float64        `json:"last_pnl_pct"`
	LastValueBNB     float64        `json:"last_value_bnb"`
	InitialPoolBNB   float64        `json:"initial_pool_bnb"`
	PeakPoolBNB      float64        `json:"peak_pool_bnb,omitempty"`
	TP0Done          bool           `json:"tp0_done"`
	TP1Done          bool           `json:"tp1_done"`
	BuyTaxBps        uint64         `json:"buy_tax_bps,omitempty"`
	SellTaxBps       uint64         `json:"sell_tax_bps"`
	BuyGas           uint64         `json:"buy_gas,omitempty"`
	SellGas          uint64         `json:"sell_gas,omitempty"`
	IsFlapGraduated  bool           `json:"is_flap_graduated,omitempty"`
	LastSimCheckUnix int64          `json:"last_sim_check_unix,omitempty"`
	BuyTxHash        string         `json:"buy_tx_hash"`
	LastSellTxHash   string         `json:"last_sell_tx_hash,omitempty"`
	SellFailCount    int            `json:"sell_fail_count,omitempty"` // persisted so crash-restarts cannot reset retry cap
	CloseReason      string         `json:"close_reason,omitempty"`
	ClosedAt         *time.Time     `json:"closed_at,omitempty"`
}

func (p *Position) TokenBalance() *big.Int {
	v, ok := new(big.Int).SetString(p.TokenBalanceStr, 10)
	if !ok {
		return big.NewInt(0)
	}
	return v
}

func (p *Position) SetTokenBalance(v *big.Int) {
	if v == nil {
		p.TokenBalanceStr = "0"
		return
	}
	p.TokenBalanceStr = v.String()
}

// TradeRecord is appended to trades.jsonl for full auditability & PnL analytics.
type TradeRecord struct {
	Timestamp   time.Time      `json:"timestamp"`
	PositionID  string         `json:"position_id"`
	Side        string         `json:"side"` // BUY | SELL
	DryRun      bool           `json:"dry_run"`
	Platform    Platform       `json:"platform"`
	Strategy    StrategyType   `json:"strategy"`
	Token       common.Address `json:"token"`
	Symbol      string         `json:"symbol"`
	AmountBNB   float64        `json:"amount_bnb"`
	GasBNB      float64        `json:"gas_bnb,omitempty"`
	TokenAmount string         `json:"token_amount"`
	TxHash      string         `json:"tx_hash"`
	Reason      string         `json:"reason"`
	PnlPct      float64        `json:"pnl_pct,omitempty"`
	RiskScore   int            `json:"risk_score,omitempty"`
}
