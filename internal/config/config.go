package config

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Web       WebConfig       `yaml:"web" json:"web"`
	Network   NetworkConfig   `yaml:"network" json:"network"`
	Execution ExecutionConfig `yaml:"execution" json:"execution"`
	Flap      FlapConfig      `yaml:"flap" json:"flap"`
	FourMeme  FlapConfig      `yaml:"fourmeme" json:"fourmeme"`
	Pancake   PancakeConfig   `yaml:"pancake" json:"pancake"`
	HotChase  HotChaseConfig  `yaml:"hot_chase" json:"hot_chase"`
	Position  PositionConfig  `yaml:"position" json:"position"`
	Telegram  TelegramConfig  `yaml:"telegram" json:"telegram"`
	Storage   StorageConfig   `yaml:"storage" json:"storage"`
}

type WebConfig struct {
	Enabled      bool   `yaml:"enabled" json:"enabled"`
	ListenAddr   string `yaml:"listen_addr" json:"listen_addr"`
	AuthPassword string `yaml:"auth_password" json:"auth_password,omitempty"`
}

type NetworkConfig struct {
	HTTPRPC             string   `yaml:"http_rpc" json:"http_rpc"`
	HTTPRPCs            []string `yaml:"http_rpcs,omitempty" json:"http_rpcs,omitempty"`
	WSSRPC              string   `yaml:"wss_rpc" json:"wss_rpc"`
	WSSRPCs             []string `yaml:"wss_rpcs,omitempty" json:"wss_rpcs,omitempty"`
	AntiMEVRPC          string   `yaml:"anti_mev_rpc" json:"anti_mev_rpc"`
	AntiMEVRPCs         []string `yaml:"anti_mev_rpcs,omitempty" json:"anti_mev_rpcs,omitempty"`
	PerAttemptTimeoutMs int      `yaml:"per_attempt_timeout_ms" json:"per_attempt_timeout_ms"`
	ChainID             int64    `yaml:"chain_id" json:"chain_id"`
	IPFSGateway         string   `yaml:"ipfs_gateway" json:"ipfs_gateway"`
	PollBlocksMs        int      `yaml:"poll_blocks_ms" json:"poll_blocks_ms"`
}

func (n NetworkConfig) EffectiveHTTPRPCs(defaults []string) []string {
	var all []string
	if strings.TrimSpace(n.HTTPRPC) != "" {
		all = append(all, strings.TrimSpace(n.HTTPRPC))
	}
	all = append(all, n.HTTPRPCs...)
	// Only append built-in defaults when operator didn't explicitly curate http_rpcs.
	if len(n.HTTPRPCs) == 0 {
		all = append(all, defaults...)
	}
	return dedupStrings(all)
}

func (n NetworkConfig) EffectiveWSSRPCs(defaults []string) []string {
	var all []string
	if strings.TrimSpace(n.WSSRPC) != "" {
		all = append(all, strings.TrimSpace(n.WSSRPC))
	}
	all = append(all, n.WSSRPCs...)
	if len(n.WSSRPCs) == 0 {
		all = append(all, defaults...)
	}
	return dedupStrings(all)
}

func (n NetworkConfig) EffectiveAntiMEVRPCs(defaults []string) []string {
	var all []string
	if strings.TrimSpace(n.AntiMEVRPC) != "" {
		all = append(all, strings.TrimSpace(n.AntiMEVRPC))
	}
	all = append(all, n.AntiMEVRPCs...)
	if len(n.AntiMEVRPCs) == 0 {
		all = append(all, defaults...)
	}
	return dedupStrings(all)
}

func dedupStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	var out []string
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

type ExecutionConfig struct {
	DryRun             bool    `yaml:"dry_run" json:"dry_run"`
	PrivateKey         string  `yaml:"private_key" json:"private_key,omitempty"`
	BuyAmountBNB            float64 `yaml:"buy_amount_bnb" json:"buy_amount_bnb"`
	HotLeaderBuyBNB         float64 `yaml:"hot_leader_buy_bnb,omitempty" json:"hot_leader_buy_bnb,omitempty"`
	GradBuyBNB              float64 `yaml:"grad_buy_bnb,omitempty" json:"grad_buy_bnb,omitempty"`
	MaxSlippageBps          uint64  `yaml:"max_slippage_bps" json:"max_slippage_bps"`
	HotLeaderMaxSlippageBps uint64  `yaml:"hot_leader_max_slippage_bps,omitempty" json:"hot_leader_max_slippage_bps,omitempty"`
	GradMaxSlippageBps      uint64  `yaml:"grad_max_slippage_bps,omitempty" json:"grad_max_slippage_bps,omitempty"`
	GasPriceMultiplier      float64 `yaml:"gas_price_multiplier" json:"gas_price_multiplier"`
	MaxGasGwei         float64 `yaml:"max_gas_gwei" json:"max_gas_gwei"`
	BuyGasLimit        uint64  `yaml:"buy_gas_limit" json:"buy_gas_limit"`
	SellGasLimit       uint64  `yaml:"sell_gas_limit" json:"sell_gas_limit"`
	PreApprove         bool    `yaml:"pre_approve" json:"pre_approve"`
	// Global persistent live-tx safety caps enforced directly inside Executor.sendAndConfirm (0 falls back to safe defaults).
	MaxDailyGasBNB     float64 `yaml:"max_daily_gas_bnb" json:"max_daily_gas_bnb"`
	MaxConsecReverts   int     `yaml:"max_consec_reverts" json:"max_consec_reverts"`
	MaxLiveTxPerMinute int     `yaml:"max_live_tx_per_minute" json:"max_live_tx_per_minute"`
}

type FlapConfig struct {
	Enabled         bool                 `yaml:"enabled" json:"enabled"`
	EarlyMomentum   FlapMomentumConfig   `yaml:"early_momentum" json:"early_momentum"`
	GraduationSnipe FlapGraduationConfig `yaml:"graduation_snipe" json:"graduation_snipe"`
	Risk            FlapRiskConfig       `yaml:"risk" json:"risk"`
}

type FlapMomentumConfig struct {
	Enabled             bool    `yaml:"enabled" json:"enabled"`
	MinTokenAgeSeconds  int     `yaml:"min_token_age_seconds" json:"min_token_age_seconds"`
	MinProgress         float64 `yaml:"min_progress" json:"min_progress"`
	MaxProgress         float64 `yaml:"max_progress" json:"max_progress"`
	MinUniqueBuyers     int     `yaml:"min_unique_buyers" json:"min_unique_buyers"`
	MinNetInflowBNB     float64 `yaml:"min_net_inflow_bnb" json:"min_net_inflow_bnb"`
	MaxSingleBuyerShare float64 `yaml:"max_single_buyer_share" json:"max_single_buyer_share"`
	WindowSeconds       int     `yaml:"window_seconds" json:"window_seconds"`

	// Holder concentration (lifetime token holdings tracked from TokenBought/TokenSold, share of circulating bought supply)
	MaxTop1HolderShare float64 `yaml:"max_top1_holder_share" json:"max_top1_holder_share"`
	MaxTop3HolderShare float64 `yaml:"max_top3_holder_share" json:"max_top3_holder_share"`
	MaxCreatorShare    float64 `yaml:"max_creator_share" json:"max_creator_share"`
	RequireFullHistory bool    `yaml:"require_full_history" json:"require_full_history"`

	// Short-term order-flow quality / anti-chase
	RecentWindowSeconds    int     `yaml:"recent_window_seconds" json:"recent_window_seconds"`
	MaxRecentSellRatio     float64 `yaml:"max_recent_sell_ratio" json:"max_recent_sell_ratio"`
	MaxRecentSingleSellBNB float64 `yaml:"max_recent_single_sell_bnb" json:"max_recent_single_sell_bnb"`
	MaxProgressJump        float64 `yaml:"max_progress_jump" json:"max_progress_jump"`

	// Anti-bundle: launch-block multi-buy count only counts as bundle when total BNB also exceeds this
	BundleMinBNB float64 `yaml:"bundle_min_bnb" json:"bundle_min_bnb"`
}

type FlapGraduationConfig struct {
	Enabled              bool    `yaml:"enabled" json:"enabled"`
	MinProgress          float64 `yaml:"min_progress" json:"min_progress"`
	MaxProgress          float64 `yaml:"max_progress" json:"max_progress"`
	MinRecentBuys        int     `yaml:"min_recent_buys" json:"min_recent_buys"`
	MaxSellPressureRatio float64 `yaml:"max_sell_pressure_ratio" json:"max_sell_pressure_ratio"`
}

type FlapRiskConfig struct {
	MinReserveBNB          float64 `yaml:"min_reserve_bnb" json:"min_reserve_bnb"`
	PureBNBOnly            bool    `yaml:"pure_bnb_only" json:"pure_bnb_only"`
	MaxBuyTaxBps           uint64  `yaml:"max_buy_tax_bps" json:"max_buy_tax_bps"`
	MaxSellTaxBps          uint64  `yaml:"max_sell_tax_bps" json:"max_sell_tax_bps"`
	MaxCreatorRecentTokens int     `yaml:"max_creator_recent_tokens" json:"max_creator_recent_tokens"`
	MaxCreatorNonce        uint64  `yaml:"max_creator_nonce" json:"max_creator_nonce"`
	RequireSocials         bool    `yaml:"require_socials" json:"require_socials"`
	MinScore               int     `yaml:"min_score" json:"min_score"`
}

type PancakeConfig struct {
	Enabled  bool              `yaml:"enabled" json:"enabled"`
	EnableV2 bool              `yaml:"enable_v2" json:"enable_v2"`
	EnableV3 bool              `yaml:"enable_v3" json:"enable_v3"`
	Risk     PancakeRiskConfig `yaml:"risk" json:"risk"`
}

type PancakeRiskConfig struct {
	SkipLaunchpadGraduated bool    `yaml:"skip_launchpad_graduated" json:"skip_launchpad_graduated"`
	MinLiquidityBNB        float64 `yaml:"min_liquidity_bnb" json:"min_liquidity_bnb"`
	MinLPBurnedPct         float64 `yaml:"min_lp_burned_pct" json:"min_lp_burned_pct"`
	MinPoolTokenSharePct   float64 `yaml:"min_pool_token_share_pct" json:"min_pool_token_share_pct"`
	SimBuyBNB              float64 `yaml:"sim_buy_bnb" json:"sim_buy_bnb"`
	MaxBuyTaxBps           uint64  `yaml:"max_buy_tax_bps" json:"max_buy_tax_bps"`
	MaxSellTaxBps          uint64  `yaml:"max_sell_tax_bps" json:"max_sell_tax_bps"`
	MaxSellGas             uint64  `yaml:"max_sell_gas" json:"max_sell_gas"`
	UseGoPlus              bool    `yaml:"use_goplus" json:"use_goplus"`
	RejectMintable         bool    `yaml:"reject_mintable" json:"reject_mintable"`
	RejectBlacklist        bool    `yaml:"reject_blacklist" json:"reject_blacklist"`
	MinScore               int     `yaml:"min_score" json:"min_score"`
}

type HotChaseConfig struct {
	Enabled     bool                 `yaml:"enabled" json:"enabled"`
	InnerLeader HotInnerLeaderConfig `yaml:"inner_leader" json:"inner_leader"`
	OuterTrend  HotOuterTrendConfig  `yaml:"outer_trend" json:"outer_trend"`
	Exit        HotExitConfig        `yaml:"exit" json:"exit"`
}

// HotInnerLeaderConfig configures Plan A: high-retail-consensus inner-market viral leaders (Flap + Four.meme).
type HotInnerLeaderConfig struct {
	Enabled             bool    `yaml:"enabled" json:"enabled"`
	WindowSeconds       int     `yaml:"window_seconds" json:"window_seconds"`
	MinProgress         float64 `yaml:"min_progress" json:"min_progress"`
	MaxProgress         float64 `yaml:"max_progress" json:"max_progress"`
	MinUniqueBuyers     int     `yaml:"min_unique_buyers" json:"min_unique_buyers"`
	MinNetInflowBNB     float64 `yaml:"min_net_inflow_bnb" json:"min_net_inflow_bnb"`
	MinReserveBNB       float64 `yaml:"min_reserve_bnb" json:"min_reserve_bnb"`
	MaxEOABuyerShare    float64 `yaml:"max_eoa_buyer_share" json:"max_eoa_buyer_share"`
	MaxContractShare    float64 `yaml:"max_contract_share" json:"max_contract_share"`
	MaxTop1HolderShare  float64 `yaml:"max_top1_holder_share" json:"max_top1_holder_share"`
	MaxTop3HolderShare  float64 `yaml:"max_top3_holder_share" json:"max_top3_holder_share"`
	MaxCreatorShare     float64 `yaml:"max_creator_share" json:"max_creator_share"`
	RequireSymbolLeader bool    `yaml:"require_symbol_leader" json:"require_symbol_leader"`
}

// HotOuterTrendConfig configures Plan B: BSC DEX trending/hot breakout scanner (GeckoTerminal + PancakeSwap).
type HotOuterTrendConfig struct {
	Enabled         bool    `yaml:"enabled" json:"enabled"`
	PollSeconds     int     `yaml:"poll_seconds" json:"poll_seconds"`
	MinLiquidityUSD float64 `yaml:"min_liquidity_usd" json:"min_liquidity_usd"`
	MaxLiquidityUSD float64 `yaml:"max_liquidity_usd" json:"max_liquidity_usd"`
	MinPoolAgeMin   float64 `yaml:"min_pool_age_minutes" json:"min_pool_age_minutes"`
	MinM5Buys       int     `yaml:"min_m5_buys" json:"min_m5_buys"`
	MinM5Sells      int     `yaml:"min_m5_sells" json:"min_m5_sells"`
	MinBuySellRatio float64 `yaml:"min_buy_sell_ratio" json:"min_buy_sell_ratio"`
	MinM5VolumeUSD  float64 `yaml:"min_m5_volume_usd" json:"min_m5_volume_usd"`
	MinM5ChangePct  float64 `yaml:"min_m5_change_pct" json:"min_m5_change_pct"`
	MaxM5ChangePct  float64 `yaml:"max_m5_change_pct" json:"max_m5_change_pct"`
	MaxH1ChangePct  float64 `yaml:"max_h1_change_pct" json:"max_h1_change_pct"`
	CooldownMinutes int     `yaml:"cooldown_minutes" json:"cooldown_minutes"`
	// On-chain BNB order-flow verification (anti volume-bot farm, e.g. PNUT drip-buy + clustered-sell)
	FlowLookbackBlocks     int     `yaml:"flow_lookback_blocks" json:"flow_lookback_blocks"`
	MaxFlowSellBuyRatio    float64 `yaml:"max_flow_sell_buy_ratio" json:"max_flow_sell_buy_ratio"`
	MaxBlockSellReservePct float64 `yaml:"max_block_sell_reserve_pct" json:"max_block_sell_reserve_pct"`
	// Strict per-side tax cap (bps) for short-term outer hot-chase scalps (blocks 3%/3% graduated tax tokens like 雪球2027)
	MaxTaxBps uint64 `yaml:"max_tax_bps" json:"max_tax_bps"`
}

// HotExitConfig defines the fast +30%~50% scalp TP/SL profile dedicated to hot-chase positions.
type HotExitConfig struct {
	TP1Pct               float64 `yaml:"tp1_pct" json:"tp1_pct"`
	TP1SellRatio         float64 `yaml:"tp1_sell_ratio" json:"tp1_sell_ratio"`
	TP2Pct               float64 `yaml:"tp2_pct" json:"tp2_pct"`
	HardStopLossPct      float64 `yaml:"hard_stop_loss_pct" json:"hard_stop_loss_pct"`
	BreakevenActivatePct float64 `yaml:"breakeven_activate_pct" json:"breakeven_activate_pct"`
	BreakevenFloorPct    float64 `yaml:"breakeven_floor_pct" json:"breakeven_floor_pct"`
	TrailingActivatePct  float64 `yaml:"trailing_activate_pct" json:"trailing_activate_pct"`
	TrailingDrawdownPct  float64 `yaml:"trailing_drawdown_pct" json:"trailing_drawdown_pct"`
	MaxHoldMinutes       int     `yaml:"max_hold_minutes" json:"max_hold_minutes"`
}

type PositionConfig struct {
	MaxOpenPositions      int     `yaml:"max_open_positions" json:"max_open_positions"`
	SymbolCooldownMinutes int     `yaml:"symbol_cooldown_minutes" json:"symbol_cooldown_minutes"`
	PollIntervalMs        int     `yaml:"poll_interval_ms" json:"poll_interval_ms"`
	TP0Pct                float64 `yaml:"tp0_pct" json:"tp0_pct"`
	TP0SellRatio          float64 `yaml:"tp0_sell_ratio" json:"tp0_sell_ratio"`
	TP1Pct                float64 `yaml:"tp1_pct" json:"tp1_pct"`
	TP1SellRatio          float64 `yaml:"tp1_sell_ratio" json:"tp1_sell_ratio"`
	TP2Pct                float64 `yaml:"tp2_pct" json:"tp2_pct"`
	HardStopLossPct       float64 `yaml:"hard_stop_loss_pct" json:"hard_stop_loss_pct"`
	BreakevenActivatePct  float64 `yaml:"breakeven_activate_pct" json:"breakeven_activate_pct"`
	BreakevenFloorPct     float64 `yaml:"breakeven_floor_pct" json:"breakeven_floor_pct"`
	TrailingActivatePct   float64 `yaml:"trailing_activate_pct" json:"trailing_activate_pct"`
	TrailingDrawdownPct   float64 `yaml:"trailing_drawdown_pct" json:"trailing_drawdown_pct"`
	MaxHoldMinutes        int     `yaml:"max_hold_minutes" json:"max_hold_minutes"`
	// Absolute maximum holding time (minutes), enforced even AFTER TP1 (prevents 30m+ slow rugs / hidden mints like DINAR)
	HardMaxHoldMinutes int     `yaml:"hard_max_hold_minutes" json:"hard_max_hold_minutes"`
	EmergencyLPDropPct float64 `yaml:"emergency_lp_drop_pct" json:"emergency_lp_drop_pct"`
	FlapReserveDropPct float64 `yaml:"flap_reserve_drop_pct" json:"flap_reserve_drop_pct"`
	// Instant exit when ONE sell on an inner-market curve (Flap / Four.meme) >= X% of the peak reserve
	CurveSingleSellExitPct float64 `yaml:"curve_single_sell_exit_pct" json:"curve_single_sell_exit_pct"`
	// Instant exit when sells on the curve within 3s total >= X% of the peak reserve (coordinated multi-wallet dump)
	CurveBurstSellExitPct float64 `yaml:"curve_burst_sell_exit_pct" json:"curve_burst_sell_exit_pct"`
	DailyTakeProfitBNB    float64 `yaml:"daily_take_profit_bnb" json:"daily_take_profit_bnb"`
	DailyMaxLossBNB       float64 `yaml:"daily_max_loss_bnb" json:"daily_max_loss_bnb"`
}

type TelegramConfig struct {
	Enabled  bool   `yaml:"enabled" json:"enabled"`
	BotToken string `yaml:"bot_token" json:"bot_token"`
	ChatID   string `yaml:"chat_id" json:"chat_id"`
}

type StorageConfig struct {
	DataDir string `yaml:"data_dir" json:"data_dir"`
}

func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	cfg := DefaultConfig()
	if err := yaml.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("parse yaml: %w", err)
	}
	if envKey := strings.TrimSpace(os.Getenv("BSC_PRIVATE_KEY")); envKey != "" {
		cfg.Execution.PrivateKey = envKey
	}
	cfg.Execution.PrivateKey = strings.TrimPrefix(strings.TrimSpace(cfg.Execution.PrivateKey), "0x")
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func Save(path string, cfg *Config) error {
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshal yaml: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func DefaultConfig() *Config {
	return &Config{
		Web: WebConfig{
			Enabled:    true,
			ListenAddr: "0.0.0.0:8080",
		},
		Network: NetworkConfig{
			HTTPRPC:             "https://bsc-rpc.publicnode.com",
			WSSRPC:              "wss://bsc-rpc.publicnode.com",
			AntiMEVRPC:          "https://puissant-bsc.48.club",
			PerAttemptTimeoutMs: 1800,
			ChainID:             56,
			IPFSGateway:         "https://ipfs.io/ipfs/",
			PollBlocksMs:        1200,
		},
		Execution: ExecutionConfig{
			DryRun:             true,
			BuyAmountBNB:       0.036,
			MaxSlippageBps:     1200,
			GasPriceMultiplier: 1.15,
			MaxGasGwei:         5.0,
			BuyGasLimit:        450000,
			SellGasLimit:       500000,
			PreApprove:         true,
			MaxDailyGasBNB:     0.005,
			MaxConsecReverts:   3,
			MaxLiveTxPerMinute: 6,
		},
		Flap: FlapConfig{
			Enabled: true,
			EarlyMomentum: FlapMomentumConfig{
				Enabled:             true,
				MinTokenAgeSeconds:  25,
				MinProgress:         0.20,
				MaxProgress:         0.60,
				MinUniqueBuyers:     5,
				MinNetInflowBNB:     0.90,
				MaxSingleBuyerShare: 0.55,
				WindowSeconds:       90,

				MaxTop1HolderShare: 0.30,
				MaxTop3HolderShare: 0.50,
				MaxCreatorShare:    0.20,
				RequireFullHistory: true,

				RecentWindowSeconds:    30,
				MaxRecentSellRatio:     0.65,
				MaxRecentSingleSellBNB: 1.00,
				MaxProgressJump:        0.32,

				BundleMinBNB: 0.50,
			},
			GraduationSnipe: FlapGraduationConfig{
				Enabled:              true,
				MinProgress:          0.74,
				MaxProgress:          0.90,
				MinRecentBuys:        3,
				MaxSellPressureRatio: 0.45,
			},
			Risk: FlapRiskConfig{
				MinReserveBNB:          3.0,
				PureBNBOnly:            true,
				MaxBuyTaxBps:           100,
				MaxSellTaxBps:          100,
				MaxCreatorRecentTokens: 2,
				MaxCreatorNonce:        500,
				RequireSocials:         false,
				MinScore:               68,
			},
		},
		FourMeme: FlapConfig{
			Enabled: true,
			EarlyMomentum: FlapMomentumConfig{
				Enabled:             true,
				MinTokenAgeSeconds:  25,
				MinProgress:         0.30, // >= 5.5 BNB on 18 BNB curve to skip the 3~4.5 BNB rug-farm kill zone
				MaxProgress:         0.62,
				MinUniqueBuyers:     8,
				MinNetInflowBNB:     1.50,
				MaxSingleBuyerShare: 0.55,
				WindowSeconds:       90,

				MaxTop1HolderShare: 0.30,
				MaxTop3HolderShare: 0.50,
				MaxCreatorShare:    0.20,
				RequireFullHistory: true,

				RecentWindowSeconds:    30,
				MaxRecentSellRatio:     0.65,
				MaxRecentSingleSellBNB: 1.20,
				MaxProgressJump:        0.32,

				BundleMinBNB: 0.50,
			},
			GraduationSnipe: FlapGraduationConfig{
				Enabled:              true,
				MinProgress:          0.76,
				MaxProgress:          0.92,
				MinRecentBuys:        3,
				MaxSellPressureRatio: 0.45,
			},
			Risk: FlapRiskConfig{
				MinReserveBNB:          5.5,
				PureBNBOnly:            true,
				MaxBuyTaxBps:           150,
				MaxSellTaxBps:          150,
				MaxCreatorRecentTokens: 2,
				MaxCreatorNonce:        500,
				RequireSocials:         false,
				MinScore:               68,
			},
		},
		Pancake: PancakeConfig{
			Enabled:  false,
			EnableV2: true,
			EnableV3: true,
			Risk: PancakeRiskConfig{
				SkipLaunchpadGraduated: true,
				MinLiquidityBNB:        8.0,
				MinLPBurnedPct:         85.0,
				MinPoolTokenSharePct:   75.0,
				SimBuyBNB:              0.02,
				MaxBuyTaxBps:           500,
				MaxSellTaxBps:          500,
				MaxSellGas:             750000,
				UseGoPlus:              true,
				RejectMintable:         true,
				RejectBlacklist:        true,
				MinScore:               70,
			},
		},
		HotChase: HotChaseConfig{
			Enabled: true,
			InnerLeader: HotInnerLeaderConfig{
				Enabled:             true,
				WindowSeconds:       60,
				MinProgress:         0.35,
				MaxProgress:         0.68,
				MinUniqueBuyers:     10,
				MinNetInflowBNB:     2.0,
				MinReserveBNB:       5.0,
				MaxEOABuyerShare:    0.25,
				MaxContractShare:    0.40,
				MaxTop1HolderShare:  0.22,
				MaxTop3HolderShare:  0.40,
				MaxCreatorShare:     0.15,
				RequireSymbolLeader: true,
			},
			OuterTrend: HotOuterTrendConfig{
				Enabled:                false,
				PollSeconds:            20,
				MinLiquidityUSD:        18000,
				MaxLiquidityUSD:        120000,
				MinPoolAgeMin:          3.0,
				MinM5Buys:              20,
				MinM5Sells:             3,
				MinBuySellRatio:        1.2,
				MinM5VolumeUSD:         3000,
				MinM5ChangePct:         6.0,
				MaxM5ChangePct:         38.0,
				MaxH1ChangePct:         150.0,
				CooldownMinutes:        30,
				FlowLookbackBlocks:     300,
				MaxFlowSellBuyRatio:    0.70,
				MaxBlockSellReservePct: 4.0,
				MaxTaxBps:              100,
			},
			Exit: HotExitConfig{
				TP1Pct:               25.0,
				TP1SellRatio:         0.50,
				TP2Pct:               45.0,
				HardStopLossPct:      -12.0,
				BreakevenActivatePct: 12.0,
				BreakevenFloorPct:    5.0,
				TrailingActivatePct:  18.0,
				TrailingDrawdownPct:  6.0,
				MaxHoldMinutes:       5,
			},
		},
		Position: PositionConfig{
			MaxOpenPositions:       3,
			SymbolCooldownMinutes:  30,
			PollIntervalMs:         750,
			TP0Pct:                 10.0,
			TP0SellRatio:           0.30,
			TP1Pct:                 38.0,
			TP1SellRatio:           0.80,
			TP2Pct:                 110.0,
			HardStopLossPct:        -15.0,
			BreakevenActivatePct:   12.0,
			BreakevenFloorPct:      6.0,
			TrailingActivatePct:    18.0,
			TrailingDrawdownPct:    8.0,
			MaxHoldMinutes:         8,
			HardMaxHoldMinutes:     20,
			EmergencyLPDropPct:     35.0,
			FlapReserveDropPct:     25.0,
			CurveSingleSellExitPct: 15.0,
			CurveBurstSellExitPct:  18.0,
			DailyTakeProfitBNB:     0.048,
			DailyMaxLossBNB:        0.037,
		},
		Storage: StorageConfig{
			DataDir: "./data",
		},
	}
}

func (c *Config) Validate() error {
	if c.Network.HTTPRPC == "" {
		return errors.New("network.http_rpc is required")
	}
	if c.Execution.BuyAmountBNB <= 0 {
		return errors.New("execution.buy_amount_bnb must be > 0")
	}
	if c.Execution.HotLeaderBuyBNB < 0 || c.Execution.GradBuyBNB < 0 {
		return errors.New("strategy buy_amount_bnb overrides must be >= 0")
	}
	if c.Execution.MaxSlippageBps > 5000 || c.Execution.HotLeaderMaxSlippageBps > 5000 || c.Execution.GradMaxSlippageBps > 5000 {
		return errors.New("max_slippage_bps must be <= 5000 (50%)")
	}
	if c.Execution.GasPriceMultiplier < 0 || c.Execution.GasPriceMultiplier > 10.0 {
		return errors.New("execution.gas_price_multiplier must be in [0, 10.0]")
	}
	if c.Execution.MaxGasGwei < 0 || c.Execution.MaxGasGwei > 20.0 {
		return errors.New("execution.max_gas_gwei must be in [0, 20.0]")
	}
	if !c.Execution.DryRun && c.Execution.PrivateKey == "" {
		return errors.New("实盘模式 (dry_run=false) 必须先配置热钱包私钥")
	}
	if c.Position.MaxOpenPositions < 0 {
		return errors.New("position.max_open_positions must be >= 0")
	}
	if c.Position.HardStopLossPct >= 0 {
		return errors.New("position.hard_stop_loss_pct 必须为负数 (如 -15)")
	}
	if c.Position.TP1SellRatio <= 0 || c.Position.TP1SellRatio > 1.0 {
		return errors.New("position.tp1_sell_ratio 必须在 (0, 1.0] 之间")
	}
	if c.Position.TP0SellRatio < 0 || c.Position.TP0SellRatio >= 1.0 {
		return errors.New("position.tp0_sell_ratio 必须在 [0, 1.0) 之间 (0 = 关闭)")
	}
	if c.Flap.EarlyMomentum.MaxProgress > 0 && c.Flap.EarlyMomentum.MinProgress > c.Flap.EarlyMomentum.MaxProgress {
		return errors.New("flap.early_momentum.min_progress 不能大于 max_progress")
	}
	if c.FourMeme.EarlyMomentum.MaxProgress > 0 && c.FourMeme.EarlyMomentum.MinProgress > c.FourMeme.EarlyMomentum.MaxProgress {
		return errors.New("fourmeme.early_momentum.min_progress 不能大于 max_progress")
	}
	return nil
}

// MaskedCopy returns a copy safe to send to frontend UI (masks private key, auth password & telegram token).
func (c *Config) MaskedCopy() Config {
	cp := *c
	if cp.Execution.PrivateKey != "" {
		cp.Execution.PrivateKey = "********"
	}
	if cp.Web.AuthPassword != "" {
		cp.Web.AuthPassword = "********"
	}
	if cp.Telegram.BotToken != "" {
		cp.Telegram.BotToken = "********"
	}
	return cp
}
