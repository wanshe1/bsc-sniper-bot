# bsc-sniper-bot

[![CI](https://github.com/wanshe1/bsc-sniper-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/wanshe1/bsc-sniper-bot/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.25+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A low-latency, pure-Go (`CGO_ENABLED=0`) on-chain monitoring, adversarial risk-evaluation, anti-MEV execution, and automated position-management engine for **BNB Smart Chain (BSC)** — featuring a zero-deploy EVM `eth_call` state-override honeypot simulator, multi-venue launchpad & DEX ingestion, a self-healing RPC pool, strict next-block realistic simulation, and an embedded real-time WebUI control plane.

> **Disclaimer**: This repository is provided for educational, quantitative research, and on-chain security analysis purposes. Default configuration runs in strict simulation mode (`dry_run: true`).

---

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion ["Real-Time Multi-Venue Ingestion"]
        FLAP["Flap.sh Portal V8<br/>(WSS + HTTP Fallback)"]
        FOUR["Four.meme TokenManager2<br/>(WSS + Helper3)"]
        PCS["PancakeSwap V2 / V3<br/>(PairCreated / PoolCreated)"]
        HOT["BSC Hot Trending Scanner<br/>(GeckoTerminal + On-Chain Flow)"]
    end

    subgraph Filters ["Adversarial Microstructure & Anti-Rug Pipeline"]
        MIC["Anti-Bundle · Bump-Bot Guard<br/>Symbol Leader Registry · Wallet Profiler"]
        SIM["Zero-Deploy EVM State-Override<br/>Honeypot & Tax Inspector (~60-150ms)"]
        FLOW["300-Block On-Chain BNB Flow<br/>& Burst-Sell Farm Verifier"]
    end

    subgraph Infra ["Resilient Execution & Control"]
        RPC["Self-Healing Multi-Node RPC Pool<br/>(Latency Ranking + eth_getLogs Routing)"]
        EXEC["Anti-MEV Executor (48Club / BloxRoute)<br/>& Strict Next-Block Simulator"]
        POS["Position Manager<br/>(TP0/TP1/TP2 · Trailing · WSS Whale Exit · Hard Cap)"]
        JRN["Reject Journal & 10m Outcome Tracker<br/>+ Embedded WebUI (:8080)"]
    end

    FLAP & FOUR --> MIC --> EXEC
    PCS --> SIM --> EXEC
    HOT --> FLOW --> SIM
    MIC & SIM & FLOW & EXEC & POS <--> RPC
    EXEC --> POS
    MIC & SIM & FLOW --> JRN
    POS --> JRN
```

---

## Key Engineering Highlights

### 1. Multi-Venue Real-Time Signal Engine (`internal/monitor/`)
* **Flap.sh (`flap_monitor.go`)**: Direct WSS subscription to Flap Portal (`0xe2cE6ab80874Fa9Fa2aAE65D277Dd6B8e65C9De0`) tracking `TokenCreated`, `TokenBought`, `TokenSold`, `FlapTokenProgressChanged`, and `LaunchedToDEX` (with seamless DEX pool handoff upon bonding-curve graduation).
* **Four.meme (`fourmeme_monitor.go`)**: Direct WSS subscription to `TokenManager2` (`0x5c952063c7fc8610FFDB798152D69F0B9550762b`) paired with `TokenManagerHelper3` (`0xF251F83e40a78868FcfA3FA4599Dad6494E46034`) for native BNB quote filtering (`quote == 0x0`) and curve state inspection.
* **PancakeSwap V2 & V3 (`pancake_monitor.go`)**: Tracks `PairCreated` / `PoolCreated` WBNB pairs with delayed-liquidity retries and graduation dump-trap filtering.
* **Hot-Chase Strategies (`symbol_leader.go`, `hot_monitor.go`, `hot_flow.go`)**:
  * **Inner-Market Viral Leaders**: Cross-platform `SymbolLeaderRegistry` enforces ≥1.5× reserve lead over copycat tickers and ultra-dispersed buyer profiles.
  * **Outer-Market Trending Breakouts**: Scans live BSC DEX breakouts and verifies **on-chain BNB-denominated Swap logs** over the latest 300 blocks (catching count-based volume-bot farms and single-block clustered sell dumps).

### 2. Zero-Deploy EVM State-Override Simulator & Adversarial Risk Engine (`contracts/`, `internal/risk/`)
* **Atomic `eth_call` State-Override Inspector (`contracts/HoneypotInspector.sol` + `inspector_sim.go`)**: Injects precompiled runtime bytecode via `eth_call` `stateOverride` — no on-chain deployment or gas spent — executing `quote -> buy -> buy-tax -> approve -> sell -> sell-tax & sell-gas` in a single ~60–150ms RPC roundtrip for both PancakeSwap V2 and V3.
* **On-Chain Anti-Scam Defenses**:
  * **Launch-Block Sybil Bundle & Same-Block Burst Detection**
  * **Paid Bump-Bot Guard (`bot_guard.go`)**: Detects addresses spamming `<0.002 BNB` dust buys, strips their volume from momentum metrics, and permanently blacklists heavy bump-bot tokens.
  * **Parallel Top-Buyer Wallet Profiler (`symbol_leader.go`)**: Fetches `NonceAt` + `BalanceAt` for top non-contract EOA buyers to block HFT bot PvP traps (`BOT_PVP_TRAP`) and drained sybil farm cohorts (`EMPTY_FARM_WALLETS`).
  * **Contract Wash-Pump Dominance**: Distinguishes custom wash-trading contracts from legitimate EOAs (handling EIP-7702 delegated EOAs).
  * **Authenticity & LP Lock Verification**: Verifies launchpad graduation directly against `FlapPortal.getTokenV8` / `TokenManagerHelper3` (blocking fake `...7777` vanity rug pools), checks LP burn/lock share (`>= 85%`), circulating pool share (`>= 75%`), `owner()` renouncement, and non-blocking GoPlus security flags.

### 3. Self-Healing BSC RPC Pool (`internal/rpcpool/`)
* Background 20-second health probing with cluster block-lag checks (`<= 8` blocks behind head) and EWMA latency sorting.
* **Method-Aware `eth_getLogs` Routing**: Public nodes like `bsc.rpc.blxrbdn.com` (HTTP 403) and `bsc-dataseed*` (`-32005 limit exceeded`) reject `eth_getLogs` while remaining ultra-fast (~55–65ms) for `eth_call`. The pool routes `eth_getLogs` directly to log-capable endpoints (e.g. PublicNode / custom RPCs) and isolates log cooldowns per endpoint without degrading `eth_call` latency.

### 4. Strict Next-Block Realistic Simulator & Automated Risk Management (`internal/trader/`, `internal/position/`, `internal/journal/`)
* **Strict Simulation (`dry_run: true`)**: Waits for the actual next BSC block confirmation, enforces slippage reverts, deducts live gas + dynamic sell tax, and runs periodic 6-second live honeypot re-checks on open positions.
* **Anti-MEV Live Execution (`dry_run: false`)**: Local signing, atomic nonce management, private RPC broadcast (`48Club Puissant` / `BloxRoute`), and automatic background `PreApprove` after buy confirmation.
* **Multi-Layer Exit Engine**:
  * `TP0` (+10% sell 30%) + `TP1` (+38% sell 80% of remaining — locks ~110% principal before moonbag exposure) + `TP2` (+110% full exit)
  * Breakeven profit lock (+12% → +6% floor), undiluted remaining-bag trailing stop, hard stop-loss, stagnant time stop (8m), and unconditional `HardMaxHoldMinutes` (20m cap against slow hidden-mint rugs)
  * `<200ms` WSS-triggered curve exits: single whale sell (`>= 15%` peak reserve) and 3-second coordinated multi-wallet burst dump (`>= 18%` peak reserve)
  * Daily profit target & daily max-loss circuit breakers
* **Persistent Reject Journal (`internal/journal/`)**: Logs every filtered token to daily JSONL files and automatically tracks 10-minute on-chain outcome attribution (`AvoidedDump` vs `MissedPump` vs `Graduated`) to quantify filter precision.
* **Embedded Control Plane (`internal/web/`)**: Single-binary WebUI with SSE live log streaming, portfolio analytics, manual token inspector, strategy toggles, hot-reloading config editor, and reject-journal review tab.

---

## Project Structure

```text
bsc-sniper-bot/
├── cmd/bot/                  # Entrypoint, wiring, CLI flags & live --smoke-test
├── contracts/                # HoneypotInspector.sol (zero-deploy EVM simulator)
├── internal/
│   ├── chainabi/             # Minimal ABI bindings & precompiled inspector bytecode
│   ├── config/               # YAML config schema, validation & hot-reload defaults
│   ├── journal/              # Persistent reject journal & 10m outcome tracker
│   ├── loghub/               # Ring-buffered SSE log broadcaster
│   ├── monitor/              # Flap, Four.meme, Pancake V2/V3, HotTrending & anti-bot guards
│   ├── notify/               # Optional Telegram alert client
│   ├── position/             # Position lifecycle, TP/SL, WSS whale exits & circuit breakers
│   ├── risk/                 # EVM state-override simulator, Flap/Four.meme/Pancake evaluators
│   ├── rpcpool/              # Multi-node RPC pool with failover & eth_getLogs routing
│   ├── trader/               # Anti-MEV executor & strict next-block simulator
│   ├── types/                # Domain models
│   └── web/                  # Embedded HTTP API & WebUI static assets
├── config.example.yaml       # Full annotated configuration template (safe dry-run defaults)
└── go.mod
```

---

## Quickstart

### 1. Build
```bash
git clone https://github.com/wanshe1/bsc-sniper-bot.git
cd bsc-sniper-bot
cp config.example.yaml config.yaml
go build -o bsc-sniper-bot ./cmd/bot
```

### 2. Run Tests & Live Mainnet Smoke Check
```bash
# Run unit & live RPC tests
go test -v ./internal/...

# Verify live BSC Mainnet connectivity, EVM honeypot simulation & launchpad state queries
./bsc-sniper-bot --smoke-test
```

### 3. Run in Strict Simulation Mode (Default)
```bash
./bsc-sniper-bot --config config.yaml
```
Open the WebUI at `http://localhost:8080` (set `web.auth_password` in `config.yaml` before exposing beyond localhost). Runtime state is persisted to `./data/` (`positions.json`, `trades.jsonl`, and `journal/YYYY-MM-DD.jsonl`).

### 4. Live Trading Notes
1. Use a dedicated, low-balance hot wallet and inject the private key via environment variable rather than plaintext config:
   ```bash
   export BSC_PRIVATE_KEY="your_hot_wallet_private_key"
   ```
2. Set `execution.dry_run: false` and configure a low-latency dedicated BSC RPC/WSS endpoint.
3. Put the WebUI behind HTTPS / IP allowlist or an SSH tunnel before deploying on a public VPS.

---

## 中文简介

本项目是基于 **Go (`CGO_ENABLED=0`)** 开发的 BSC（BNB Smart Chain）低延迟链上监控、对抗性风控评估、防夹子交易执行与自动仓位管理引擎，单二进制内置中文 WebUI 控制台：
- **多源实时监听**：Flap.sh（Portal V8）、Four.meme（TokenManager2 + Helper3）、PancakeSwap V2/V3 新池及外盘热榜波段扫描。
- **零部署链上原子模拟**：利用 `eth_call` `stateOverride` 注入 `HoneypotInspector` 字节码，约 60~150ms 完成买/卖/税率/Gas 原子探测，拦截貔貅与高税盘。
- **实战对抗风控**：开盘捆绑/同块爆发拦截、`<0.002 BNB` 刷量机器人屏蔽、Top 买家链上画像（识别高频 PvP 机器人与空钱包农场）、外盘 300 区块链上真实 BNB 资金流与集中砸盘校验、真伪发射台毕业核验。
- **严格模拟盘与多层止盈止损**：下一区块实盘成交模拟、TP0/TP1/TP2 分批锁利回本、保本锁、移动回撤止盈、20 分钟硬持仓上限、`<200ms` WSS 鲸鱼单笔/3 秒协同砸盘逃生、日内熔断与 10 分钟自动拦截复盘。

---

## License

[MIT](LICENSE)
