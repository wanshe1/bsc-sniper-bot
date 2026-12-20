package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/big"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"bsc-sniper-bot/internal/chainabi"
	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/journal"
	"bsc-sniper-bot/internal/loghub"
	"bsc-sniper-bot/internal/monitor"
	"bsc-sniper-bot/internal/notify"
	"bsc-sniper-bot/internal/position"
	"bsc-sniper-bot/internal/risk"
	"bsc-sniper-bot/internal/rpcpool"
	"bsc-sniper-bot/internal/trader"
	"bsc-sniper-bot/internal/types"
	"bsc-sniper-bot/internal/web"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

func main() {
	cfgPath := flag.String("config", "config.yaml", "Path to YAML configuration file")
	smokeTest := flag.Bool("smoke-test", false, "Run live BSC Mainnet diagnostic & self-test, then exit")
	runDuration := flag.Duration("duration", 0, "Optional max runtime duration (0 = run forever)")
	forceDryRun := flag.Bool("dry-run", false, "Force dry-run paper trading mode regardless of config")
	flag.Parse()

	hub := loghub.NewHub(350, 150)
	log.SetOutput(hub)
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("[FATAL] Failed to load config: %v", err)
	}
	if *forceDryRun {
		cfg.Execution.DryRun = true
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if *runDuration > 0 {
		var dcancel context.CancelFunc
		ctx, dcancel = context.WithTimeout(ctx, *runDuration)
		defer dcancel()
	}

	sigOS := make(chan os.Signal, 1)
	signal.Notify(sigOS, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case s := <-sigOS:
			log.Printf("[Main] Caught OS signal %v, shutting down gracefully...", s)
			cancel()
		case <-ctx.Done():
		}
	}()

	rpcPool, err := rpcpool.NewPool(
		cfg.Network.EffectiveHTTPRPCs(rpcpool.DefaultBSCHTTPRPCs),
		cfg.Network.PerAttemptTimeoutMs,
	)
	if err != nil {
		log.Fatalf("[FATAL] Initialize RPC failover pool: %v", err)
	}
	rpcPool.StartHealthMonitor(ctx)

	rawRPC, err := rpc.DialHTTPWithClient(rpcPool.PrimaryPlaceholderURL(), rpcPool.HTTPClient())
	if err != nil {
		log.Fatalf("[FATAL] Connect RPC pool client failed: %v", err)
	}
	defer rawRPC.Close()
	httpClient := ethclient.NewClient(rawRPC)

	var antiMevClients []*ethclient.Client
	for _, mevURL := range cfg.Network.EffectiveAntiMEVRPCs(rpcpool.DefaultBSCAntiMEVRPCs) {
		dctx, dcancel := context.WithTimeout(ctx, 4*time.Second)
		c, err := ethclient.DialContext(dctx, mevURL)
		dcancel()
		if err == nil {
			antiMevClients = append(antiMevClients, c)
			defer c.Close()
		} else {
			log.Printf("[WARN] Connect Anti-MEV RPC %s failed (%v)", mevURL, err)
		}
	}

	blockNum, err := httpClient.BlockNumber(ctx)
	if err != nil {
		log.Fatalf("[FATAL] Unable to query BSC block height: %v", err)
	}
	log.Printf("[Main] Connected to BSC Mainnet via %d-node RPC Pool (ChainID=%d, HeadBlock=%d, AntiMEV=%d, DryRun=%v)",
		rpcPool.Snapshot().TotalNodes, cfg.Network.ChainID, blockNum, len(antiMevClients), cfg.Execution.DryRun)

	flapEval := risk.NewFlapEvaluator(httpClient, cfg.Flap, cfg.Network.IPFSGateway)
	fourMemeEval := risk.NewFourMemeEvaluator(httpClient, cfg.FourMeme)
	pancakeEval := risk.NewPancakeEvaluator(httpClient, rawRPC, cfg.Pancake.Risk)
	executor, err := trader.NewExecutor(httpClient, antiMevClients, pancakeEval, cfg.Execution, cfg.Network.ChainID)
	if err != nil {
		log.Fatalf("[FATAL] Initialize trade executor: %v", err)
	}

	if *smokeTest {
		runLiveSmokeTest(ctx, httpClient, flapEval, fourMemeEval, pancakeEval, executor)
		return
	}

	notifier := notify.New(cfg.Telegram)
	executor.SetGuardDataDir(cfg.Storage.DataDir)
	executor.SetGuardAlertFunc(func(reason string) {
		notifier.Send("🛡️ TxGuard 全局实盘熔断触发", fmt.Sprintf("所有实盘广播已自动拦截，直至人工重置: %s", reason))
	})
	if err := journal.Init(cfg.Storage.DataDir); err != nil {
		log.Printf("[WARN] Reject journal disabled: %v", err)
	}
	defer journal.Close()
	signalCh := make(chan *types.TokenSignal, 256)
	gradCh := make(chan types.FlapGraduationEvent, 64)
	gradReg := monitor.NewGraduatedRegistry()
	var paused atomic.Bool

	posMgr, err := position.NewManager(cfg.Position, cfg.Storage.DataDir, executor, flapEval, fourMemeEval, pancakeEval, notifier, gradCh)
	if err != nil {
		log.Fatalf("[FATAL] Initialize position manager: %v", err)
	}
	posMgr.UpdateHotExitConfig(cfg.HotChase.Exit)

	leaderReg := monitor.NewSymbolLeaderRegistry()
	wssURLs := cfg.Network.EffectiveWSSRPCs(rpcpool.DefaultBSCWSSRPCs)
	flapMon := monitor.NewFlapMonitor(
		httpClient,
		wssURLs,
		cfg.Network.PollBlocksMs,
		cfg.Flap,
		flapEval,
		gradReg,
		signalCh,
		gradCh,
	)
	flapMon.SetTradeCallback(posMgr.NotifyFlapTrade)
	flapMon.SetLeaderRegistry(leaderReg)
	flapMon.UpdateHotConfig(cfg.HotChase)
	fourMemeMon := monitor.NewFourMemeMonitor(
		httpClient,
		wssURLs,
		cfg.Network.PollBlocksMs,
		cfg.FourMeme,
		fourMemeEval,
		gradReg,
		signalCh,
		gradCh,
	)
	fourMemeMon.SetTradeCallback(posMgr.NotifyFlapTrade)
	fourMemeMon.SetLeaderRegistry(leaderReg)
	fourMemeMon.UpdateHotConfig(cfg.HotChase)
	hotMon := monitor.NewHotTrendingMonitor(httpClient, cfg.HotChase, flapEval, fourMemeEval, signalCh)
	pancakeMon := monitor.NewPancakeMonitor(
		httpClient,
		wssURLs,
		cfg.Network.PollBlocksMs,
		cfg.Pancake,
		flapEval,
		gradReg,
		signalCh,
	)

	webSrv := web.NewServer(
		*cfgPath,
		cfg,
		&paused,
		httpClient,
		rpcPool,
		hub,
		flapEval,
		fourMemeEval,
		pancakeEval,
		flapMon,
		fourMemeMon,
		hotMon,
		pancakeMon,
		executor,
		posMgr,
		notifier,
	)
	if err := webSrv.Start(ctx); err != nil {
		log.Fatalf("[FATAL] Start WebUI server: %v", err)
	}

	posMgr.Start(ctx)
	flapMon.Start(ctx)
	fourMemeMon.Start(ctx)
	hotMon.Start(ctx)
	pancakeMon.Start(ctx)

	log.Printf("[Main] Engine started! Watching Flap.sh + Four.meme + HotChase(Inner=%v, Outer=%v) + PancakeSwap(V2=%v, V3=%v)",
		cfg.HotChase.Enabled && cfg.HotChase.InnerLeader.Enabled,
		cfg.HotChase.Enabled && cfg.HotChase.OuterTrend.Enabled,
		cfg.Pancake.EnableV2, cfg.Pancake.EnableV3)

	for i := 0; i < 6; i++ {
		go signalWorker(ctx, &paused, hub, signalCh, flapEval, fourMemeEval, pancakeEval, executor, posMgr, flapMon, fourMemeMon)
	}

	<-ctx.Done()
	log.Println("[Main] Bot stopped cleanly.")
}

func signalWorker(
	ctx context.Context,
	paused *atomic.Bool,
	hub *loghub.Hub,
	signalCh <-chan *types.TokenSignal,
	flapEval *risk.FlapEvaluator,
	fourMemeEval *risk.FourMemeEvaluator,
	pancakeEval *risk.PancakeEvaluator,
	executor *trader.Executor,
	posMgr *position.Manager,
	flapMon *monitor.FlapMonitor,
	fourMemeMon *monitor.FourMemeMonitor,
) {
	markDone := func(sig *types.TokenSignal) {
		if sig.Platform == types.PlatformFlap && flapMon != nil {
			flapMon.MarkTokenDone(sig.Token)
		} else if sig.Platform == types.PlatformFourMeme && fourMemeMon != nil {
			fourMemeMon.MarkTokenDone(sig.Token)
		}
	}
	// journalDrop persists a dropped signal; Flap & Four.meme drops are also queued for 10-minute outcome tracking.
	journalDrop := func(sig *types.TokenSignal, rep *types.RiskReport, stage, reason string) {
		id := journal.Record(journal.Entry{
			Token: sig.Token.Hex(), Symbol: sig.Symbol, Platform: string(sig.Platform),
			Strategy: string(sig.Strategy), Stage: stage, Detail: reason,
			Progress: sig.FlapProgress, LiqBNB: rep.LiquidityBNB,
		})
		if sig.Platform == types.PlatformFlap && flapMon != nil {
			flapMon.TrackSkip(sig.Token, id, sig.FlapProgress)
		} else if sig.Platform == types.PlatformFourMeme && fourMemeMon != nil {
			fourMemeMon.TrackSkip(sig.Token, id, sig.FlapProgress)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case sig := <-signalCh:
			if sig == nil {
				continue
			}

			evalCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			var rep *types.RiskReport
			switch sig.Platform {
			case types.PlatformFlap:
				rep = flapEval.Evaluate(evalCtx, sig)
			case types.PlatformFourMeme:
				rep = fourMemeEval.Evaluate(evalCtx, sig)
			default:
				rep = pancakeEval.Evaluate(evalCtx, sig)
			}
			cancel()

			if !rep.Passed {
				hub.PushSignalFeed(sig, rep, "REJECTED")
				log.Printf("[Risk-REJECT] %s (%s | %s) | Reason: %s | Tax: %d/%d bps | Liq: %.2f BNB | Latency: %dms",
					sig.Symbol, sig.Platform, sig.Strategy, rep.RejectReason, rep.BuyTaxBps, rep.SellTaxBps, rep.LiquidityBNB, rep.EvalLatencyMs)
				journalDrop(sig, rep, journal.StageRisk, rep.RejectReason)
				if isPermanentLaunchpadReject(rep.RejectReason) {
					markDone(sig)
				}
				continue
			}

			if paused.Load() {
				rep.RejectReason = "AUTO_BUY_PAUSED"
				hub.PushSignalFeed(sig, rep, "PAUSED")
				log.Printf("[Risk-PASS-PAUSED] %s (%s) passed score=%d, but auto-buy is paused", sig.Symbol, sig.Platform, rep.Score)
				journalDrop(sig, rep, journal.StageSkip, rep.RejectReason)
				continue
			}

			releaseSlot, canOpen, skipReason := posMgr.TryReserveOpen(sig.Token, sig.Symbol)
			if !canOpen {
				rep.RejectReason = skipReason
				hub.PushSignalFeed(sig, rep, "SKIPPED")
				log.Printf("[Skip] %s (%s) skipped: %s", sig.Symbol, sig.Token.Hex(), skipReason)
				journalDrop(sig, rep, journal.StageSkip, skipReason)
				continue
			}

			log.Printf("[Risk-PASS] %s (%s | %s) | Score: %d | Tax: %d/%d bps | Liq: %.2f BNB | Latency: %dms -> Executing BUY...",
				sig.Symbol, sig.Platform, sig.Strategy, rep.Score, rep.BuyTaxBps, rep.SellTaxBps, rep.LiquidityBNB, rep.EvalLatencyMs)

			buyCtx, bcancel := context.WithTimeout(ctx, 40*time.Second)
			buyRes, err := executor.ExecuteBuy(buyCtx, sig, rep)
			bcancel()
			if err != nil {
				var te *trader.ReceiptTimeoutError
				if errors.As(err, &te) {
					// Immediately mark token done so it can never be duplicate-bought while receipt reconciles.
					markDone(sig)
					rep.RejectReason = fmt.Sprintf("BUY_RECEIPT_PENDING(%s)", te.TxHash)
					hub.PushSignalFeed(sig, rep, "PENDING")
					posMgr.ReconcilePendingBuy(
						sig, rep, te, releaseSlot,
						func(_ *types.Position) {
							repCopy := *rep
							repCopy.RejectReason = ""
							hub.PushSignalFeed(sig, &repCopy, "BOUGHT")
						},
						func(reason string) {
							repCopy := *rep
							repCopy.RejectReason = reason
							hub.PushSignalFeed(sig, &repCopy, "EXEC_ERR")
							journalDrop(sig, &repCopy, journal.StageSkip, "EXEC_ERR("+reason+")")
						},
					)
					continue
				}
				releaseSlot()
				rep.RejectReason = fmt.Sprintf("EXEC_ERR: %v", err)
				hub.PushSignalFeed(sig, rep, "EXEC_ERR")
				log.Printf("[Exec-ERROR] Buy failed for %s (%s): %v", sig.Symbol, sig.Token.Hex(), err)
				journalDrop(sig, rep, journal.StageSkip, "EXEC_ERR("+err.Error()+")")
				// Never chase a token 15s later at a much higher price after slippage/frontrun/revert rejection.
				errMsg := err.Error()
				if strings.Contains(errMsg, "滑点") || strings.Contains(errMsg, "BUY_SIM_REVERTED") || strings.Contains(errMsg, "buy tx reverted") {
					markDone(sig)
				}
				continue
			}

			posMgr.RegisterBuy(sig, rep, buyRes, executor.IsDryRun())
			releaseSlot()
			markDone(sig)
			hub.PushSignalFeed(sig, rep, "BOUGHT")
		}
	}
}

func isPermanentLaunchpadReject(reason string) bool {
	return strings.HasPrefix(reason, "NON_BNB_QUOTE_TOKEN") ||
		strings.HasPrefix(reason, "HIGH_FLAP_TAX") ||
		strings.HasPrefix(reason, "HIGH_FOURMEME_TAX") ||
		strings.HasPrefix(reason, "UNSUPPORTED_FOURMEME_VERSION") ||
		strings.HasPrefix(reason, "SERIAL_DEPLOYER") ||
		strings.HasPrefix(reason, "BOT_FACTORY_CREATOR") ||
		strings.HasPrefix(reason, "NOT_IN_BONDING_CURVE")
}

func runLiveSmokeTest(
	ctx context.Context,
	httpClient *ethclient.Client,
	flapEval *risk.FlapEvaluator,
	fourMemeEval *risk.FourMemeEvaluator,
	pancakeEval *risk.PancakeEvaluator,
	executor *trader.Executor,
) {
	fmt.Println("================================================================")
	fmt.Println("  BSC Sniper Bot — Live Mainnet Diagnostic & Smoke Test")
	fmt.Println("================================================================")

	cake := common.HexToAddress("0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82")
	cakeV2Pair := common.HexToAddress("0x0eD7e52944161450477ee417DE9Cd3a859b14fD0")

	sigV2 := &types.TokenSignal{
		Platform: types.PlatformPancakeV2,
		Strategy: types.StrategyPancakeNewPool,
		Token:    cake,
		Pool:     cakeV2Pair,
		Symbol:   "CAKE",
	}
	repV2 := pancakeEval.Evaluate(ctx, sigV2)
	fmt.Printf("[1/3] PancakeSwap V2 Risk & Atomic Sim (CAKE):\n")
	fmt.Printf("      Passed=%v (%s) | Score=%d | CanBuy=%v | CanSell=%v | Tax=%d/%d bps | Gas=%d/%d | Liq=%.1f BNB | Latency=%dms\n",
		repV2.Passed, repV2.RejectReason, repV2.Score, repV2.CanBuy, repV2.CanSell, repV2.BuyTaxBps, repV2.SellTaxBps,
		repV2.BuyGas, repV2.SellGas, repV2.LiquidityBNB, repV2.EvalLatencyMs)

	qV3, err := executor.QuoteBuyTokens(ctx, types.PlatformPancakeV3, cake, 2500, chainabi.BNBToWei(0.05))
	if err != nil {
		fmt.Printf("[2/3] PancakeSwap V3 Quote FAILED: %v\n", err)
	} else {
		fmt.Printf("[2/3] PancakeSwap V3 QuoterV2 (0.05 BNB -> CAKE): %.4f CAKE\n", chainabi.WeiToBNB(qV3))
	}

	head, _ := httpClient.BlockNumber(ctx)
	from := head - 60
	logs, err := httpClient.FilterLogs(ctx, ethereum.FilterQuery{
		FromBlock: new(big.Int).SetUint64(from),
		ToBlock:   new(big.Int).SetUint64(head),
		Addresses: []common.Address{chainabi.FlapPortalAddr},
		Topics:    [][]common.Hash{{chainabi.TopicFlapProgressChanged}},
	})
	if err != nil || len(logs) == 0 {
		fmt.Printf("[3/4] Flap.sh live check: no recent progress logs in last 60 blocks (err=%v)\n", err)
	} else {
		sampleToken := common.BytesToAddress(logs[len(logs)-1].Data[0:32])
		sigFlap := &types.TokenSignal{
			Platform:     types.PlatformFlap,
			Strategy:     types.StrategyFlapEarlyMomentum,
			Token:        sampleToken,
			UniqueBuyers: 5,
		}
		repFlap := flapEval.Evaluate(ctx, sigFlap)
		qFlap, qErr := executor.QuoteBuyTokens(ctx, types.PlatformFlap, sampleToken, 0, chainabi.BNBToWei(0.02))
		fmt.Printf("[3/4] Flap.sh Live Bonding-Curve Eval (Token %s):\n", sampleToken.Hex())
		fmt.Printf("      Progress=%.2f%% | Reserve=%.3f BNB | Tax=%d/%d bps | Score=%d | Passed=%v (%s) | Latency=%dms\n",
			sigFlap.FlapProgress*100, sigFlap.FlapReserveBNB, repFlap.BuyTaxBps, repFlap.SellTaxBps,
			repFlap.Score, repFlap.Passed, repFlap.RejectReason, repFlap.EvalLatencyMs)
		if qErr == nil {
			fmt.Printf("      Flap Portal.quoteExactInput(0.02 BNB) -> %.2f tokens\n", chainabi.WeiToBNB(qFlap))
		}
	}

	fmLogs, fmErr := httpClient.FilterLogs(ctx, ethereum.FilterQuery{
		FromBlock: new(big.Int).SetUint64(head - 400),
		ToBlock:   new(big.Int).SetUint64(head),
		Addresses: []common.Address{chainabi.FourMemeManager2Addr},
		Topics:    [][]common.Hash{{chainabi.TopicFourMemeTokenPurchase}},
	})
	if fmErr != nil || len(fmLogs) == 0 {
		fmt.Printf("[4/4] Four.meme live check: no recent TokenPurchase logs in last 400 blocks (err=%v)\n", fmErr)
	} else {
		var fmSample common.Address
		for i := len(fmLogs) - 1; i >= 0; i-- {
			if len(fmLogs[i].Data) < 8*32 {
				continue
			}
			tok := common.BytesToAddress(fmLogs[i].Data[0:32])
			funds := chainabi.WeiToBNB(new(big.Int).SetBytes(fmLogs[i].Data[7*32 : 8*32]))
			if funds <= 35.0 {
				fmSample = tok
				break
			}
		}
		if fmSample == chainabi.ZeroAddr {
			fmSample = common.BytesToAddress(fmLogs[len(fmLogs)-1].Data[0:32])
		}
		sigFM := &types.TokenSignal{
			Platform:     types.PlatformFourMeme,
			Strategy:     types.StrategyFourMemeEarlyMomentum,
			Token:        fmSample,
			UniqueBuyers: 6,
		}
		repFM := fourMemeEval.Evaluate(ctx, sigFM)
		qFMBuy, bErr := executor.QuoteBuyTokens(ctx, types.PlatformFourMeme, fmSample, 0, chainabi.BNBToWei(0.02))
		fmt.Printf("[4/4] Four.meme Live Bonding-Curve Eval (Token %s):\n", fmSample.Hex())
		fmt.Printf("      Progress=%.2f%% | Reserve=%.3f BNB | Tax=%d/%d bps | Score=%d | Passed=%v (%s) | Latency=%dms\n",
			sigFM.FlapProgress*100, sigFM.FlapReserveBNB, repFM.BuyTaxBps, repFM.SellTaxBps,
			repFM.Score, repFM.Passed, repFM.RejectReason, repFM.EvalLatencyMs)
		if bErr == nil && qFMBuy != nil && qFMBuy.Sign() > 0 {
			qFMSell, sErr := executor.QuoteSellBNB(ctx, types.PlatformFourMeme, fmSample, 0, qFMBuy)
			fmt.Printf("      Helper3.tryBuy(0.02 BNB) -> %.2f tokens | trySell -> %.5f BNB (err=%v)\n",
				chainabi.WeiToBNB(qFMBuy), chainabi.WeiToBNB(qFMSell), sErr)
		} else {
			fmt.Printf("      Helper3.tryBuy failed: %v\n", bErr)
		}
	}
	fmt.Println("================================================================")
}
