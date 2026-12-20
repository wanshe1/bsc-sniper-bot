package web

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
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

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

//go:embed static/*
var staticFS embed.FS

type Server struct {
	cfgPath      string
	cfgMu        sync.RWMutex
	cfg          *config.Config
	paused       *atomic.Bool
	startedAt    time.Time
	httpClient   *ethclient.Client
	rpcPool      *rpcpool.Pool
	hub          *loghub.Hub
	flapEval     *risk.FlapEvaluator
	fourMemeEval *risk.FourMemeEvaluator
	pancakeEval  *risk.PancakeEvaluator
	flapMon      *monitor.FlapMonitor
	fourMemeMon  *monitor.FourMemeMonitor
	hotMon       *monitor.HotTrendingMonitor
	pancakeMon   *monitor.PancakeMonitor
	executor     *trader.Executor
	posMgr       *position.Manager
	notifier     *notify.Notifier

	telemetryMu  sync.RWMutex
	headBlock    uint64
	walletStat   trader.WalletStatus
	bnbPriceUSDT float64

	loginMu    sync.Mutex
	loginFails map[string][]time.Time
}

func NewServer(
	cfgPath string,
	cfg *config.Config,
	paused *atomic.Bool,
	httpClient *ethclient.Client,
	rpcPool *rpcpool.Pool,
	hub *loghub.Hub,
	flapEval *risk.FlapEvaluator,
	fourMemeEval *risk.FourMemeEvaluator,
	pancakeEval *risk.PancakeEvaluator,
	flapMon *monitor.FlapMonitor,
	fourMemeMon *monitor.FourMemeMonitor,
	hotMon *monitor.HotTrendingMonitor,
	pancakeMon *monitor.PancakeMonitor,
	executor *trader.Executor,
	posMgr *position.Manager,
	notifier *notify.Notifier,
) *Server {
	return &Server{
		cfgPath:      cfgPath,
		cfg:          cfg,
		paused:       paused,
		startedAt:    time.Now(),
		httpClient:   httpClient,
		rpcPool:      rpcPool,
		hub:          hub,
		flapEval:     flapEval,
		fourMemeEval: fourMemeEval,
		pancakeEval:  pancakeEval,
		flapMon:      flapMon,
		fourMemeMon:  fourMemeMon,
		hotMon:       hotMon,
		pancakeMon:   pancakeMon,
		executor:     executor,
		posMgr:       posMgr,
		notifier:     notifier,
		loginFails:   make(map[string][]time.Time),
	}
}

func (s *Server) Start(ctx context.Context) error {
	s.cfgMu.RLock()
	webCfg := s.cfg.Web
	s.cfgMu.RUnlock()

	if !webCfg.Enabled {
		return nil
	}

	go s.telemetryRefresher(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/login", s.handleLogin)
	mux.HandleFunc("/api/auth-check", s.handleAuthCheck)
	mux.HandleFunc("/api/overview", s.withAuth(s.handleOverview))
	mux.HandleFunc("/api/engine/toggle", s.withAuth(s.handleEngineToggle))
	mux.HandleFunc("/api/inspect", s.withAuth(s.handleInspectToken))
	mux.HandleFunc("/api/manual-buy", s.withAuth(s.handleManualBuy))
	mux.HandleFunc("/api/positions/sell", s.withAuth(s.handleManualSell))
	mux.HandleFunc("/api/positions/reset-dryrun", s.withAuth(s.handleResetDryRun))
	mux.HandleFunc("/api/guard/reset", s.withAuth(s.handleGuardReset))
	mux.HandleFunc("/api/config", s.withAuth(s.handleConfig))
	mux.HandleFunc("/api/logs", s.withAuth(s.handleLogs))
	mux.HandleFunc("/api/journal", s.withAuth(s.handleJournal))
	mux.HandleFunc("/api/logs/clear", s.withAuth(s.handleClearLogs))
	mux.HandleFunc("/api/logs/stream", s.withAuth(s.handleLogStream))

	subFS, err := fs.Sub(staticFS, "static")
	if err != nil {
		return err
	}
	mux.Handle("/", http.FileServer(http.FS(subFS)))

	srv := &http.Server{
		Addr:              webCfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	go func() {
		log.Printf("[WebUI] Control panel listening on http://%s", webCfg.ListenAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[ERROR] WebUI server failed: %v", err)
		}
	}()
	return nil
}

func (s *Server) telemetryRefresher(ctx context.Context) {
	usdtAddr := common.HexToAddress("0x55d398326f99059fF775485246999027B3197955")
	tickCnt := 0
	refresh := func() {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		bn, _ := s.httpClient.BlockNumber(cctx)
		var bnbUSDT float64
		if tickCnt%5 == 0 {
			if qOut, err := s.executor.QuoteBuyTokens(cctx, types.PlatformPancakeV2, usdtAddr, 0, big.NewInt(1e18)); err == nil && qOut.Sign() > 0 {
				bnbUSDT = chainabi.WeiToBNB(qOut)
			}
		}
		tickCnt++
		cancel()
		ws := s.executor.GetWalletStatus(ctx)

		s.telemetryMu.Lock()
		if bn > 0 {
			s.headBlock = bn
		}
		if bnbUSDT > 50 {
			s.bnbPriceUSDT = bnbUSDT
		}
		s.walletStat = ws
		s.telemetryMu.Unlock()
	}
	refresh()

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refresh()
		}
	}
}

func (s *Server) expectedToken() string {
	s.cfgMu.RLock()
	pw := s.cfg.Web.AuthPassword
	s.cfgMu.RUnlock()
	if pw == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("bsc-sniper-auth:" + pw))
	return hex.EncodeToString(sum[:])
}

func (s *Server) isAuthorized(r *http.Request) bool {
	exp := s.expectedToken()
	if exp == "" {
		return true
	}
	if c, err := r.Cookie("bsc_bot_session"); err == nil && subtle.ConstantTimeCompare([]byte(c.Value), []byte(exp)) == 1 {
		return true
	}
	if hdr := strings.TrimSpace(r.Header.Get("X-Auth-Token")); hdr != "" {
		sum := sha256.Sum256([]byte("bsc-sniper-auth:" + hdr))
		if subtle.ConstantTimeCompare([]byte(hex.EncodeToString(sum[:])), []byte(exp)) == 1 ||
			subtle.ConstantTimeCompare([]byte(hdr), []byte(exp)) == 1 {
			return true
		}
	}
	return false
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.isAuthorized(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "UNAUTHORIZED", "need_login": true})
			return
		}
		next(w, r)
	}
}

func (s *Server) clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (s *Server) isLoginBlocked(ip string, now time.Time) bool {
	s.loginMu.Lock()
	defer s.loginMu.Unlock()
	cutoff := now.Add(-1 * time.Minute)
	fails := s.loginFails[ip][:0]
	for _, ts := range s.loginFails[ip] {
		if ts.After(cutoff) {
			fails = append(fails, ts)
		}
	}
	if len(fails) == 0 {
		delete(s.loginFails, ip)
		return false
	}
	s.loginFails[ip] = fails
	return len(fails) >= 5
}

func (s *Server) recordLoginFail(ip string, now time.Time) {
	s.loginMu.Lock()
	s.loginFails[ip] = append(s.loginFails[ip], now)
	s.loginMu.Unlock()
}

func (s *Server) clearLoginFails(ip string) {
	s.loginMu.Lock()
	delete(s.loginFails, ip)
	s.loginMu.Unlock()
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	now := time.Now()
	ip := s.clientIP(r)
	if s.isLoginBlocked(ip, now) {
		writeJSON(w, http.StatusTooManyRequests, map[string]any{"ok": false, "error": "密码错误次数过多，请 1 分钟后再试"})
		return
	}
	var req struct {
		Password string `json:"password"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	_ = json.NewDecoder(r.Body).Decode(&req)

	s.cfgMu.RLock()
	pw := s.cfg.Web.AuthPassword
	s.cfgMu.RUnlock()

	if pw != "" && subtle.ConstantTimeCompare([]byte(req.Password), []byte(pw)) != 1 {
		s.recordLoginFail(ip, now)
		writeJSON(w, http.StatusForbidden, map[string]any{"ok": false, "error": "访问密码错误"})
		return
	}
	s.clearLoginFails(ip)

	tok := s.expectedToken()
	http.SetCookie(w, &http.Cookie{
		Name:     "bsc_bot_session",
		Value:    tok,
		Path:     "/",
		HttpOnly: true,
		MaxAge:   86400 * 30,
		SameSite: http.SameSiteLaxMode,
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAuthCheck(w http.ResponseWriter, r *http.Request) {
	s.cfgMu.RLock()
	requiresPassword := s.cfg.Web.AuthPassword != ""
	s.cfgMu.RUnlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"authorized":        s.isAuthorized(r),
		"requires_password": requiresPassword,
	})
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	s.telemetryMu.RLock()
	bn := s.headBlock
	ws := s.walletStat
	bnbUSDT := s.bnbPriceUSDT
	s.telemetryMu.RUnlock()

	s.cfgMu.RLock()
	flapEnabled := s.cfg.Flap.Enabled
	flapEarly := s.cfg.Flap.EarlyMomentum.Enabled
	flapGrad := s.cfg.Flap.GraduationSnipe.Enabled
	fmEnabled := s.cfg.FourMeme.Enabled
	fmEarly := s.cfg.FourMeme.EarlyMomentum.Enabled
	fmGrad := s.cfg.FourMeme.GraduationSnipe.Enabled
	hotEnabled := s.cfg.HotChase.Enabled
	hotInner := s.cfg.HotChase.InnerLeader.Enabled
	hotOuter := s.cfg.HotChase.OuterTrend.Enabled
	pcsEnabled := s.cfg.Pancake.Enabled
	buyAmt := s.cfg.Execution.BuyAmountBNB
	s.cfgMu.RUnlock()

	sigTotal, sigPassed, sigRejected := s.hub.SignalStats()
	snap := s.posMgr.Snapshot(60)
	var poolSnap rpcpool.PoolSnapshot
	if s.rpcPool != nil {
		poolSnap = s.rpcPool.Snapshot()
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"engine_paused":   s.paused.Load(),
		"uptime_seconds":  int64(time.Since(s.startedAt).Seconds()),
		"head_block":      bn,
		"bnb_price_usdt":  bnbUSDT,
		"wallet":          ws,
		"tx_guard":        s.executor.GuardStatus(),
		"rpc_pool":        poolSnap,
		"default_buy_bnb": buyAmt,
		"monitors": map[string]bool{
			"flap":           flapEnabled,
			"flap_early":     flapEarly,
			"flap_grad":      flapGrad,
			"fourmeme":       fmEnabled,
			"fourmeme_early": fmEarly,
			"fourmeme_grad":  fmGrad,
			"hot_chase":      hotEnabled,
			"hot_inner":      hotInner,
			"hot_outer":      hotOuter,
			"pancake":        pcsEnabled,
		},
		"signal_stats": map[string]int{
			"total":    sigTotal,
			"passed":   sigPassed,
			"rejected": sigRejected,
		},
		"portfolio":      snap,
		"recent_signals": s.hub.RecentSignals(80),
	})
}

func (s *Server) handleEngineToggle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	var req struct {
		Paused bool `json:"paused"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	s.paused.Store(req.Paused)
	if req.Paused {
		log.Println("[WebUI] Auto-buy sniping PAUSED by operator (TP/SL monitoring remains active)")
	} else {
		log.Println("[WebUI] Auto-buy sniping RESUMED by operator")
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "engine_paused": req.Paused})
}

func (s *Server) resolveManualSignal(ctx context.Context, token common.Address, platformPref string) (*types.TokenSignal, *types.RiskReport, error) {
	sym, name := s.pancakeEval.FetchSymbolName(ctx, token)
	pref := strings.ToUpper(strings.TrimSpace(platformPref))

	// 1. Check Flap.sh Bonding Curve first if AUTO or FLAP
	if pref == "" || pref == "AUTO" || pref == "FLAP" {
		if st, err := s.flapEval.QueryTokenStateV8(ctx, token); err == nil && st.Status == 1 {
			sig := &types.TokenSignal{
				ID:             fmt.Sprintf("manual-flap-%d", time.Now().UnixMilli()),
				Platform:       types.PlatformFlap,
				Strategy:       types.StrategyFlapEarlyMomentum,
				Token:          token,
				Name:           name,
				Symbol:         sym,
				FlapProgress:   st.Progress,
				FlapReserveBNB: chainabi.WeiToBNB(st.Reserve),
				DetectedAt:     time.Now(),
			}
			rep := s.flapEval.Evaluate(ctx, sig)
			return sig, rep, nil
		} else if pref == "FLAP" {
			return nil, nil, fmt.Errorf("该代币当前不在 Flap 内盘交易阶段 (可能已毕业至外盘，请选 AUTO)")
		}
	}

	// 1B. Check Four.meme Bonding Curve if AUTO or FOURMEME
	if (pref == "" || pref == "AUTO" || pref == "FOURMEME") && s.fourMemeEval != nil {
		if info, err := s.fourMemeEval.QueryTokenInfo(ctx, token); err == nil && info != nil && info.Version == 2 && info.TokenManager == chainabi.FourMemeManager2Addr && !info.LiquidityAdded {
			sig := &types.TokenSignal{
				ID:             fmt.Sprintf("manual-fm-%d", time.Now().UnixMilli()),
				Platform:       types.PlatformFourMeme,
				Strategy:       types.StrategyFourMemeEarlyMomentum,
				Token:          token,
				Name:           name,
				Symbol:         sym,
				FlapProgress:   info.Progress(),
				FlapReserveBNB: chainabi.WeiToBNB(info.Funds),
				DetectedAt:     time.Now(),
			}
			rep := s.fourMemeEval.Evaluate(ctx, sig)
			return sig, rep, nil
		} else if pref == "FOURMEME" {
			return nil, nil, fmt.Errorf("该代币当前不在 Four.meme 内盘交易阶段 (可能已毕业至外盘，请选 AUTO)")
		}
	}

	// 2. Resolve PancakeSwap V2 or V3 Pool
	plat, pool, fee, _ := s.pancakeEval.FindBestPancakePool(ctx, token)
	if pref == "PANCAKE_V2" {
		plat = types.PlatformPancakeV2
	} else if pref == "PANCAKE_V3" {
		plat = types.PlatformPancakeV3
		if fee == 0 {
			fee = 2500
		}
	}
	isFlapGrad := s.flapEval.IsVerifiedFlapGraduated(ctx, token, pool)

	sig := &types.TokenSignal{
		ID:              fmt.Sprintf("manual-pcs-%d", time.Now().UnixMilli()),
		Platform:        plat,
		Strategy:        types.StrategyPancakeNewPool,
		Token:           token,
		Pool:            pool,
		V3Fee:           fee,
		Name:            name,
		Symbol:          sym,
		IsFlapGraduated: isFlapGrad,
		DetectedAt:      time.Now(),
	}
	rep := s.pancakeEval.Evaluate(ctx, sig)
	return sig, rep, nil
}

func (s *Server) handleInspectToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	var req struct {
		Token    string `json:"token"`
		Platform string `json:"platform"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	addrStr := strings.TrimSpace(req.Token)
	if !common.IsHexAddress(addrStr) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请输入合法的 0x 代币合约地址"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()

	sig, rep, err := s.resolveManualSignal(ctx, common.HexToAddress(addrStr), req.Platform)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	s.cfgMu.RLock()
	buyBNB := s.cfg.Execution.BuyAmountBNB
	s.cfgMu.RUnlock()

	var quotedTokens float64
	if qOut, err := s.executor.QuoteBuyTokens(ctx, sig.Platform, sig.Token, sig.V3Fee, chainabi.BNBToWei(buyBNB)); err == nil {
		quotedTokens = chainabi.WeiToBNB(qOut)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"signal":        sig,
		"report":        rep,
		"buy_bnb":       buyBNB,
		"quoted_tokens": quotedTokens,
	})
}

func (s *Server) handleManualBuy(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	var req struct {
		Token         string  `json:"token"`
		Platform      string  `json:"platform"`
		AmountBNB     float64 `json:"amount_bnb"`
		ForceOverride bool    `json:"force_override"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	addrStr := strings.TrimSpace(req.Token)
	if !common.IsHexAddress(addrStr) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "无效的合约地址"})
		return
	}
	if req.AmountBNB < 0 || req.AmountBNB > 10.0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "手动买入金额必须在 0~10 BNB 之间"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()

	sig, rep, err := s.resolveManualSignal(ctx, common.HexToAddress(addrStr), req.Platform)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if (sig.Platform == types.PlatformPancakeV2 || sig.Platform == types.PlatformPancakeV3) && sig.Pool == chainabi.ZeroAddr {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "未找到有效的 PancakeSwap WBNB 流动性池"})
		return
	}

	if (!rep.CanBuy || !rep.CanSell) && !req.ForceOverride {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error":  fmt.Sprintf("风控拦截：检测到疑似貔貅或无法卖出 (%s)，已阻止买入！", rep.RejectReason),
			"report": rep,
		})
		return
	}

	releaseSlot, canOpen, skipReason := s.posMgr.TryReserveOpen(sig.Token, sig.Symbol)
	if !canOpen {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": fmt.Sprintf("仓位风控拦截: %s", skipReason)})
		return
	}

	buyRes, err := s.executor.ExecuteBuyCustom(ctx, sig, rep, req.AmountBNB)
	if err != nil {
		var te *trader.ReceiptTimeoutError
		if errors.As(err, &te) {
			if sig.Platform == types.PlatformFlap && s.flapMon != nil {
				s.flapMon.MarkTokenDone(sig.Token)
			} else if sig.Platform == types.PlatformFourMeme && s.fourMemeMon != nil {
				s.fourMemeMon.MarkTokenDone(sig.Token)
			}
			rep.RejectReason = fmt.Sprintf("BUY_RECEIPT_PENDING(%s)", te.TxHash)
			s.hub.PushSignalFeed(sig, rep, "PENDING")
			s.posMgr.ReconcilePendingBuy(
				sig, rep, te, releaseSlot,
				func(_ *types.Position) {
					repCopy := *rep
					repCopy.RejectReason = ""
					s.hub.PushSignalFeed(sig, &repCopy, "BOUGHT")
				},
				func(reason string) {
					repCopy := *rep
					repCopy.RejectReason = reason
					s.hub.PushSignalFeed(sig, &repCopy, "EXEC_ERR")
				},
			)
			writeJSON(w, http.StatusAccepted, map[string]any{
				"ok":      true,
				"pending": true,
				"tx_hash": te.TxHash,
				"message": fmt.Sprintf("交易已广播待确认 (%s)，后台正在自动对账入账，请勿重复点击买入！", te.TxHash),
			})
			return
		}
		releaseSlot()
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": fmt.Sprintf("买入执行失败: %v", err)})
		return
	}

	pos := s.posMgr.RegisterBuy(sig, rep, buyRes, s.executor.IsDryRun())
	releaseSlot()
	s.hub.PushSignalFeed(sig, rep, "BOUGHT")

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"position": pos,
		"report":   rep,
	})
}

func (s *Server) handleManualSell(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	var req struct {
		PositionID string  `json:"position_id"`
		Ratio      float64 `json:"ratio"`
		Emergency  bool    `json:"emergency"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()

	res, err := s.posMgr.ManualSell(ctx, req.PositionID, req.Ratio, req.Emergency)
	if err != nil {
		var te *trader.ReceiptTimeoutError
		if errors.As(err, &te) {
			writeJSON(w, http.StatusAccepted, map[string]any{
				"ok":      true,
				"pending": true,
				"tx_hash": te.TxHash,
				"message": fmt.Sprintf("卖单已广播待确认 (%s)，后台正在自动对账，请勿重复卖出！", te.TxHash),
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"bnb_received": res.BNBReceived,
		"tx_hash":      res.TxHash,
	})
}

func (s *Server) handleGuardReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	var req struct {
		ResetDailyGas bool `json:"reset_daily_gas"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	s.executor.ResetGuard(req.ResetDailyGas)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"tx_guard": s.executor.GuardStatus(),
	})
}

func (s *Server) handleResetDryRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	if err := s.posMgr.ResetDryRunData(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.cfgMu.RLock()
		masked := s.cfg.MaskedCopy()
		s.cfgMu.RUnlock()
		writeJSON(w, http.StatusOK, masked)

	case http.MethodPost:
		var incoming config.Config
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": fmt.Sprintf("JSON 解析错误: %v", err)})
			return
		}

		s.cfgMu.Lock()
		if incoming.Execution.PrivateKey == "********" || incoming.Execution.PrivateKey == "" {
			incoming.Execution.PrivateKey = s.cfg.Execution.PrivateKey
		}
		if incoming.Web.AuthPassword == "********" || incoming.Web.AuthPassword == "" {
			incoming.Web.AuthPassword = s.cfg.Web.AuthPassword
		}
		if incoming.Telegram.BotToken == "********" || incoming.Telegram.BotToken == "" {
			incoming.Telegram.BotToken = s.cfg.Telegram.BotToken
		}
		if incoming.Network.ChainID == 0 {
			incoming.Network.ChainID = s.cfg.Network.ChainID
		}
		if s.executor.ChainID() > 0 && incoming.Network.ChainID != s.executor.ChainID() {
			s.cfgMu.Unlock()
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "修改 chain_id 需要重启服务"})
			return
		}
		incoming.Web.Enabled = s.cfg.Web.Enabled
		if incoming.Web.ListenAddr == "" {
			incoming.Web.ListenAddr = s.cfg.Web.ListenAddr
		}

		if err := incoming.Validate(); err != nil {
			s.cfgMu.Unlock()
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		if err := s.executor.UpdateConfig(incoming.Execution); err != nil {
			s.cfgMu.Unlock()
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}

		if s.rpcPool != nil {
			s.rpcPool.UpdateEndpoints(incoming.Network.EffectiveHTTPRPCs(rpcpool.DefaultBSCHTTPRPCs))
		}
		s.flapEval.UpdateConfig(incoming.Flap)
		if s.fourMemeEval != nil {
			s.fourMemeEval.UpdateConfig(incoming.FourMeme)
		}
		s.pancakeEval.UpdateConfig(incoming.Pancake.Risk)
		s.flapMon.UpdateConfig(incoming.Flap)
		s.flapMon.UpdateHotConfig(incoming.HotChase)
		if s.fourMemeMon != nil {
			s.fourMemeMon.UpdateConfig(incoming.FourMeme)
			s.fourMemeMon.UpdateHotConfig(incoming.HotChase)
		}
		if s.hotMon != nil {
			s.hotMon.UpdateConfig(incoming.HotChase)
		}
		s.pancakeMon.UpdateConfig(incoming.Pancake)
		s.posMgr.UpdateConfig(incoming.Position)
		s.posMgr.UpdateHotExitConfig(incoming.HotChase.Exit)
		s.notifier.UpdateConfig(incoming.Telegram)

		*s.cfg = incoming
		saveErr := config.Save(s.cfgPath, s.cfg)
		s.cfgMu.Unlock()

		if saveErr != nil {
			log.Printf("[WARN] Hot-reloaded config in memory, but disk save failed: %v", saveErr)
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "warning": fmt.Sprintf("内存已生效，但写入 config.yaml 失败: %v", saveErr)})
			return
		}
		log.Println("[WebUI] Configuration hot-reloaded & saved to config.yaml")
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
	}
}

func (s *Server) handleJournal(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	day := strings.TrimSpace(q.Get("day"))
	if day != "" {
		if _, err := time.Parse("2006-01-02", day); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "day 格式应为 YYYY-MM-DD"})
			return
		}
	}
	writeJSON(w, http.StatusOK, journal.Report(day, 300, strings.TrimSpace(q.Get("stage"))))
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"logs": s.hub.RecentLogs(200),
	})
}

func (s *Server) handleClearLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.hub.ClearLogs()
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleLogStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := s.hub.SubscribeLogs()
	defer s.hub.UnsubscribeLogs(ch)

	for _, ln := range s.hub.RecentLogs(80) {
		b, _ := json.Marshal(ln)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
	}
	flusher.Flush()

	keepAlive := time.NewTicker(15 * time.Second)
	defer keepAlive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepAlive.C:
			_, _ = fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		case ln, ok := <-ch:
			if !ok {
				return
			}
			b, _ := json.Marshal(ln)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
			flusher.Flush()
		}
	}
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
}
