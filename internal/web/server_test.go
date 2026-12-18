package web

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"bsc-sniper-bot/internal/config"
	"bsc-sniper-bot/internal/monitor"
	"bsc-sniper-bot/internal/notify"
	"bsc-sniper-bot/internal/position"
	"bsc-sniper-bot/internal/risk"
	"bsc-sniper-bot/internal/trader"
)

func TestHandleConfigAndLoginRateLimit(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Execution.DryRun = true
	cfg.Execution.PrivateKey = ""
	cfg.Web.AuthPassword = "top-secret-password"
	cfg.Telegram.BotToken = "123:SECRET_TOKEN"
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")

	ex, err := trader.NewExecutor(nil, nil, nil, cfg.Execution, 56)
	if err != nil {
		t.Fatalf("NewExecutor: %v", err)
	}
	pm, err := position.NewManager(cfg.Position, t.TempDir(), ex, nil, nil, nil, notify.New(cfg.Telegram), nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	flapEval := risk.NewFlapEvaluator(nil, cfg.Flap, "")
	flapMon := monitor.NewFlapMonitor(nil, nil, 1200, cfg.Flap, flapEval, monitor.NewGraduatedRegistry(), nil, nil)
	pcsMon := monitor.NewPancakeMonitor(nil, nil, 1200, cfg.Pancake, flapEval, monitor.NewGraduatedRegistry(), nil)
	s := NewServer(cfgPath, cfg, nil, nil, nil, nil,
		flapEval,
		risk.NewFourMemeEvaluator(nil, cfg.FourMeme),
		risk.NewPancakeEvaluator(nil, nil, cfg.Pancake.Risk),
		flapMon, nil, nil, pcsMon, ex, pm, notify.New(cfg.Telegram))

	// Empty auth_password & bot_token in POST /api/config must keep existing secrets intact.
	payload := cfg.MaskedCopy()
	payload.Web.AuthPassword = ""
	payload.Telegram.BotToken = ""
	body, _ := json.Marshal(payload)
	cfgReq := httptest.NewRequest(http.MethodPost, "/api/config", bytes.NewReader(body))
	cfgW := httptest.NewRecorder()
	s.handleConfig(cfgW, cfgReq)
	if cfgW.Code != http.StatusOK {
		t.Fatalf("handleConfig expected 200, got %d: %s", cfgW.Code, cfgW.Body.String())
	}
	if s.cfg.Web.AuthPassword != "top-secret-password" || s.cfg.Telegram.BotToken != "123:SECRET_TOKEN" {
		t.Fatalf("secrets were wiped on empty POST: pw=%q tg=%q", s.cfg.Web.AuthPassword, s.cfg.Telegram.BotToken)
	}

	// Test login rate limit block (5 fails -> 429)
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewBufferString(`{"password":"wrong"}`))
		req.RemoteAddr = "1.2.3.4:12345"
		w := httptest.NewRecorder()
		s.handleLogin(w, req)
		if w.Code != http.StatusForbidden {
			t.Fatalf("attempt %d expected 403, got %d", i+1, w.Code)
		}
	}
	req := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewBufferString(`{"password":"top-secret-password"}`))
	req.RemoteAddr = "1.2.3.4:12345"
	w := httptest.NewRecorder()
	s.handleLogin(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("6th attempt expected 429 lockout, got %d", w.Code)
	}
	// Correct login from another IP succeeds
	req2 := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewBufferString(`{"password":"top-secret-password"}`))
	req2.RemoteAddr = "5.6.7.8:12345"
	w2 := httptest.NewRecorder()
	s.handleLogin(w2, req2)
	if w2.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid password, got %d", w2.Code)
	}
}
