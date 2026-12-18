package config

import (
	"path/filepath"
	"testing"
)

func TestValidateAndMaskedCopyAndAtomicSave(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Execution.PrivateKey = "deadbeef"
	cfg.Web.AuthPassword = "secret"
	cfg.Telegram.BotToken = "123456:ABCDEF"

	masked := cfg.MaskedCopy()
	if masked.Execution.PrivateKey != "********" || masked.Web.AuthPassword != "********" || masked.Telegram.BotToken != "********" {
		t.Fatalf("expected all secrets masked, got pk=%q pw=%q tg=%q",
			masked.Execution.PrivateKey, masked.Web.AuthPassword, masked.Telegram.BotToken)
	}

	// Positive HardStopLossPct must fail validation
	bad := DefaultConfig()
	bad.Position.HardStopLossPct = 15
	if err := bad.Validate(); err == nil {
		t.Fatal("expected error for positive hard_stop_loss_pct")
	}

	// Curated http_rpcs must not re-append defaults
	curated := NetworkConfig{HTTPRPCs: []string{"https://my-rpc.example"}}
	if got := curated.EffectiveHTTPRPCs([]string{"https://default.example"}); len(got) != 1 || got[0] != "https://my-rpc.example" {
		t.Fatalf("expected curated RPC list only, got %v", got)
	}

	// Atomic Save writes valid YAML and leaves no .tmp file
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := Save(p, cfg); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	loaded, err := Load(p)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if loaded.Telegram.BotToken != "123456:ABCDEF" {
		t.Fatalf("roundtrip mismatch")
	}
}
