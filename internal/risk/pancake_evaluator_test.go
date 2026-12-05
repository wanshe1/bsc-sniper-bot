package risk

import "testing"

func TestEffectiveTaxCaps(t *testing.T) {
	// Default PANCAKE_NEW_POOL (no override): keeps 500/500 bps
	if b, s := effectiveTaxCaps(500, 500, 0); b != 500 || s != 500 {
		t.Fatalf("got %d/%d, want 500/500", b, s)
	}
	// BSC_HOT_TRENDING (100 bps override): tightens to 100/100 -> rejects 雪球2027 (299 bps)
	if b, s := effectiveTaxCaps(500, 500, 100); b != 100 || s != 100 {
		t.Fatalf("got %d/%d, want 100/100", b, s)
	}
	// Never loosens a stricter base config
	if b, s := effectiveTaxCaps(50, 80, 100); b != 50 || s != 80 {
		t.Fatalf("got %d/%d, want 50/80", b, s)
	}
}
