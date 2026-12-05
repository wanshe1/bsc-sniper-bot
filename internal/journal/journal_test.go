package journal

import (
	"testing"
	"time"
)

func TestRecordAndReport(t *testing.T) {
	if err := Init(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(Close)
	now := time.Now()
	id1 := Record(Entry{Token: "0xaaaa", Symbol: "A", Platform: "FLAP", Stage: StageFlapFilter, Detail: "WHALE_CONCENTRATION(top1 40%)", Progress: 0.25})
	id2 := Record(Entry{Token: "0xbbbb", Symbol: "B", Platform: "FLAP", Stage: StageFlapFilter, Detail: "WHALE_CONCENTRATION(top3 60%)", Progress: 0.30})
	Record(Entry{Token: "0xcccc", Symbol: "C", Platform: "PANCAKE_V2", Stage: StageRisk, Detail: "LOW_LIQUIDITY(6 < 8)"})
	RecordOutcome(Outcome{Ref: id1, SkipProgress: 0.25, PeakProgress: 0.55, FinalProgress: 0.5}, now)
	RecordOutcome(Outcome{Ref: id2, SkipProgress: 0.30, PeakProgress: 0.31, FinalProgress: 0.10}, now)

	rep := Report("", 10, "")
	if rep.Total != 3 || len(rep.Recent) != 3 {
		t.Fatalf("total=%d recent=%d", rep.Total, len(rep.Recent))
	}
	var wc *CodeStat
	for i := range rep.Stats {
		if rep.Stats[i].Code == "WHALE_CONCENTRATION" {
			wc = &rep.Stats[i]
		}
	}
	if wc == nil || wc.Count != 2 || wc.Tracked != 2 || wc.MissedPump != 1 || wc.AvoidedDump != 1 {
		t.Fatalf("bad stat: %+v", wc)
	}
	if rep.Recent[0].Code != "LOW_LIQUIDITY" {
		t.Fatalf("recent order wrong: %+v", rep.Recent[0])
	}

	// Same token re-checked: counts as 2 triggers but 1 token, outcome counted once.
	id3 := Record(Entry{Token: "0xdddd", Platform: "FLAP", Stage: StageFlapFilter, Detail: "BIG_RECENT_SELL(1.2)", Progress: 0.2})
	id4 := Record(Entry{Token: "0xDDDD", Platform: "FLAP", Stage: StageFlapFilter, Detail: "BIG_RECENT_SELL(1.5)", Progress: 0.21})
	RecordOutcome(Outcome{Ref: id3, SkipProgress: 0.2, PeakProgress: 0.5, FinalProgress: 0.5}, now)
	RecordOutcome(Outcome{Ref: id4, SkipProgress: 0.21, PeakProgress: 0.5, FinalProgress: 0.5}, now)
	rep = Report("", 10, "")
	for _, s := range rep.Stats {
		if s.Code == "BIG_RECENT_SELL" && (s.Count != 2 || s.Tokens != 1 || s.Tracked != 1 || s.MissedPump != 1) {
			t.Fatalf("dedupe failed: %+v", s)
		}
	}
}
