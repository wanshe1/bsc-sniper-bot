// Package journal persists every rejected / skipped signal (and its 10-minute follow-up outcome)
// to daily JSONL files so filters can be reviewed after the in-memory log ring has rolled over.
package journal

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var cst = time.FixedZone("UTC+8", 8*3600)

// Stage of the pipeline that dropped the signal.
const (
	StageAntiBundle = "ANTI_BUNDLE" // FlapMonitor launch-block / same-block sybil detection
	StageFlapFilter = "FLAP_FILTER" // FlapMonitor whale-concentration / order-flow quality checks
	StageRisk       = "RISK_REJECT" // Flap/Pancake evaluator rejection
	StageSkip       = "SKIP"        // passed risk but no slot / cooldown / paused / exec error
	StageNearMiss   = "NEAR_MISS"   // in progress window but failed exactly one base momentum gate (not a buy candidate)
	StageHotFilter  = "HOT_FILTER"  // hot-chase (Plan A/B) filter rejection
)

type Entry struct {
	Kind     string    `json:"kind"` // "entry"
	ID       string    `json:"id"`
	Time     time.Time `json:"time"`
	Token    string    `json:"token"`
	Symbol   string    `json:"symbol"`
	Platform string    `json:"platform"`
	Strategy string    `json:"strategy,omitempty"`
	Stage    string    `json:"stage"`
	Code     string    `json:"code"`
	Detail   string    `json:"detail"`
	Progress float64   `json:"progress,omitempty"`
	LiqBNB   float64   `json:"liq_bnb,omitempty"`
}

type Outcome struct {
	Kind          string    `json:"kind"` // "outcome"
	Ref           string    `json:"ref"`
	Time          time.Time `json:"time"`
	AfterMinutes  float64   `json:"after_minutes"`
	SkipProgress  float64   `json:"skip_progress"`
	PeakProgress  float64   `json:"peak_progress"`
	FinalProgress float64   `json:"final_progress"`
	Graduated     bool      `json:"graduated"`
}

// Verdict thresholds (progress is 0..1 of the Flap bonding curve).
const (
	MissedPumpDelta  = 0.15 // peak progress rose >= +15pt after skip
	AvoidedDumpDelta = 0.05 // final progress fell >= 5pt below skip level
)

func (o Outcome) Verdict() string {
	switch {
	case o.Graduated || o.PeakProgress-o.SkipProgress >= MissedPumpDelta:
		return "MISSED_PUMP"
	case o.FinalProgress <= o.SkipProgress-AvoidedDumpDelta:
		return "AVOIDED_DUMP"
	default:
		return "FLAT"
	}
}

type Journal struct {
	dir string
	mu  sync.Mutex
	day string
	f   *os.File
	seq atomic.Uint64
}

var global atomic.Pointer[Journal]

// Init opens <dataDir>/journal for daily JSONL files. Safe to skip: Record is a no-op until Init succeeds.
func Init(dataDir string) error {
	dir := filepath.Join(dataDir, "journal")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	pruneOldFiles(dir, 30)
	global.Store(&Journal{dir: dir})
	return nil
}

func pruneOldFiles(dir string, keepDays int) {
	cutoff := time.Now().In(cst).AddDate(0, 0, -keepDays).Format("2006-01-02")
	ents, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range ents {
		n := e.Name()
		if !strings.HasSuffix(n, ".jsonl") {
			continue
		}
		day := strings.TrimSuffix(n, ".jsonl")
		if len(day) == 10 && day < cutoff {
			_ = os.Remove(filepath.Join(dir, n))
		}
	}
}

func Day(t time.Time) string { return t.In(cst).Format("2006-01-02") }

// Close flushes and closes the current day file (called on shutdown / tests).
func Close() {
	j := global.Load()
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f != nil {
		_ = j.f.Close()
		j.f = nil
	}
}

func (j *Journal) write(v any, t time.Time) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	d := Day(t)
	if j.f == nil || j.day != d {
		if j.f != nil {
			_ = j.f.Close()
		}
		f, err := os.OpenFile(filepath.Join(j.dir, d+".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			j.f = nil
			return
		}
		j.f, j.day = f, d
	}
	if _, err := j.f.Write(append(b, '\n')); err != nil {
		log.Printf("[WARN] Journal write failed (%s): %v", d, err)
	}
}

// Record persists a dropped signal and returns its ID (used to attach a later Outcome). Returns "" if journal disabled.
func Record(e Entry) string {
	j := global.Load()
	if j == nil {
		return ""
	}
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	e.Kind = "entry"
	if e.ID == "" {
		tok := e.Token
		if len(tok) > 10 {
			tok = tok[:10]
		}
		e.ID = fmt.Sprintf("%s-%d-%d", tok, e.Time.UnixMilli(), j.seq.Add(1))
	}
	if e.Code == "" {
		e.Code = CodeOf(e.Detail)
	}
	j.write(e, e.Time)
	return e.ID
}

// RecordOutcome persists the follow-up of a previously recorded entry. Outcomes are written to the file of the
// entry's day so daily aggregation joins correctly.
func RecordOutcome(o Outcome, entryTime time.Time) {
	j := global.Load()
	if j == nil || o.Ref == "" {
		return
	}
	o.Kind = "outcome"
	if o.Time.IsZero() {
		o.Time = time.Now()
	}
	if Day(entryTime) == Day(o.Time) {
		j.write(o, o.Time)
		return
	}
	// Crossed midnight: append directly to the entry's day file.
	b, err := json.Marshal(o)
	if err != nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	f, err := os.OpenFile(filepath.Join(j.dir, Day(entryTime)+".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	_, _ = f.Write(append(b, '\n'))
	_ = f.Close()
}

// CodeOf extracts the leading reason code: "LOW_LIQUIDITY(6.17 < 8)" -> "LOW_LIQUIDITY".
func CodeOf(reason string) string {
	r := strings.TrimSpace(reason)
	if i := strings.IndexAny(r, "(: "); i > 0 {
		r = r[:i]
	}
	if r == "" {
		return "UNKNOWN"
	}
	return r
}

// ---------- Aggregation (read side) ----------

type CodeStat struct {
	Stage        string  `json:"stage"`
	Code         string  `json:"code"`
	Count        int     `json:"count"`   // trigger count (same token may repeat)
	Tokens       int     `json:"tokens"`  // unique tokens
	Tracked      int     `json:"tracked"` // unique tokens with a 10-minute outcome (below counts are token-level)
	MissedPump   int     `json:"missed_pump"`
	AvoidedDump  int     `json:"avoided_dump"`
	Flat         int     `json:"flat"`
	Graduated    int     `json:"graduated"`
	AvgPeakDelta float64 `json:"avg_peak_delta"` // avg (peak - skip) progress points
}

type Row struct {
	Entry
	Outcome *Outcome `json:"outcome,omitempty"`
	Verdict string   `json:"verdict,omitempty"`
}

type DayReport struct {
	Day       string     `json:"day"`
	Total     int        `json:"total"`
	Stats     []CodeStat `json:"stats"`
	Recent    []Row      `json:"recent"`
	Days      []string   `json:"days"`
	Available bool       `json:"available"`
}

// Report aggregates one day file. day="" means today (UTC+8). onlyStage filters recent rows ("" = all).
func Report(day string, recentLimit int, onlyStage string) DayReport {
	j := global.Load()
	if day == "" {
		day = Day(time.Now())
	}
	rep := DayReport{Day: day}
	if j == nil {
		return rep
	}
	rep.Available = true
	rep.Days = listDays(j.dir)

	j.mu.Lock() // hold lock only while copying file bytes so writers aren't stalled during JSON parsing
	rawBytes, err := os.ReadFile(filepath.Join(j.dir, day+".jsonl"))
	j.mu.Unlock()
	if err != nil {
		return rep
	}
	entries := make([]Entry, 0, 2048)
	outcomes := make(map[string]Outcome)
	sc := bufio.NewScanner(bytes.NewReader(rawBytes))
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		var probe struct {
			Kind string `json:"kind"`
		}
		if json.Unmarshal(line, &probe) != nil {
			continue
		}
		switch probe.Kind {
		case "entry":
			var e Entry
			if json.Unmarshal(line, &e) == nil {
				entries = append(entries, e)
			}
		case "outcome":
			var o Outcome
			if json.Unmarshal(line, &o) == nil {
				outcomes[o.Ref] = o
			}
		}
	}

	rep.Total = len(entries)
	// Outcome stats are token-level: the same token may be re-checked up to 4 times, so per (stage,code)
	// only the FIRST tracked entry of each token counts toward missed/avoided/flat.
	type acc struct {
		CodeStat
		sumDelta float64
		tokens   map[string]bool
		tracked  map[string]bool
	}
	byKey := make(map[string]*acc)
	for _, e := range entries {
		k := e.Stage + "|" + e.Code
		a := byKey[k]
		if a == nil {
			a = &acc{CodeStat: CodeStat{Stage: e.Stage, Code: e.Code}, tokens: map[string]bool{}, tracked: map[string]bool{}}
			byKey[k] = a
		}
		a.Count++
		tok := strings.ToLower(e.Token)
		a.tokens[tok] = true
		o, ok := outcomes[e.ID]
		if !ok || a.tracked[tok] {
			continue
		}
		a.tracked[tok] = true
		a.Tracked++
		a.sumDelta += o.PeakProgress - o.SkipProgress
		if o.Graduated {
			a.Graduated++
		}
		switch o.Verdict() {
		case "MISSED_PUMP":
			a.MissedPump++
		case "AVOIDED_DUMP":
			a.AvoidedDump++
		default:
			a.Flat++
		}
	}
	for _, a := range byKey {
		a.Tokens = len(a.tokens)
		if a.Tracked > 0 {
			a.AvgPeakDelta = a.sumDelta / float64(a.Tracked)
		}
		rep.Stats = append(rep.Stats, a.CodeStat)
	}
	sort.Slice(rep.Stats, func(i, k int) bool { return rep.Stats[i].Tokens > rep.Stats[k].Tokens })

	if recentLimit <= 0 {
		recentLimit = 200
	}
	for i := len(entries) - 1; i >= 0 && len(rep.Recent) < recentLimit; i-- {
		e := entries[i]
		if onlyStage != "" && e.Stage != onlyStage {
			continue
		}
		row := Row{Entry: e}
		if o, ok := outcomes[e.ID]; ok {
			oc := o
			row.Outcome = &oc
			row.Verdict = o.Verdict()
		}
		rep.Recent = append(rep.Recent, row)
	}
	return rep
}

func listDays(dir string) []string {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var days []string
	for _, e := range ents {
		n := e.Name()
		if strings.HasSuffix(n, ".jsonl") {
			days = append(days, strings.TrimSuffix(n, ".jsonl"))
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(days)))
	if len(days) > 14 {
		days = days[:14]
	}
	return days
}
