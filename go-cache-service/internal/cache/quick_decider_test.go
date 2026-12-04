package cache

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/shayanHadad/cachepilot/internal/features"
	"github.com/shayanHadad/cachepilot/internal/logger"
	"github.com/shayanHadad/cachepilot/internal/types"
)

// countingDecider admits every key and counts how often it was asked.
type countingDecider struct{ calls int }

func (d *countingDecider) Decide(_ context.Context, _ string, _ Features) (types.CacheDecision, error) {
	d.calls++
	return types.CacheDecision{Admit: true, TTL: 0, Source: "counted"}, nil
}

// TestGateQuickMatchesDecide checks that DecideQuick answers exactly the
// keys below the gate, and that its answer equals what Decide returns.
func TestGateQuickMatchesDecide(t *testing.T) {
	next := &countingDecider{}
	gate := NewGatedDecider(next, 5)

	for freq := 0; freq <= 10; freq++ {
		f := Features{Frequency1Min: freq}
		quick, done := gate.DecideQuick(f)
		if done != (freq < 5) {
			t.Fatalf("freq %d: done = %v, want %v", freq, done, freq < 5)
		}
		if !done {
			continue
		}
		full, err := gate.Decide(context.Background(), "k", f)
		if err != nil || full != quick {
			t.Fatalf("freq %d: Decide = %+v, %v; DecideQuick = %+v", freq, full, err, quick)
		}
	}
	if next.calls != 0 {
		t.Fatalf("wrapped decider was called %d times for rejected keys, want 0", next.calls)
	}
}

// TestRuleQuickMatchesDecide checks the rule answers in-process and gives
// the same decision from both methods.
func TestRuleQuickMatchesDecide(t *testing.T) {
	rule := NewRuleDecider(6)
	q, ok := rule.(quickDecider)
	if !ok {
		t.Fatal("rule decider does not implement quickDecider")
	}

	for freq := 0; freq <= 10; freq++ {
		f := Features{Frequency1Min: freq}
		quick, done := q.DecideQuick(f)
		if !done {
			t.Fatalf("freq %d: rule did not answer in-process", freq)
		}
		if quick.Admit != (freq >= 6) || quick.Source != "rule" {
			t.Fatalf("freq %d: got %+v", freq, quick)
		}
		full, err := rule.Decide(context.Background(), "k", f)
		if err != nil || full != quick {
			t.Fatalf("freq %d: Decide = %+v, %v; DecideQuick = %+v", freq, full, err, quick)
		}
	}
}

// TestManagerGateRejectsWithoutCallingModel runs six requests for one key
// through a Manager with a gate of 5: the first five (prior frequency 0 to
// 4) are rejected by the gate, the sixth (prior frequency 5) reaches the
// wrapped decider and is admitted.
func TestManagerGateRejectsWithoutCallingModel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service.jsonl")
	lg, err := logger.NewLogger(path, 100)
	if err != nil {
		t.Fatalf("creating logger: %v", err)
	}

	tr := features.NewTracker(time.Minute)
	defer tr.Stop()

	next := &countingDecider{}
	m, err := NewManager(NewLRU(10), fakePosts{}, lg, "ml",
		NewGatedDecider(next, 5), tr, 50*time.Millisecond, time.Minute)
	if err != nil {
		t.Fatalf("creating manager: %v", err)
	}

	ctx := context.Background()
	for i := 0; i < 6; i++ {
		if _, err := m.Get(ctx, "post1"); err != nil {
			t.Fatalf("get %d: %v", i+1, err)
		}
	}
	m.Close()
	if err := lg.Close(); err != nil {
		t.Fatalf("closing logger: %v", err)
	}

	if next.calls != 1 {
		t.Fatalf("wrapped decider called %d times, want 1", next.calls)
	}

	lines := readLogLines(t, path)
	if len(lines) != 6 {
		t.Fatalf("got %d log lines, want 6", len(lines))
	}
	for i := 0; i < 5; i++ {
		if lines[i]["source"] != GateSource {
			t.Errorf("request %d: source = %v, want %s", i+1, lines[i]["source"], GateSource)
		}
	}
	if lines[5]["source"] != "counted" {
		t.Errorf("request 6: source = %v, want counted", lines[5]["source"])
	}
}
