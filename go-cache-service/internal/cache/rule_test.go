package cache

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/shayanHadad/cachepilot/internal/features"
	"github.com/shayanHadad/cachepilot/internal/logger"
)

// TestRuleDeciderAdmitsAtTheThreshold checks the boundary of the rule.
func TestRuleDeciderAdmitsAtTheThreshold(t *testing.T) {
	d := NewRuleDecider(6)

	cases := []struct {
		frequency int
		admit     bool
	}{
		{0, false},
		{5, false},
		{6, true},
		{20, true},
	}
	for _, tc := range cases {
		got, err := d.Decide(context.Background(), "post1", Features{Frequency1Min: tc.frequency})
		if err != nil {
			t.Fatalf("decide with frequency %d: %v", tc.frequency, err)
		}
		if got.Admit != tc.admit {
			t.Errorf("frequency %d: admit = %v, want %v", tc.frequency, got.Admit, tc.admit)
		}
		if got.TTL != 0 || got.Source != "rule" {
			t.Errorf("frequency %d: ttl = %v, source = %q, want 0 and rule", tc.frequency, got.TTL, got.Source)
		}
	}
}

// TestRulePolicyAdmitsAfterEnoughRequests checks the policy end to end: the
// tracker reports how often the key was requested before the current
// request, so with a threshold of 2 the third request is the first one that
// is admitted and the fourth is a hit.
func TestRulePolicyAdmitsAfterEnoughRequests(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service.jsonl")
	lg, err := logger.NewLogger(path, 100)
	if err != nil {
		t.Fatalf("creating logger: %v", err)
	}

	tr := features.NewTracker(time.Minute)
	defer tr.Stop()

	m, err := NewManager(NewLRU(10), fakePosts{}, lg, "rule", NewRuleDecider(2), tr, 50*time.Millisecond, time.Minute)
	if err != nil {
		t.Fatalf("creating manager: %v", err)
	}

	ctx := context.Background()
	for i := 0; i < 4; i++ {
		if _, err := m.Get(ctx, "post1"); err != nil {
			t.Fatalf("get %d: %v", i+1, err)
		}
	}
	m.Close()
	if err := lg.Close(); err != nil {
		t.Fatalf("closing logger: %v", err)
	}

	if s := m.Stats(); s.Hits != 1 || s.Misses != 3 {
		t.Fatalf("hits=%d misses=%d, want hits=1 misses=3", s.Hits, s.Misses)
	}

	lines := readLogLines(t, path)
	wantSources := []string{"rule", "rule", "rule", "cache-hit"}
	if len(lines) != len(wantSources) {
		t.Fatalf("got %d log lines, want %d", len(lines), len(wantSources))
	}
	for i, want := range wantSources {
		if lines[i]["source"] != want {
			t.Errorf("request %d source = %v, want %s", i+1, lines[i]["source"], want)
		}
	}
}

// TestRulePolicyNeedsADeciderAndATracker checks that the manager refuses a
// rule policy that is missing either part.
func TestRulePolicyNeedsADeciderAndATracker(t *testing.T) {
	lg, err := logger.NewLogger(filepath.Join(t.TempDir(), "service.jsonl"), 100)
	if err != nil {
		t.Fatalf("creating logger: %v", err)
	}
	t.Cleanup(func() { _ = lg.Close() })

	tr := features.NewTracker(time.Minute)
	defer tr.Stop()

	if _, err := NewManager(NewLRU(10), fakePosts{}, lg, "rule", nil, tr, 50*time.Millisecond, time.Minute); err == nil {
		t.Error("rule policy without a decider was accepted")
	}
	if _, err := NewManager(NewLRU(10), fakePosts{}, lg, "rule", NewRuleDecider(2), nil, 50*time.Millisecond, time.Minute); err == nil {
		t.Error("rule policy without a tracker was accepted")
	}
}
