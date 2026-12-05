package cache

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shayanHadad/cachepilot/internal/features"
	"github.com/shayanHadad/cachepilot/internal/logger"
	"github.com/shayanHadad/cachepilot/internal/types"
)

// newAsyncTestManager builds an "ml"-policy Manager with the given decider.
// If queue is above 0 it enables background decisions with that queue size.
// The caller closes the Manager and then the logger, in that order.
func newAsyncTestManager(t *testing.T, dec Decider, queue int) (*Manager, *logger.Logger, string) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "service.jsonl")
	lg, err := logger.NewLogger(path, 100)
	if err != nil {
		t.Fatalf("creating logger: %v", err)
	}

	tr := features.NewTracker(time.Minute)
	t.Cleanup(tr.Stop)

	m, err := NewManager(NewLRU(10), fakePosts{}, lg, "ml", dec, tr, 50*time.Millisecond, time.Minute)
	if err != nil {
		t.Fatalf("creating manager: %v", err)
	}
	if queue > 0 {
		if err := m.EnableAsyncDecisions(queue); err != nil {
			t.Fatalf("enabling async decisions: %v", err)
		}
	}
	return m, lg, path
}

// blockingDecider holds every decision until release is closed and signals
// on started when a decision begins.
type blockingDecider struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (d *blockingDecider) Decide(_ context.Context, _ string, _ Features) (types.CacheDecision, error) {
	d.calls.Add(1)
	select {
	case d.started <- struct{}{}:
	default:
	}
	<-d.release
	return types.CacheDecision{Admit: true, TTL: 0, Source: "blocked"}, nil
}

// TestAsyncDecisionDoesNotBlockResponse checks that a slow decision does
// not delay the response, that Close finishes it, and that the key is
// admitted afterwards.
func TestAsyncDecisionDoesNotBlockResponse(t *testing.T) {
	m, lg, path := newAsyncTestManager(t, slowDecider{delay: 100 * time.Millisecond}, 10)
	ctx := context.Background()

	begin := time.Now()
	if _, err := m.Get(ctx, "post1"); err != nil {
		t.Fatalf("first get: %v", err)
	}
	if took := time.Since(begin); took > 50*time.Millisecond {
		t.Errorf("first get took %v, want well under the 100 ms decision", took)
	}

	m.Close() // finishes the queued decision and writes its log line

	if _, err := m.Get(ctx, "post1"); err != nil {
		t.Fatalf("second get: %v", err)
	}
	if err := lg.Close(); err != nil {
		t.Fatalf("closing logger: %v", err)
	}

	lines := readLogLines(t, path)
	if len(lines) != 2 {
		t.Fatalf("got %d log lines, want 2", len(lines))
	}
	if lines[0]["cache_status"] != "miss" || lines[0]["source"] != "test-model" {
		t.Errorf("first line = %v, want a miss decided by test-model", lines[0])
	}
	if d, _ := lines[0]["decision_ms"].(float64); d > 10 {
		t.Errorf("decision_ms = %v, want only the time spent on the response path", d)
	}
	if lines[1]["cache_status"] != "hit" {
		t.Errorf("second request cache_status = %v, want hit", lines[1]["cache_status"])
	}
}

// TestAsyncKeepsGateRejectionsSynchronous checks that a key below the gate
// is rejected on the response path and only the sixth request, which
// passes the gate, is decided in the background.
func TestAsyncKeepsGateRejectionsSynchronous(t *testing.T) {
	next := &countingDecider{}
	m, lg, path := newAsyncTestManager(t, NewGatedDecider(next, 5), 10)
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
			t.Errorf("line %d: source = %v, want %s", i+1, lines[i]["source"], GateSource)
		}
	}
	if lines[5]["source"] != "counted" {
		t.Errorf("line 6: source = %v, want counted", lines[5]["source"])
	}
}

// TestAsyncFullQueueFallsBackToAdmit checks that a miss that finds the
// queue full is admitted at once with source fallback-lru, and that the
// queued decisions still finish and log.
func TestAsyncFullQueueFallsBackToAdmit(t *testing.T) {
	dec := &blockingDecider{started: make(chan struct{}, 1), release: make(chan struct{})}
	m, lg, path := newAsyncTestManager(t, dec, 1)
	ctx := context.Background()

	get := func(key string) {
		t.Helper()
		if _, err := m.Get(ctx, key); err != nil {
			t.Fatalf("get %q: %v", key, err)
		}
	}

	get("a")
	select {
	case <-dec.started: // the worker is inside the decision for "a"; the queue is empty
	case <-time.After(2 * time.Second):
		t.Fatal("the worker never started the first decision")
	}
	get("b") // fills the queue
	get("c") // queue full: admitted at once

	close(dec.release)
	m.Close()
	if err := lg.Close(); err != nil {
		t.Fatalf("closing logger: %v", err)
	}

	lines := readLogLines(t, path)
	if len(lines) != 3 {
		t.Fatalf("got %d log lines, want 3", len(lines))
	}
	if lines[0]["key"] != "c" || lines[0]["source"] != "fallback-lru" {
		t.Errorf("first line = %v, want key c with source fallback-lru", lines[0])
	}
	for _, i := range []int{1, 2} {
		if lines[i]["source"] != "blocked" {
			t.Errorf("line %d: source = %v, want blocked", i+1, lines[i]["source"])
		}
	}
	if got := dec.calls.Load(); got != 2 {
		t.Errorf("decider called %d times, want 2", got)
	}
}

// TestEnableAsyncDecisionsRejectsBadSetup checks the setup errors.
func TestEnableAsyncDecisionsRejectsBadSetup(t *testing.T) {
	m, lg, _ := newAsyncTestManager(t, &countingDecider{}, 0)

	if err := m.EnableAsyncDecisions(0); err == nil {
		t.Error("queue size 0 was accepted")
	}
	if err := m.EnableAsyncDecisions(2); err != nil {
		t.Fatalf("queue size 2: %v", err)
	}
	if err := m.EnableAsyncDecisions(2); err == nil {
		t.Error("enabling twice was accepted")
	}
	m.Close()
	if err := lg.Close(); err != nil {
		t.Fatalf("closing logger: %v", err)
	}

	lruLog, err := logger.NewLogger(filepath.Join(t.TempDir(), "service.jsonl"), 10)
	if err != nil {
		t.Fatalf("creating logger: %v", err)
	}
	defer lruLog.Close()
	lru, err := NewManager(NewLRU(10), fakePosts{}, lruLog, "lru", nil, nil, 0, 0)
	if err != nil {
		t.Fatalf("creating lru manager: %v", err)
	}
	if err := lru.EnableAsyncDecisions(2); err == nil {
		t.Error("the lru policy was accepted")
	}
}
