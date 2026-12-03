package cache

import (
	"context"
	"errors"
	"testing"

	"github.com/shayanHadad/cachepilot/internal/types"
)

// gateTestDecider is a Decider that counts its calls.
type gateTestDecider struct {
	calls    int
	decision types.CacheDecision
	err      error
}

func (d *gateTestDecider) Decide(_ context.Context, _ string, _ Features) (types.CacheDecision, error) {
	d.calls++
	return d.decision, d.err
}

func TestGatedDeciderRejectsBelowGateWithoutCallingNext(t *testing.T) {
	next := &gateTestDecider{decision: types.CacheDecision{Admit: true, Source: "lightgbm-test"}}
	g := NewGatedDecider(next, 5)

	got, err := g.Decide(context.Background(), "k", Features{Frequency1Min: 4})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Admit || got.TTL != 0 || got.Source != GateSource {
		t.Errorf("got admit=%v ttl=%v source=%q, want a rejection from %q", got.Admit, got.TTL, got.Source, GateSource)
	}
	if next.calls != 0 {
		t.Errorf("wrapped decider was called %d times, want 0", next.calls)
	}
}

func TestGatedDeciderDelegatesAtAndAboveGate(t *testing.T) {
	next := &gateTestDecider{decision: types.CacheDecision{Admit: true, Source: "lightgbm-test"}}
	g := NewGatedDecider(next, 5)

	for _, freq := range []int{5, 9} {
		got, err := g.Decide(context.Background(), "k", Features{Frequency1Min: freq})
		if err != nil {
			t.Fatalf("frequency %d: unexpected error: %v", freq, err)
		}
		if !got.Admit || got.Source != "lightgbm-test" {
			t.Errorf("frequency %d: got admit=%v source=%q, want the wrapped decision", freq, got.Admit, got.Source)
		}
	}
	if next.calls != 2 {
		t.Errorf("wrapped decider was called %d times, want 2", next.calls)
	}
}

func TestGatedDeciderPassesErrorThrough(t *testing.T) {
	boom := errors.New("boom")
	next := &gateTestDecider{err: boom}
	g := NewGatedDecider(next, 5)

	_, err := g.Decide(context.Background(), "k", Features{Frequency1Min: 6})
	if !errors.Is(err, boom) {
		t.Errorf("got error %v, want %v", err, boom)
	}
	if next.calls != 1 {
		t.Errorf("wrapped decider was called %d times, want 1", next.calls)
	}
}
