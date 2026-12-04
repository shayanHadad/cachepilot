package cache

import (
	"context"

	"github.com/shayanHadad/cachepilot/internal/types"
)

// GateSource is the decision source logged for a miss that the gate
// rejected without calling the wrapped Decider.
const GateSource = "ml-gate"

// GatedDecider answers cheap cases itself and passes the rest on. A
// missed key requested fewer than minFrequency times in the last minute
// is rejected at once; any other key goes to the wrapped Decider.
type GatedDecider struct {
	next         Decider
	minFrequency int
}

// NewGatedDecider wraps next with a frequency gate. A key whose
// Frequency1Min is below minFrequency is rejected without calling next.
func NewGatedDecider(next Decider, minFrequency int) *GatedDecider {
	return &GatedDecider{next: next, minFrequency: minFrequency}
}

// DecideQuick rejects the key if it is below the gate. It reports
// done=false for a key that has to go to the wrapped Decider.
func (g *GatedDecider) DecideQuick(f Features) (types.CacheDecision, bool) {
	if f.Frequency1Min < g.minFrequency {
		return types.CacheDecision{Admit: false, TTL: 0, Source: GateSource}, true
	}
	return types.CacheDecision{}, false
}

// Decide rejects the key if it is below the gate and otherwise returns
// the wrapped Decider's decision and error unchanged.
func (g *GatedDecider) Decide(ctx context.Context, key string, f Features) (types.CacheDecision, error) {
	if decision, done := g.DecideQuick(f); done {
		return decision, nil
	}
	return g.next.Decide(ctx, key, f)
}
