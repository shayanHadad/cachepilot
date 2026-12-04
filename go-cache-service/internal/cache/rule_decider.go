package cache

import (
	"context"

	"github.com/shayanHadad/cachepilot/internal/types"
)

// ruleDecider admits a missed key when it was requested at least
// minFrequency1Min times in the last minute, and never expires it. It runs
// inside the Go process, so its decision costs almost nothing, unlike a call
// to the ML service.
type ruleDecider struct {
	minFrequency1Min int
}

// NewRuleDecider creates the frequency rule used by the "rule" policy.
func NewRuleDecider(minFrequency1Min int) Decider {
	return ruleDecider{minFrequency1Min: minFrequency1Min}
}

// DecideQuick admits the key when its one-minute frequency reaches the
// threshold. The rule needs no I/O, so it always answers (done is true).
func (d ruleDecider) DecideQuick(f Features) (types.CacheDecision, bool) {
	return types.CacheDecision{
		Admit:  f.Frequency1Min >= d.minFrequency1Min,
		TTL:    0,
		Source: "rule",
	}, true
}

// Decide returns the same decision as DecideQuick.
func (d ruleDecider) Decide(_ context.Context, _ string, f Features) (types.CacheDecision, error) {
	decision, _ := d.DecideQuick(f)
	return decision, nil
}
