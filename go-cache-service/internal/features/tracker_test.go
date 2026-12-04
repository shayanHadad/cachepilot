package features

import (
	"math"
	"math/rand"
	"testing"
	"time"
)

// referenceStats is the original linear implementation of computeStats,
// kept here as the oracle for the faster one.
func referenceStats(prior []time.Time, now time.Time) WindowStats {
	pruned := prune(prior, now)
	if len(pruned) == 0 {
		return WindowStats{}
	}

	oneMinAgo := now.Add(-oneMinuteWindow)
	freq1 := 0
	for _, ts := range pruned {
		if ts.After(oneMinAgo) {
			freq1++
		}
	}

	last := pruned[len(pruned)-1]
	recency := now.Sub(last).Seconds()

	interArrival := 0.0
	if len(pruned) >= 2 {
		total := 0.0
		for i := 1; i < len(pruned); i++ {
			total += pruned[i].Sub(pruned[i-1]).Seconds()
		}
		interArrival = total / float64(len(pruned)-1)
	}

	return WindowStats{
		Frequency1Min:   freq1,
		Frequency5Min:   len(pruned),
		RecencySec:      recency,
		InterArrivalAvg: interArrival,
	}
}

// randomGap draws a gap between two accesses: ties, short gaps, gaps
// around the window sizes, exact window boundaries and gaps long enough
// to empty the history.
func randomGap(rng *rand.Rand) time.Duration {
	switch r := rng.Intn(100); {
	case r < 8:
		return 0
	case r < 60:
		return time.Duration(rng.ExpFloat64() * 0.2 * float64(time.Second))
	case r < 80:
		return time.Duration(rng.Int63n(int64(2 * time.Minute)))
	case r < 88:
		return oneMinuteWindow
	case r < 94:
		return fiveMinuteWindow
	default:
		return 6 * time.Minute
	}
}

func TestObserveMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	base := time.Unix(1_700_000_000, 0)

	for trial := 0; trial < 300; trial++ {
		tr := NewTracker(time.Hour)
		var ref []time.Time
		ts := base

		for step := 0; step < 400; step++ {
			ts = ts.Add(randomGap(rng))

			want := referenceStats(ref, ts)
			ref = prune(append(ref, ts), ts)
			got := tr.Observe("k", ts)

			if got.Frequency1Min != want.Frequency1Min || got.Frequency5Min != want.Frequency5Min {
				t.Fatalf("trial %d step %d: counts %+v, want %+v", trial, step, got, want)
			}
			if got.RecencySec != want.RecencySec {
				t.Fatalf("trial %d step %d: recency %v, want %v", trial, step, got.RecencySec, want.RecencySec)
			}
			if math.Abs(got.InterArrivalAvg-want.InterArrivalAvg) > 1e-9 {
				t.Fatalf("trial %d step %d: inter-arrival %v, want %v", trial, step, got.InterArrivalAvg, want.InterArrivalAvg)
			}
		}
		tr.Stop()
	}
}

func TestObserveFirstAccessHasNoHistory(t *testing.T) {
	tr := NewTracker(time.Hour)
	defer tr.Stop()

	got := tr.Observe("k", time.Unix(1_700_000_000, 0))
	if got != (WindowStats{}) {
		t.Fatalf("first access: got %+v, want zero stats", got)
	}
}
