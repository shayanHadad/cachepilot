package cache

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/shayanHadad/cachepilot/internal/features"
)

// pacedKeys returns n keys drawn from Zipf 0.9 over 5,000 keys, the shape
// the latency experiments use.
func pacedKeys(n int, seed int64) []string {
	const posts = 5000
	cdf := make([]float64, posts)
	sum := 0.0
	for k := 1; k <= posts; k++ {
		sum += math.Pow(float64(k), -0.9)
		cdf[k-1] = sum
	}
	names := make([]string, posts)
	for i := range names {
		names[i] = fmt.Sprintf("%024x", i+1)
	}
	rng := rand.New(rand.NewSource(seed))
	out := make([]string, n)
	for i := range out {
		out[i] = names[sort.SearchFloat64s(cdf, rng.Float64()*sum)]
	}
	return out
}

// usStats formats mean, p50 and p99 of d in microseconds.
func usStats(d []time.Duration) string {
	s := make([]time.Duration, len(d))
	copy(s, d)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var total time.Duration
	for _, v := range s {
		total += v
	}
	us := func(v time.Duration) float64 { return float64(v) / 1000.0 }
	return fmt.Sprintf("mean %7.2f  p50 %7.2f  p99 %8.2f",
		us(total/time.Duration(len(s))), us(s[len(s)/2]), us(s[len(s)*99/100]))
}

// TestPacedOverhead measures the cheap per-request operations of the ml and
// rule policies back to back, spaced by a sleep, and spaced by a busy wait.
// It is a scratch measurement, skipped unless CACHEPILOT_PACED is set.
func TestPacedOverhead(t *testing.T) {
	if os.Getenv("CACHEPILOT_PACED") == "" {
		t.Skip("set CACHEPILOT_PACED=1 to run (about 2 minutes)")
	}

	const warm = 40000
	const iters = 5000
	step := 10 * time.Millisecond

	keys := pacedKeys(100000, 1)
	post := samplePost(1500.5)
	m := &Manager{ttlExpiry: make(map[string]time.Time)}
	gate := NewGatedDecider(benchDecider{}, 5)
	feat := Features{Frequency1Min: 1}

	tr := features.NewTracker(time.Hour)
	defer tr.Stop()

	base := time.Now()
	i := 0
	next := func() (string, time.Time) {
		k := keys[i%len(keys)]
		ts := base.Add(time.Duration(i) * step)
		i++
		return k, ts
	}

	for j := 0; j < warm; j++ {
		k, ts := next()
		tr.Observe(k, ts)
	}

	run := func(name string, wait func()) {
		dObs := make([]time.Duration, 0, iters)
		dMeta := make([]time.Duration, 0, iters)
		dCtx := make([]time.Duration, 0, iters)
		dExp := make([]time.Duration, 0, iters)
		dAll := make([]time.Duration, 0, iters)

		for n := 0; n < iters; n++ {
			wait()
			k, ts := next()

			t0 := time.Now()
			tr.Observe(k, ts)
			t1 := time.Now()
			sinkMeta = decodeMeta(post)
			t2 := time.Now()
			dctx, cancel := context.WithTimeout(context.Background(), 8*time.Millisecond)
			sinkDecision, _ = gate.Decide(dctx, k, feat)
			cancel()
			t3 := time.Now()
			sinkBool = m.isExpired(k, ts)
			t4 := time.Now()

			dObs = append(dObs, t1.Sub(t0))
			dMeta = append(dMeta, t2.Sub(t1))
			dCtx = append(dCtx, t3.Sub(t2))
			dExp = append(dExp, t4.Sub(t3))
			dAll = append(dAll, t4.Sub(t0))
		}

		t.Logf("--- %s (microseconds, %d iterations)", name, iters)
		t.Logf("Observe        %s", usStats(dObs))
		t.Logf("decodeMeta     %s", usStats(dMeta))
		t.Logf("timeout+gate   %s", usStats(dCtx))
		t.Logf("isExpired      %s", usStats(dExp))
		t.Logf("all four       %s", usStats(dAll))
	}

	run("tight (no wait)", func() {})
	run("paced, time.Sleep 10 ms", func() { time.Sleep(step) })
	run("paced, busy wait 10 ms", func() {
		end := time.Now().Add(step)
		for time.Now().Before(end) {
		}
	})
}
