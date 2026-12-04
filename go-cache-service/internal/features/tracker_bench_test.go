package features

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"
)

const (
	benchPosts = 5000
	benchZipf  = 0.9
	benchRPS   = 100
)

// sinkStats keeps the compiler from discarding benchmark results.
var sinkStats WindowStats

// zipfKeys returns n keys drawn from a Zipf(benchZipf) distribution over
// benchPosts keys. math/rand's Zipf needs an exponent above 1, so this
// samples the cumulative weights directly.
func zipfKeys(n int, seed int64) []string {
	cdf := make([]float64, benchPosts)
	sum := 0.0
	for k := 1; k <= benchPosts; k++ {
		sum += math.Pow(float64(k), -benchZipf)
		cdf[k-1] = sum
	}
	names := make([]string, benchPosts)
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

// BenchmarkObserveZipf measures Tracker.Observe on a workload shaped like
// the experiments (5,000 keys, Zipf 0.9, 100 requests per second of
// simulated time) after a warm-up longer than the five-minute window.
func BenchmarkObserveZipf(b *testing.B) {
	const warm = 40000 // 400 s at 100 rps
	keys := zipfKeys(100000, 1)

	tr := NewTracker(time.Hour)
	defer tr.Stop()

	base := time.Now()
	step := time.Second / benchRPS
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

	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		k, ts := next()
		sinkStats = tr.Observe(k, ts)
	}
	b.StopTimer()

	// Request-weighted mean history length over the last 10,000 requests.
	total, count := 0, 0
	for j := 0; j < 10000; j++ {
		idx := (i - 1 - j) % len(keys)
		if idx < 0 {
			idx += len(keys)
		}
		if h, ok := tr.history[keys[idx]]; ok {
			total += len(h.timestamps)
			count++
		}
	}
	if count > 0 {
		b.ReportMetric(float64(total)/float64(count), "avg_history_len")
	}
}

// BenchmarkComputeStats isolates the per-key scan for a given number of
// retained timestamps.
func BenchmarkComputeStats(b *testing.B) {
	for _, size := range []int{10, 300, 2000} {
		b.Run(fmt.Sprintf("n=%d", size), func(b *testing.B) {
			base := time.Now()
			step := 290 * time.Second / time.Duration(size)
			ts := make([]time.Time, size)
			for i := range ts {
				ts[i] = base.Add(time.Duration(i) * step)
			}
			now := base.Add(295 * time.Second)

			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				sinkStats = computeStats(ts, now)
			}
		})
	}
}
