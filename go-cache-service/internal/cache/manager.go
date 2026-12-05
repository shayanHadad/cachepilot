package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shayanHadad/cachepilot/internal/features"
	"github.com/shayanHadad/cachepilot/internal/logger"
	"github.com/shayanHadad/cachepilot/internal/types"
)

// Features is the set of time-windowed and document-derived inputs
// the ML decision service uses to make an admit/TTL decision for a
// single cache-miss.
type Features struct {
	Frequency1Min   int
	Frequency5Min   int
	RecencySec      float64
	InterArrivalAvg float64
	PayloadSizeKB   float64
	QueryType       string
}

// Decider is implemented by anything that can turn Features into an
// admit/TTL decision for a cache-miss.
type Decider interface {
	Decide(ctx context.Context, key string, features Features) (types.CacheDecision, error)
}

// quickDecider is implemented by a Decider that can answer some or all
// cases in-process, without I/O. DecideQuick reports done=false when the
// case needs the full Decide call. Manager answers those cases itself on
// the response path, without a timeout context.
type quickDecider interface {
	DecideQuick(features Features) (decision types.CacheDecision, done bool)
}

// PostFetcher loads a post's JSON bytes by key. *store.Store
// implements it; tests can substitute a fake.
type PostFetcher interface {
	GetPost(ctx context.Context, id string) ([]byte, error)
}

// asyncTask is a miss whose admission decision is made by the
// background worker. entry is the request's log line, complete except
// for Source, which the worker fills in once the decision is known.
type asyncTask struct {
	key   string
	value []byte
	feat  Features
	now   time.Time
	entry types.LogEntry
}

// Manager owns orchestration: it decides, per policy, whether a
// cache-miss should be admitted and for how long, applies fallback
// behavior if the ML service is slow or unavailable, and logs every
// request.
type Manager struct {
	cache  Cache
	posts  PostFetcher
	logger *logger.Logger
	policy string // "lru", "lfu", "ml", "rule", or "none" (no cache)

	// decider and tracker are only used by the policies that admit
	// through a Decider ("ml" and "rule"). quick is the same decider
	// seen as a quickDecider, or nil if it is not one.
	decider   Decider
	quick     quickDecider
	tracker   *features.Tracker
	mlTimeout time.Duration

	// async, asyncStop and asyncWG belong to the optional background
	// decisions (see EnableAsyncDecisions). async is nil when they are off.
	async     chan *asyncTask
	asyncStop chan struct{}
	asyncWG   sync.WaitGroup

	// ttlExpiry tracks per-key expiry deadlines for the "ml" policy
	// only.
	ttlMu     sync.Mutex
	ttlExpiry map[string]time.Time

	// hits/misses are Manager's own logical counters, independent of
	// the underlying Cache's counters.
	hits, misses atomic.Int64

	stopCh chan struct{}
}

// usesDecider reports whether policy admits missed keys through a Decider
// and the access tracker (the "ml" and "rule" policies).
func usesDecider(policy string) bool {
	return policy == "ml" || policy == "rule"
}

// NewManager builds a Manager.
func NewManager(
	c Cache,
	st PostFetcher,
	log *logger.Logger,
	policy string,
	dec Decider,
	tr *features.Tracker,
	mlTimeout time.Duration,
	expiryCleanupInterval time.Duration,
) (*Manager, error) {
	switch policy {
	case "lru", "lfu", "none":
	case "ml", "rule":
		if dec == nil {
			return nil, fmt.Errorf("cache: policy is %q but no Decider was provided", policy)
		}
		if tr == nil {
			return nil, fmt.Errorf("cache: policy is %q but no features.Tracker was provided", policy)
		}
	default:
		return nil, fmt.Errorf("cache: unknown policy %q (expected lru, lfu, ml, rule, or none)", policy)
	}

	m := &Manager{
		cache:     c,
		posts:     st,
		logger:    log,
		policy:    policy,
		decider:   dec,
		tracker:   tr,
		mlTimeout: mlTimeout,
		ttlExpiry: make(map[string]time.Time),
		stopCh:    make(chan struct{}),
	}
	m.quick, _ = dec.(quickDecider)

	if usesDecider(policy) {
		go m.expiryCleanupLoop(expiryCleanupInterval)
	}

	return m, nil
}

// EnableAsyncDecisions moves the slow part of the admission decision off
// the response path. A miss that the decider cannot answer in-process (see
// quickDecider) is answered to the client at once and decided by a single
// background worker; the key is admitted a little later. Its log line is
// written by the worker, with the real source, so lines of such misses can
// appear after the lines of later requests. If the queue of queueSize
// pending decisions is full, the miss is admitted at once with source
// "fallback-lru", as when the decider fails. Call it before the first Get.
func (m *Manager) EnableAsyncDecisions(queueSize int) error {
	if !usesDecider(m.policy) {
		return fmt.Errorf("cache: asynchronous decisions need the ml or rule policy, not %q", m.policy)
	}
	if queueSize < 1 {
		return fmt.Errorf("cache: asynchronous decision queue size must be at least 1, got %d", queueSize)
	}
	if m.async != nil {
		return fmt.Errorf("cache: asynchronous decisions are already enabled")
	}

	m.async = make(chan *asyncTask, queueSize)
	m.asyncStop = make(chan struct{})
	m.asyncWG.Add(1)
	go m.decisionWorker()
	return nil
}

// Get returns the value for key, either from the cache or, on a
// miss, from MongoDB — applying the configured policy's admission
// rules along the way.
func (m *Manager) Get(ctx context.Context, key string) ([]byte, error) {
	start := time.Now()

	var stats features.WindowStats
	if usesDecider(m.policy) {
		stats = m.tracker.Observe(key, start)
	}

	value, hit := m.cache.Get(key)
	if hit && usesDecider(m.policy) && m.isExpired(key, start) {
		m.expire(key, start)
		hit = false
		value = nil
	}

	status := types.StatusMiss
	var source string
	var fetchMs, decisionMs float64
	var meta cachedMeta
	var deferred *asyncTask
	if hit {
		status = types.StatusHit
		m.hits.Add(1)
		source = "cache-hit"
		meta = decodeMeta(value)
	} else {
		fetchStart := time.Now()
		fetched, err := m.posts.GetPost(ctx, key)
		if err != nil {
			return nil, err
		}
		fetchMs = float64(time.Since(fetchStart).Microseconds()) / 1000.0
		value = fetched
		m.misses.Add(1)
		// The post is decoded once per request: admit and the log line
		// below both use this result.
		meta = decodeMeta(value)

		var isDeferred bool
		source, decisionMs, isDeferred = m.admit(ctx, key, value, meta, stats, start)
		if isDeferred {
			deferred = &asyncTask{key: key, value: value, feat: makeFeatures(stats, meta), now: start}
		}
	}

	latencyMs := float64(time.Since(start).Microseconds()) / 1000.0
	entry := types.NewLogEntry(start, key, status, latencyMs, len(value), meta.QueryType, source).WithTimings(fetchMs, decisionMs)

	if deferred != nil {
		// The latency above does not include the hand-over to the
		// worker below (a channel send).
		deferred.entry = entry
		m.enqueue(deferred)
		return value, nil
	}

	m.logger.Log(entry)
	return value, nil
}

// makeFeatures builds the decider's input from the tracker's statistics
// and the post's metadata.
func makeFeatures(stats features.WindowStats, meta cachedMeta) Features {
	return Features{
		Frequency1Min:   stats.Frequency1Min,
		Frequency5Min:   stats.Frequency5Min,
		RecencySec:      stats.RecencySec,
		InterArrivalAvg: stats.InterArrivalAvg,
		PayloadSizeKB:   meta.MediaSizeKB,
		QueryType:       meta.QueryType,
	}
}

// elapsedMs returns the time since t in milliseconds.
func elapsedMs(t time.Time) float64 {
	return float64(time.Since(t).Microseconds()) / 1000.0
}

// admit applies the configured policy's admission rule to a freshly
// fetched value, whose decoded metadata is meta. Only called on a miss.
// Returns a string identifying what made the decision — the policy name
// for lru/lfu/none, or the decider's own source for ml and rule (see
// LogEntry.Source) — so the caller can log it, the time in milliseconds
// spent waiting for the decider on the response path (0 for the other
// policies), and whether the decision was left to the background worker.
// In that last case the source is empty and the caller must hand the
// request's log line to the worker.
func (m *Manager) admit(ctx context.Context, key string, value []byte, meta cachedMeta, stats features.WindowStats, now time.Time) (string, float64, bool) {
	switch m.policy {
	case "lru", "lfu", "none":
		// For "none" the underlying cache discards the value.
		m.cache.Put(key, value)
		return m.policy, 0, false

	case "ml", "rule":
		feat := makeFeatures(stats, meta)

		decideStart := time.Now()
		if m.quick != nil {
			if decision, done := m.quick.DecideQuick(feat); done {
				decisionMs := elapsedMs(decideStart)
				m.apply(key, value, decision, now)
				return decision.Source, decisionMs, false
			}
		}
		if m.async != nil {
			return "", elapsedMs(decideStart), true
		}

		decision := m.decide(ctx, key, feat)
		decisionMs := elapsedMs(decideStart)
		m.apply(key, value, decision, now)
		return decision.Source, decisionMs, false

	default:
		return "unknown", 0, false
	}
}

// apply carries out an admission decision for a missed key.
func (m *Manager) apply(key string, value []byte, decision types.CacheDecision, now time.Time) {
	if !decision.Admit {
		return
	}
	// The deadline is set before Put so a concurrent cleanup
	// sweep never sees a fresh value with a stale deadline.
	if decision.TTL > 0 {
		m.setExpiry(key, now.Add(decision.TTL))
	} else {
		m.clearExpiry(key)
	}
	m.cache.Put(key, value)
}

// decide calls the Decider with the project's fixed timeout, enforced
// independently of whatever timeout ctx already carries, so a slow ML
// service can't hold up requests from the cache entirely. On any
// error it falls back to admitting the key without a TTL.
func (m *Manager) decide(ctx context.Context, key string, feat Features) types.CacheDecision {
	dctx, cancel := context.WithTimeout(ctx, m.mlTimeout)
	defer cancel()

	decision, err := m.decider.Decide(dctx, key, feat)
	if err != nil {
		return types.CacheDecision{Admit: true, TTL: 0, Source: "fallback-lru"}
	}
	return decision
}

// enqueue hands a deferred miss to the background worker. It never
// blocks: when the queue is full the key is admitted at once and logged
// with source "fallback-lru", the same outcome as a decider that fails.
func (m *Manager) enqueue(task *asyncTask) {
	select {
	case m.async <- task:
	default:
		decision := types.CacheDecision{Admit: true, TTL: 0, Source: "fallback-lru"}
		m.apply(task.key, task.value, decision, task.now)
		task.entry.Source = decision.Source
		m.logger.Log(task.entry)
	}
}

// decisionWorker decides deferred misses one at a time, in the order they
// were queued, until asyncStop is closed and the queue is empty.
func (m *Manager) decisionWorker() {
	defer m.asyncWG.Done()
	for {
		select {
		case task := <-m.async:
			m.finishAsync(task)
		case <-m.asyncStop:
			for {
				select {
				case task := <-m.async:
					m.finishAsync(task)
				default:
					return
				}
			}
		}
	}
}

// finishAsync decides one deferred miss, admits it if the decision says
// so, and writes the request's log line with the real source. The
// request's own context is gone by now, so the decision runs on a fresh
// one with the usual timeout.
func (m *Manager) finishAsync(task *asyncTask) {
	decision := m.decide(context.Background(), task.key, task.feat)
	m.apply(task.key, task.value, decision, task.now)
	task.entry.Source = decision.Source
	m.logger.Log(task.entry)
}

// setExpiry records that key should be treated as expired after at.
func (m *Manager) setExpiry(key string, at time.Time) {
	m.ttlMu.Lock()
	defer m.ttlMu.Unlock()
	m.ttlExpiry[key] = at
}

// clearExpiry drops any recorded deadline for key, for entries that
// are admitted without a TTL.
func (m *Manager) clearExpiry(key string) {
	m.ttlMu.Lock()
	defer m.ttlMu.Unlock()
	delete(m.ttlExpiry, key)
}

// isExpired reports whether key has a recorded expiry that has
// already passed.
func (m *Manager) isExpired(key string, now time.Time) bool {
	m.ttlMu.Lock()
	defer m.ttlMu.Unlock()
	exp, ok := m.ttlExpiry[key]
	if !ok {
		return false
	}
	return now.After(exp)
}

// expire removes key's value and deadline if the deadline has still
// passed. The re-check under the lock keeps a concurrent re-admit's
// fresh value from being dropped.
func (m *Manager) expire(key string, now time.Time) {
	m.ttlMu.Lock()
	defer m.ttlMu.Unlock()
	exp, ok := m.ttlExpiry[key]
	if !ok || !now.After(exp) {
		return
	}
	delete(m.ttlExpiry, key)
	m.cache.Delete(key)
}

// expiryCleanupLoop periodically removes entries whose deadline has
// already passed.
func (m *Manager) expiryCleanupLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.purgeExpired()
		case <-m.stopCh:
			return
		}
	}
}

// purgeExpired drops every expired key's value and its deadline.
// Dropping only the deadline would leave the stale value in the
// underlying cache, where it would be served as a hit.
func (m *Manager) purgeExpired() {
	now := time.Now()
	m.ttlMu.Lock()
	defer m.ttlMu.Unlock()
	for key, exp := range m.ttlExpiry {
		if now.After(exp) {
			delete(m.ttlExpiry, key)
			m.cache.Delete(key)
		}
	}
}

// Stats returns Manager's own hit/miss counters
func (m *Manager) Stats() CacheStats {
	return CacheStats{
		Hits:      m.hits.Load(),
		Misses:    m.misses.Load(),
		Evictions: m.cache.Stats().Evictions,
	}
}

// Close stops Manager's background expiry-cleanup goroutine and, if
// asynchronous decisions are on, finishes every queued decision (each one
// writes its log line) before returning. Stop the HTTP server first: a
// request that queues a decision after Close returns is not decided.
func (m *Manager) Close() {
	close(m.stopCh)
	if m.async != nil {
		close(m.asyncStop)
		m.asyncWG.Wait()
	}
}

// cachedMeta extracts just the fields Manager needs from a cached
// post's JSON bytes
type cachedMeta struct {
	QueryType   string  `json:"query_type"`
	MediaSizeKB float64 `json:"media_size_kb"`
}

// decodeMeta is best-effort: value is always bytes Manager itself
// produced via store.GetPost, so a decode failure would indicate a
// bug elsewhere, not a normal runtime condition.
func decodeMeta(value []byte) cachedMeta {
	var meta cachedMeta
	_ = json.Unmarshal(value, &meta)
	return meta
}
