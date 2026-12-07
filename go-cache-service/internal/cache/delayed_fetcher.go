package cache

import (
	"context"
	"time"
)

// DelayedFetcher wraps a PostFetcher and waits a fixed time before every
// read. It is used to study a slower database: the wait counts as part of
// the read, so fetch_ms in the request log includes it. The wait ends early
// if the request's context ends first.
type DelayedFetcher struct {
	inner PostFetcher
	delay time.Duration
}

// NewDelayedFetcher returns inner unchanged when delay is zero or negative,
// otherwise a PostFetcher that waits delay before each read.
func NewDelayedFetcher(inner PostFetcher, delay time.Duration) PostFetcher {
	if delay <= 0 {
		return inner
	}
	return &DelayedFetcher{inner: inner, delay: delay}
}

// GetPost waits for the delay, then reads through the wrapped fetcher.
func (d *DelayedFetcher) GetPost(ctx context.Context, id string) ([]byte, error) {
	timer := time.NewTimer(d.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return d.inner.GetPost(ctx, id)
}
