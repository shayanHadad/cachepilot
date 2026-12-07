package cache

import (
	"context"
	"errors"
	"testing"
	"time"
)

// delayTestFetcher is a PostFetcher that counts its calls.
type delayTestFetcher struct {
	calls int
	body  []byte
	err   error
}

func (f *delayTestFetcher) GetPost(ctx context.Context, id string) ([]byte, error) {
	f.calls++
	return f.body, f.err
}

func TestDelayedFetcherZeroDelayReturnsInner(t *testing.T) {
	inner := &delayTestFetcher{}
	if got := NewDelayedFetcher(inner, 0); got != PostFetcher(inner) {
		t.Fatalf("a zero delay should return the inner fetcher unchanged")
	}
	if got := NewDelayedFetcher(inner, -time.Millisecond); got != PostFetcher(inner) {
		t.Fatalf("a negative delay should return the inner fetcher unchanged")
	}
}

func TestDelayedFetcherWaitsBeforeReading(t *testing.T) {
	inner := &delayTestFetcher{body: []byte("x")}
	const delay = 30 * time.Millisecond
	f := NewDelayedFetcher(inner, delay)

	start := time.Now()
	body, err := f.GetPost(context.Background(), "id")
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(body) != "x" {
		t.Fatalf("body = %q, want %q", body, "x")
	}
	if elapsed < delay {
		t.Fatalf("returned after %v, want at least %v", elapsed, delay)
	}
	if inner.calls != 1 {
		t.Fatalf("inner called %d times, want 1", inner.calls)
	}
}

func TestDelayedFetcherStopsWhenContextEnds(t *testing.T) {
	inner := &delayTestFetcher{}
	f := NewDelayedFetcher(inner, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := f.GetPost(ctx, "id")

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("the wait did not stop when the context ended")
	}
	if inner.calls != 0 {
		t.Fatalf("inner called %d times, want 0", inner.calls)
	}
}

func TestDelayedFetcherPassesInnerErrorThrough(t *testing.T) {
	want := errors.New("boom")
	inner := &delayTestFetcher{err: want}
	f := NewDelayedFetcher(inner, time.Millisecond)

	_, err := f.GetPost(context.Background(), "id")

	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}
