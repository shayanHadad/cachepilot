package cache

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/shayanHadad/cachepilot/internal/types"
)

var (
	sinkMeta     cachedMeta
	sinkDecision types.CacheDecision
	sinkBool     bool
)

// benchPost mirrors the JSON shape of store.postJSON.
type benchPost struct {
	ID            string   `json:"_id"`
	AuthorID      string   `json:"author_id"`
	Content       string   `json:"content"`
	CreatedAt     int64    `json:"created_at"`
	LikesCount    int      `json:"likes_count"`
	CommentsCount int      `json:"comments_count"`
	MediaSizeKB   float64  `json:"media_size_kb"`
	Tags          []string `json:"tags"`
	QueryType     string   `json:"query_type"`
}

// samplePost builds a post of about the size seed_posts.py produces
// (42 words of content, two tags).
func samplePost(mediaKB float64) []byte {
	vocab := []string{"lorem", "ipsum", "post", "update", "today", "thoughts",
		"cachepilot", "mongodb", "golang", "weekend", "coffee",
		"project", "launch", "release", "photo", "video", "trip"}
	words := make([]string, 42)
	for i := range words {
		words[i] = vocab[(i*7)%len(vocab)]
	}
	qt := "text_post"
	if mediaKB > 0 {
		qt = "media_post"
	}
	data, err := json.Marshal(benchPost{
		ID:            "65f1c2a4b3d9e8a7c6b5a401",
		AuthorID:      "user_abcdef",
		Content:       strings.Join(words, " "),
		CreatedAt:     1765000000000,
		LikesCount:    2314,
		CommentsCount: 187,
		MediaSizeKB:   mediaKB,
		Tags:          []string{"tech", "travel"},
		QueryType:     qt,
	})
	if err != nil {
		panic(err)
	}
	return data
}

// BenchmarkDecodeMeta measures one decodeMeta call. The Manager makes
// this call once per request, and a second time inside admit for the
// ml and rule policies.
func BenchmarkDecodeMeta(b *testing.B) {
	for name, kb := range map[string]float64{"media_post": 1500.5, "text_post": 0} {
		post := samplePost(kb)
		b.Run(name, func(b *testing.B) {
			b.Logf("post size: %d bytes", len(post))
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				sinkMeta = decodeMeta(post)
			}
		})
	}
}

// BenchmarkWithTimeout measures creating and cancelling the per-decision
// timeout context, as Manager.decide does.
func BenchmarkWithTimeout(b *testing.B) {
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		dctx, cancel := context.WithTimeout(ctx, 8*time.Millisecond)
		_ = dctx
		cancel()
	}
}

type benchDecider struct{}

func (benchDecider) Decide(context.Context, string, Features) (types.CacheDecision, error) {
	return types.CacheDecision{Admit: true, Source: "bench"}, nil
}

// BenchmarkGateReject measures a gate rejection, with and without the
// timeout context that Manager.decide wraps around it.
func BenchmarkGateReject(b *testing.B) {
	d := NewGatedDecider(benchDecider{}, 5)
	feat := Features{Frequency1Min: 1}
	ctx := context.Background()

	b.Run("direct", func(b *testing.B) {
		b.ReportAllocs()
		for n := 0; n < b.N; n++ {
			sinkDecision, _ = d.Decide(ctx, "k", feat)
		}
	})
	b.Run("with_timeout_ctx", func(b *testing.B) {
		b.ReportAllocs()
		for n := 0; n < b.N; n++ {
			dctx, cancel := context.WithTimeout(ctx, 8*time.Millisecond)
			sinkDecision, _ = d.Decide(dctx, "k", feat)
			cancel()
		}
	})
}

// BenchmarkIsExpired measures the mutex plus map lookup that every hit
// pays under the ml and rule policies (the map is always empty).
func BenchmarkIsExpired(b *testing.B) {
	m := &Manager{ttlExpiry: make(map[string]time.Time)}
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		sinkBool = m.isExpired("65f1c2a4b3d9e8a7c6b5a401", now)
	}
}
