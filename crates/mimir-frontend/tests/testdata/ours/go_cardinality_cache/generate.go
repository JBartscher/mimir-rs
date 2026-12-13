// Generates go_cardinality_cache.json: the cardinality cache entries Mimir's Go query-frontend
// writes (NewCardinalityStoringPostProcessor) and the estimates it reads back
// (NewCacheCardinalityEstimator), with the cache configured like createQueryFrontendPromQLEngineOptions
// (CardinalityEstimationConfig.ConfigureCache with caching.TenantPrefixGenerator and the
// -querier.mimir-query-engine.cardinality-estimation.* flag defaults). From the Mimir v3.2.5
// checkout, with overlay.json mapping pkg/streamingpromql/optimize/ast/sharding/go_cardinality_cache_test.go
// to this file:
//
//	GO_CARDINALITY_CACHE_OUT=$PWD/go_cardinality_cache.json go test -overlay overlay.json -run TestGenerateGoCardinalityCache ./pkg/streamingpromql/optimize/ast/sharding/
package sharding

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/caching"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

type goCardinalityCacheCase struct {
	Name                 string  `json:"name"`
	Tenant               string  `json:"tenant"`
	Expr                 string  `json:"expr"`
	Instant              bool    `json:"instant"`
	StartMs              int64   `json:"start_ms"`
	EndMs                int64   `json:"end_ms"`
	StepMs               int64   `json:"step_ms"`
	LookbackDeltaMs      int64   `json:"lookback_delta_ms"`
	UseCryptographicHash bool    `json:"use_cryptographic_hash"`
	Shards               int     `json:"shards"`
	SeriesPerSelector    uint64  `json:"series_per_selector"`
	SecondRunFactor      float64 `json:"second_run_factor"`

	FirstEstimate    *uint64                       `json:"first_estimate"`
	Seen             []goSelectorCardinality       `json:"seen"`
	EntriesAfterFirst map[string]string            `json:"entries_after_first"`
	SecondEstimate   *uint64                       `json:"second_estimate"`
	SecondEstimated  []goSelectorCardinality       `json:"second_estimated"`
	SecondSeen       []goSelectorCardinality       `json:"second_seen"`
	EntriesAfterSecond map[string]string           `json:"entries_after_second"`
}

type goLabelMatcher struct {
	Type  int    `json:"type"`
	Name  string `json:"name"`
	Value string `json:"value"`
}

type goSelectorCardinality struct {
	Matchers    []goLabelMatcher `json:"matchers"`
	MinT        int64            `json:"min_t"`
	MaxT        int64            `json:"max_t"`
	SeriesCount uint64           `json:"series_count"`
}

func toGoSelectorCardinalities(in []stats.SelectorCardinality) []goSelectorCardinality {
	out := make([]goSelectorCardinality, 0, len(in))
	for _, sc := range in {
		matchers := make([]goLabelMatcher, 0, len(sc.Matchers))
		for _, m := range sc.Matchers {
			matchers = append(matchers, goLabelMatcher{Type: int(m.Type), Name: m.Name, Value: m.Value})
		}
		out = append(out, goSelectorCardinality{Matchers: matchers, MinT: sc.MinT, MaxT: sc.MaxT, SeriesCount: sc.SeriesCount})
	}
	return out
}

func mockCacheEntries(c *cache.MockCache) map[string]string {
	out := map[string]string{}
	for k, v := range c.GetItems() {
		out[k] = hex.EncodeToString(v.Data)
	}
	return out
}

func TestGenerateGoCardinalityCache(t *testing.T) {
	out := os.Getenv("GO_CARDINALITY_CACHE_OUT")
	if out == "" {
		t.Skip("GO_CARDINALITY_CACHE_OUT not set")
	}

	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	cases := []goCardinalityCacheCase{
		{Name: "instant vector selector", Tenant: "tenant-a", Expr: `sum(foo)`, Instant: true, EndMs: now, Shards: 0, SeriesPerSelector: 1500, SecondRunFactor: 1.05},
		{Name: "sharded range query", Tenant: "tenant-a", Expr: `sum(rate(foo[5m]))`, StartMs: now - 6*time.Hour.Milliseconds(), EndMs: now, StepMs: time.Minute.Milliseconds(), Shards: 4, SeriesPerSelector: 8000, SecondRunFactor: 1.5},
		{Name: "two selectors", Tenant: "tenant-a", Expr: `sum(rate(foo{a="1"}[5m])) / sum(rate(bar[5m]))`, StartMs: now - 2*time.Hour.Milliseconds(), EndMs: now, StepMs: 30 * time.Second.Milliseconds(), Shards: 2, SeriesPerSelector: 120, SecondRunFactor: 2},
		{Name: "duplicated selector", Tenant: "tenant-a", Expr: `sum(foo) + count(foo)`, StartMs: now - time.Hour.Milliseconds(), EndMs: now, StepMs: time.Minute.Milliseconds(), Shards: 2, SeriesPerSelector: 300, SecondRunFactor: 1},
		{Name: "long range spanning many buckets", Tenant: "tenant-a", Expr: `max(foo{job=~"api|db"})`, StartMs: now - 40*24*time.Hour.Milliseconds(), EndMs: now, StepMs: time.Hour.Milliseconds(), Shards: 0, SeriesPerSelector: 42, SecondRunFactor: 3},
		{Name: "subquery and offset", Tenant: "tenant-a", Expr: `max_over_time(sum(rate(foo[1m] offset 1h))[2h:5m])`, Instant: true, EndMs: now, Shards: 0, SeriesPerSelector: 77, SecondRunFactor: 1.2},
		{Name: "cryptographic hash", Tenant: "tenant-a", Expr: `sum(rate(foo[5m]))`, StartMs: now - 6*time.Hour.Milliseconds(), EndMs: now, StepMs: time.Minute.Milliseconds(), UseCryptographicHash: true, Shards: 4, SeriesPerSelector: 8000, SecondRunFactor: 1.5},
		{Name: "federated tenants", Tenant: "tenant-b|tenant-a", Expr: `sum(foo)`, Instant: true, EndMs: now, Shards: 2, SeriesPerSelector: 10, SecondRunFactor: 1.11},
	}

	for i := range cases {
		c := &cases[i]
		c.LookbackDeltaMs = (5 * time.Minute).Milliseconds()

		mockCache := cache.NewMockCache()
		cfg := streamingpromql.CardinalityEstimationConfig{}
		flagext.DefaultValues(&cfg)
		cfg.UseCryptographicHash = c.UseCryptographicHash
		cfg.ConfigureCache(mockCache, caching.TenantPrefixGenerator)
		cfg.Metrics = streamingpromql.NewCardinalityEstimationMetrics(prometheus.NewPedanticRegistry())

		var timeRange types.QueryTimeRange
		if c.Instant {
			timeRange = types.NewInstantQueryTimeRange(timestamp.Time(c.EndMs))
		} else {
			timeRange = types.NewRangeQueryTimeRange(timestamp.Time(c.StartMs), timestamp.Time(c.EndMs), time.Duration(c.StepMs)*time.Millisecond)
		}
		lookback := time.Duration(c.LookbackDeltaMs) * time.Millisecond
		expr, err := promqlext.NewPromQLParser().ParseExpr(c.Expr)
		require.NoError(t, err)

		run := func(factor float64) (*uint64, []stats.SelectorCardinality, []stats.SelectorCardinality) {
			ctx := user.InjectOrgID(context.Background(), c.Tenant)
			queryStats, ctx := stats.ContextWithEmptyStats(ctx)
			estimate, err := NewCacheCardinalityEstimator(cfg, log.NewNopLogger()).EstimateSeriesCount(ctx, c.Expr, expr, timeRange, lookback)
			require.NoError(t, err)

			for _, sr := range collectSelectorTimeRanges(expr, timeRange, lookback) {
				count := uint64(float64(c.SeriesPerSelector) * factor)
				if c.Shards == 0 {
					queryStats.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: toStatsMatchers(sr.matchers), MinT: sr.minT, MaxT: sr.maxT, SeriesCount: count})
					continue
				}
				for shard := 1; shard <= c.Shards; shard++ {
					matchers := toStatsMatchers(sr.matchers)
					matchers = append(matchers, stats.LabelMatcher{Type: labels.MatchEqual, Name: "__query_shard__", Value: fmt.Sprintf("%d_of_%d", shard, c.Shards)})
					queryStats.AddSeenSelectorCardinality(stats.SelectorCardinality{Matchers: matchers, MinT: sr.minT, MaxT: sr.maxT, SeriesCount: count/uint64(c.Shards) + uint64(shard)})
				}
			}
			require.NoError(t, NewCardinalityStoringPostProcessor(cfg, log.NewNopLogger()).PostProcess(ctx, c.Expr))

			var result *uint64
			if estimate != nil {
				v := estimate.EstimatedSeriesCount
				result = &v
			}
			return result, queryStats.LoadSeenSelectorCardinalities(), queryStats.LoadEstimatedSelectorCardinalities()
		}

		var seen, estimated []stats.SelectorCardinality
		c.FirstEstimate, seen, _ = run(1)
		c.Seen = toGoSelectorCardinalities(seen)
		c.EntriesAfterFirst = mockCacheEntries(mockCache)
		c.SecondEstimate, seen, estimated = run(c.SecondRunFactor)
		c.SecondSeen = toGoSelectorCardinalities(seen)
		slices.SortStableFunc(estimated, func(a, b stats.SelectorCardinality) int { return int(a.MinT - b.MinT) })
		c.SecondEstimated = toGoSelectorCardinalities(estimated)
		c.EntriesAfterSecond = mockCacheEntries(mockCache)
	}

	encoded, err := json.MarshalIndent(cases, "", " ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, append(encoded, '\n'), 0o644))
}
