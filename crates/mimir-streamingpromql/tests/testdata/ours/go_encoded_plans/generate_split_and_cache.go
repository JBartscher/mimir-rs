// Generates go_split_and_cache.json from Mimir's Go query planner and engine with range query
// splitting and results caching inside MQE, recording the plans, the cache entries the engine
// writes and the cache hits of a repeated query. From the Mimir v3.2.5 checkout, with overlay.json
// mapping pkg/streamingpromql/go_split_and_cache_test.go to this file:
//
//	GO_SPLIT_AND_CACHE_OUT=$PWD/go_split_and_cache.json go test -overlay overlay.json -run TestGenerateGoSplitAndCache ./pkg/streamingpromql/
package streamingpromql

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

const goSplitAndCacheData = `
load 1m
  foo{a="1"} 0+1x200
  foo{a="2"} 5+2x200
  foo{a="3", b="x"} 10-1x200
  foo{a="4"} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}x200
  bar{a="1"} 0+10x200
  bar{a="2"} 0+3x100 0+3x99
`

type goSplitAndCacheQuery struct {
	Expr    string
	StartMs int64
	EndMs   int64
	StepMs  int64
}

var goSplitAndCacheQueries = []goSplitAndCacheQuery{
	{`sum(foo)`, 0, 3 * 3600_000, 60_000},
	{`foo`, 0, 3 * 3600_000, 60_000},
	{`rate(bar[5m])`, 0, 3 * 3600_000, 60_000},
	{`sum by (a) (rate(bar[5m]))`, 600_000, 3*3600_000 - 600_000, 120_000},
	{`foo * 2`, 0, 3600_000, 30_000},
	{`foo @ 600 + bar`, 0, 3 * 3600_000, 60_000},
	{`max(foo)`, 30_000, 3600_000 + 30_000, 60_000},
	{`max(foo) - min(foo)`, 0, 3 * 3600_000, 60_000},
}

type goSplitAndCacheEntry struct {
	Key      string `json:"key"`
	ValueHex string `json:"value_hex"`
	TTLNs    int64  `json:"ttl_ns"`
}

type goSplitAndCachePlan struct {
	Expr          string                 `json:"expr"`
	StartMs       int64                  `json:"start_ms"`
	EndMs         int64                  `json:"end_ms"`
	StepMs        int64                  `json:"step_ms"`
	PlanHex       string                 `json:"plan_hex"`
	Description   string                 `json:"description"`
	Entries       []goSplitAndCacheEntry `json:"entries"`
	FirstRequests float64                `json:"first_requests"`
	FirstHits     float64                `json:"first_hits"`
	SecondHits    float64                `json:"second_hits"`
	Result        string                 `json:"result"`
}

type goRangeVectorSplitPlan struct {
	Expr        string `json:"expr"`
	Instant     bool   `json:"instant"`
	StartMs     int64  `json:"start_ms"`
	EndMs       int64  `json:"end_ms"`
	StepMs      int64  `json:"step_ms"`
	Version     uint64 `json:"version"`
	PlanHex     string `json:"plan_hex"`
	Description string `json:"description"`
}

type goSplitAndCache struct {
	Data                  string                   `json:"data"`
	Tenant                string                   `json:"tenant"`
	SplitIntervalMs       int64                    `json:"split_interval_ms"`
	Plans                 []goSplitAndCachePlan    `json:"plans"`
	RangeVectorSplitPlans []goRangeVectorSplitPlan `json:"range_vector_split_plans"`
}

var goRangeVectorSplitQueries = []goSplitAndCacheQuery{
	{`sum_over_time(foo[2h])`, 3 * 3600_000, 3 * 3600_000, 0},
	{`rate(bar[3h])`, 3 * 3600_000, 3 * 3600_000, 0},
	{`max_over_time(rate(bar[5m])[2h:1m])`, 3 * 3600_000, 3 * 3600_000, 0},
	{`sum(count_over_time(foo[2h]))`, 2 * 3600_000, 3 * 3600_000, 600_000},
}

func TestGenerateGoSplitAndCache(t *testing.T) {
	out := os.Getenv("GO_SPLIT_AND_CACHE_OUT")
	if out == "" {
		t.Skip("GO_SPLIT_AND_CACHE_OUT not set")
	}

	storage := promqltest.LoadedStorage(t, goSplitAndCacheData)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	result := goSplitAndCache{Data: goSplitAndCacheData, Tenant: "tenant-1", SplitIntervalMs: time.Hour.Milliseconds()}
	ctx := user.InjectOrgID(context.Background(), result.Tenant)

	for _, q := range goSplitAndCacheQueries {
		mockCache := cache.NewMockCache()
		metrics := splitandcache.NewResultsCacheMetrics("query_range", prometheus.NewRegistry())

		opts := NewTestEngineOpts()
		opts.EnableNarrowBinarySelectors = false
		opts.EnablePropagateMatchers = false
		opts.RangeQuerySplittingAndCaching.SplitEnabled = true
		opts.RangeQuerySplittingAndCaching.SplitInterval = time.Hour
		opts.RangeQuerySplittingAndCaching.CacheEnabled = true
		opts.RangeQuerySplittingAndCaching.CacheClient = mockCache
		opts.RangeQuerySplittingAndCaching.CacheMetrics = metrics
		opts.RangeQuerySplittingAndCaching.CacheUnconsumedResults = true
		limits := NewStaticQueryLimitsProvider()
		limits.MaxCacheFreshness = 10 * time.Minute
		opts.Limits = limits

		planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		require.NoError(t, err)

		timeRange := types.NewRangeQueryTimeRange(timestamp.Time(q.StartMs), timestamp.Time(q.EndMs), time.Duration(q.StepMs)*time.Millisecond)
		plan, err := planner.NewQueryPlan(ctx, q.Expr, timeRange, 5*time.Minute, false, nil, NoopPlanningObserver{})
		require.NoError(t, err)
		encoded, _, err := plan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions())
		require.NoError(t, err)
		planBytes, err := encoded.Marshal()
		require.NoError(t, err)

		run := func() string {
			query, err := engine.NewRangeQuery(ctx, storage, nil, q.Expr, timestamp.Time(q.StartMs), timestamp.Time(q.EndMs), time.Duration(q.StepMs)*time.Millisecond)
			require.NoError(t, err)
			res := query.Exec(ctx)
			require.NoError(t, res.Err)
			formatted := res.String()
			query.Close()
			return formatted
		}

		first := run()
		firstRequests := promtestutil.ToFloat64(metrics.CacheRequests)
		firstHits := promtestutil.ToFloat64(metrics.CacheHits)
		items := mockCache.GetItems()
		keys := make([]string, 0, len(items))
		for key := range items {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		entries := make([]goSplitAndCacheEntry, 0, len(keys))
		for _, key := range keys {
			entries = append(entries, goSplitAndCacheEntry{
				Key:      key,
				ValueHex: hex.EncodeToString(items[key].Data),
				TTLNs:    int64(time.Until(items[key].ExpiresAt).Round(time.Hour)),
			})
		}

		second := run()
		require.Equal(t, first, second)

		result.Plans = append(result.Plans, goSplitAndCachePlan{
			Expr:          q.Expr,
			StartMs:       q.StartMs,
			EndMs:         q.EndMs,
			StepMs:        q.StepMs,
			PlanHex:       hex.EncodeToString(planBytes),
			Description:   plan.String(),
			Entries:       entries,
			FirstRequests: firstRequests,
			FirstHits:     firstHits,
			SecondHits:    promtestutil.ToFloat64(metrics.CacheHits) - firstHits,
			Result:        first,
		})
	}

	rvsOpts := NewTestEngineOpts()
	rvsOpts.EnableNarrowBinarySelectors = false
	rvsOpts.EnablePropagateMatchers = false
	rvsOpts.RangeVectorSplitting.Enabled = true
	rvsOpts.RangeVectorSplitting.SplitInterval = time.Hour
	rvsOpts.RangeVectorSplitting.EnableSubquerySplitting = true
	rvsPlanner, err := NewQueryPlanner(rvsOpts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	for _, q := range goRangeVectorSplitQueries {
		timeRange := types.NewInstantQueryTimeRange(timestamp.Time(q.StartMs))
		if q.StepMs > 0 {
			timeRange = types.NewRangeQueryTimeRange(timestamp.Time(q.StartMs), timestamp.Time(q.EndMs), time.Duration(q.StepMs)*time.Millisecond)
		}
		plan, err := rvsPlanner.NewQueryPlan(ctx, q.Expr, timeRange, 5*time.Minute, false, nil, NoopPlanningObserver{})
		require.NoError(t, err)
		encodedPlan, _, err := plan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions())
		require.NoError(t, err)
		planBytes, err := encodedPlan.Marshal()
		require.NoError(t, err)
		result.RangeVectorSplitPlans = append(result.RangeVectorSplitPlans, goRangeVectorSplitPlan{
			Expr:        q.Expr,
			Instant:     q.StepMs == 0,
			StartMs:     q.StartMs,
			EndMs:       q.EndMs,
			StepMs:      q.StepMs,
			Version:     uint64(plan.Version),
			PlanHex:     hex.EncodeToString(planBytes),
			Description: plan.String(),
		})
	}

	encoded, err := json.MarshalIndent(result, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, append(encoded, '\n'), 0o644))
	_ = slices.Clone[[]string]
	_ = promql.Matrix{}
}
