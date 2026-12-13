// Generates go_range_vector_splitting.json from Mimir's Go query planner and engine with range
// vector splitting and the intermediate results cache enabled: the plans, the cache entries the
// engine writes, results, annotations and splitting metrics, a repeated run reading the cache and a
// run of the split plans by an engine with splitting disabled. From the Mimir v3.2.5 checkout, with
// overlay3.json mapping pkg/streamingpromql/go_range_vector_splitting_test.go to this file:
//
//	GO_RANGE_VECTOR_SPLITTING_OUT=$PWD/go_range_vector_splitting.json go test -mod=vendor -overlay overlay3.json -run TestGenerateGoRangeVectorSplitting ./pkg/streamingpromql/
package streamingpromql

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql/caching"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

const goRangeVectorSplittingData = `
load 1m
  foo{a="1"} 0+1x400
  foo{a="2"} 5+2x400
  foo{a="3", b="x"} 10-1x200 _x50 10-1x150
  ctr{a="1"} 0+10x150 0+10x250
  ctr{a="2"} 0+3x400
  hist{a="1"} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}+{{schema:0 sum:2 count:1 buckets:[1]}}x400
  gaugehist{a="1"} {{schema:0 sum:5 count:4 buckets:[1 2 1] counter_reset_hint:gauge}}x400
  mixed{a="1"} 1+1x150 {{schema:0 sum:5 count:4 buckets:[1 2 1]}}x250
`

const goRangeVectorSplittingEvalMs = 6*3600_000 + 30_000

var goRangeVectorSplittingQueries = []string{
	`sum_over_time(foo[4h])`,
	`count_over_time(foo[4h])`,
	`min_over_time(foo[4h])`,
	`max_over_time(foo[4h])`,
	`first_over_time(foo[4h])`,
	`last_over_time(foo[4h])`,
	`avg_over_time(foo[4h])`,
	`present_over_time(foo[4h])`,
	`rate(ctr[4h])`,
	`increase(ctr[4h])`,
	`sum by (a) (rate(ctr[3h]))`,
	`rate(hist[4h])`,
	`increase(hist[4h])`,
	`sum_over_time(hist[3h])`,
	`avg_over_time(hist[3h])`,
	`count_over_time(hist[3h])`,
	`first_over_time(hist[3h])`,
	`last_over_time(hist[3h])`,
	`rate(gaugehist[3h])`,
	`sum_over_time(mixed[5h])`,
	`max_over_time(mixed[5h])`,
	`rate(mixed[5h])`,
	`rate(ctr[3h] offset 20m)`,
	`rate(ctr[3h] @ 18000)`,
	`sum_over_time(foo[1h])`,
	`sum_over_time(foo[4h]) - count_over_time(foo[4h])`,
	`count_over_time(nonexistent[4h])`,
	`max_over_time(rate(ctr[5m])[3h:1m])`,
	`stddev_over_time(foo[4h])`,
}

type goRVSEntry struct {
	Key      string `json:"key"`
	ValueHex string `json:"value_hex"`
	TTLNs    int64  `json:"ttl_ns"`
}

type goRVSSample struct {
	Metric       string `json:"metric"`
	T            int64  `json:"t"`
	FloatBits    string `json:"float_bits,omitempty"`
	HistogramHex string `json:"histogram_hex,omitempty"`
}

type goRVSRun struct {
	Samples          []goRVSSample      `json:"samples"`
	Warnings         []string           `json:"warnings"`
	Infos            []string           `json:"infos"`
	Metrics          map[string]float64 `json:"metrics"`
	SplitRangeVector uint32             `json:"split_range_vectors"`
}

type goRVSQuery struct {
	Expr        string       `json:"expr"`
	PlanHex     string       `json:"plan_hex"`
	Description string       `json:"description"`
	Entries     []goRVSEntry `json:"entries"`
	First       goRVSRun     `json:"first"`
	Second      goRVSRun     `json:"second"`
	Disabled    goRVSRun     `json:"disabled"`
}

type goRVSStoredSeries struct {
	Labels  map[string]string `json:"labels"`
	Samples []goRVSSample     `json:"samples"`
}

type goRVSFixture struct {
	Data            string       `json:"data"`
	Stored          []goRVSStoredSeries `json:"stored"`
	Tenant          string       `json:"tenant"`
	EvalMs          int64        `json:"eval_ms"`
	SplitIntervalMs int64        `json:"split_interval_ms"`
	TTLNs           int64        `json:"ttl_ns"`
	Queries         []goRVSQuery `json:"queries"`
	RangeQuery      goRVSQuery   `json:"range_query"`
}

func goRVSMetrics(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	families, err := reg.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, mf := range families {
		for _, m := range mf.GetMetric() {
			name := mf.GetName()
			labels := m.GetLabel()
			sort.Slice(labels, func(i, j int) bool { return labels[i].GetName() < labels[j].GetName() })
			for _, l := range labels {
				name += "," + l.GetName() + "=" + l.GetValue()
			}
			switch mf.GetType() {
			case dto.MetricType_COUNTER:
				out[name] = m.GetCounter().GetValue()
			}
		}
	}
	return out
}

func goRVSSamples(t *testing.T, value parser.Value) []goRVSSample {
	var samples []goRVSSample
	add := func(metric string, ts int64, f float64, h *histogram.FloatHistogram) {
		s := goRVSSample{Metric: metric, T: ts}
		if h != nil {
			p := mimirpb.FromFloatHistogramToHistogramProto(0, h)
			b, err := p.Marshal()
			require.NoError(t, err)
			s.HistogramHex = hex.EncodeToString(b)
		} else {
			s.FloatBits = strconv.FormatUint(math.Float64bits(f), 16)
		}
		samples = append(samples, s)
	}
	switch v := value.(type) {
	case promql.Vector:
		for _, s := range v {
			if s.H != nil {
				add(s.Metric.String(), s.T, 0, s.H)
			} else {
				add(s.Metric.String(), s.T, s.F, nil)
			}
		}
	case promql.Matrix:
		for _, series := range v {
			for _, p := range series.Floats {
				add(series.Metric.String(), p.T, p.F, nil)
			}
			for _, p := range series.Histograms {
				add(series.Metric.String(), p.T, 0, p.H)
			}
		}
	default:
		t.Fatalf("unexpected result type %T", value)
	}
	sort.SliceStable(samples, func(i, j int) bool { return samples[i].Metric < samples[j].Metric })
	return samples
}

func TestGenerateGoRangeVectorSplitting(t *testing.T) {
	out := os.Getenv("GO_RANGE_VECTOR_SPLITTING_OUT")
	if out == "" {
		t.Skip("GO_RANGE_VECTOR_SPLITTING_OUT not set")
	}

	storage := promqltest.LoadedStorage(t, goRangeVectorSplittingData)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	fixture := goRVSFixture{
		Data:            goRangeVectorSplittingData,
		Tenant:          "tenant-1",
		EvalMs:          goRangeVectorSplittingEvalMs,
		SplitIntervalMs: time.Hour.Milliseconds(),
		TTLNs:           int64(7 * 24 * time.Hour),
	}
	ctx := user.InjectOrgID(context.Background(), fixture.Tenant)

	// The samples exactly as the TSDB returns them, including the counter reset hints it derives from
	// its chunk layout.
	querier, err := storage.Querier(math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	set := querier.Select(ctx, true, nil, labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, ".+"))
	for set.Next() {
		series := set.At()
		stored := goRVSStoredSeries{Labels: series.Labels().Map()}
		it := series.Iterator(nil)
		for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
			switch vt {
			case chunkenc.ValFloat:
				ts, f := it.At()
				stored.Samples = append(stored.Samples, goRVSSample{T: ts, FloatBits: strconv.FormatUint(math.Float64bits(f), 16)})
			case chunkenc.ValHistogram, chunkenc.ValFloatHistogram:
				ts, h := it.AtFloatHistogram(nil)
				p := mimirpb.FromFloatHistogramToHistogramProto(0, h)
				b, err := p.Marshal()
				require.NoError(t, err)
				stored.Samples = append(stored.Samples, goRVSSample{T: ts, HistogramHex: hex.EncodeToString(b)})
			}
		}
		require.NoError(t, it.Err())
		fixture.Stored = append(fixture.Stored, stored)
	}
	require.NoError(t, set.Err())
	require.NoError(t, querier.Close())

	newEngine := func(enabled bool, mockCache *cache.MockCache, reg *prometheus.Registry, planner *QueryPlanner) *Engine {
		opts := NewTestEngineOpts()
		opts.CommonOpts.Reg = reg
		opts.EnableNarrowBinarySelectors = false
		opts.EnablePropagateMatchers = false
		opts.RangeVectorSplitting.Enabled = enabled
		opts.RangeVectorSplitting.SplitInterval = time.Hour
		opts.RangeVectorSplitting.EnableSubquerySplitting = enabled
		opts.RangeVectorSplitting.IntermediateResultsCache.CacheClient = mockCache
		opts.CachePrefixGenerator = caching.TenantPrefixGenerator
		limits := NewStaticQueryLimitsProvider()
		limits.MinResultsCacheTTL = time.Duration(fixture.TTLNs)
		opts.Limits = limits
		engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		require.NoError(t, err)
		return engine
	}
	newPlanner := func(reg *prometheus.Registry) *QueryPlanner {
		opts := NewTestEngineOpts()
		opts.CommonOpts.Reg = reg
		opts.EnableNarrowBinarySelectors = false
		opts.EnablePropagateMatchers = false
		opts.RangeVectorSplitting.Enabled = true
		opts.RangeVectorSplitting.SplitInterval = time.Hour
		opts.RangeVectorSplitting.EnableSubquerySplitting = true
		planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		return planner
	}
	run := func(engine *Engine, expr string, timeRange types.QueryTimeRange, reg *prometheus.Registry) goRVSRun {
		queryStats, queryCtx := stats.ContextWithEmptyStats(ctx)
		var query promql.Query
		var err error
		if timeRange.IsInstant {
			query, err = engine.NewInstantQuery(queryCtx, storage, nil, expr, timestamp.Time(timeRange.StartT))
		} else {
			query, err = engine.NewRangeQuery(queryCtx, storage, nil, expr, timestamp.Time(timeRange.StartT), timestamp.Time(timeRange.EndT), time.Duration(timeRange.IntervalMilliseconds)*time.Millisecond)
		}
		require.NoError(t, err)
		res := query.Exec(queryCtx)
		require.NoError(t, res.Err, expr)
		warnings, infos := res.Warnings.AsStrings(expr, 0, 0)
		sort.Strings(warnings)
		sort.Strings(infos)
		r := goRVSRun{
			Samples:          goRVSSamples(t, res.Value),
			Warnings:         warnings,
			Infos:            infos,
			Metrics:          goRVSMetrics(t, reg),
			SplitRangeVector: queryStats.LoadSplitRangeVectors(),
		}
		query.Close()
		return r
	}
	entriesOf := func(mockCache *cache.MockCache) []goRVSEntry {
		items := mockCache.GetItems()
		keys := make([]string, 0, len(items))
		for key := range items {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		entries := make([]goRVSEntry, 0, len(keys))
		for _, key := range keys {
			entries = append(entries, goRVSEntry{
				Key:      key,
				ValueHex: hex.EncodeToString(items[key].Data),
				TTLNs:    int64(time.Until(items[key].ExpiresAt).Round(time.Hour)),
			})
		}
		return entries
	}
	query := func(expr string, timeRange types.QueryTimeRange) goRVSQuery {
		planReg := prometheus.NewRegistry()
		planner := newPlanner(planReg)
		plan, err := planner.NewQueryPlan(ctx, expr, timeRange, 5*time.Minute, false, nil, NoopPlanningObserver{})
		require.NoError(t, err)
		encoded, _, err := plan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions())
		require.NoError(t, err)
		planBytes, err := encoded.Marshal()
		require.NoError(t, err)

		mockCache := cache.NewMockCache()
		reg := prometheus.NewRegistry()
		engine := newEngine(true, mockCache, reg, newPlanner(reg))
		first := run(engine, expr, timeRange, reg)
		entries := entriesOf(mockCache)
		second := run(engine, expr, timeRange, reg)

		disabledReg := prometheus.NewRegistry()
		disabled := run(newEngine(false, cache.NewMockCache(), disabledReg, newPlanner(disabledReg)), expr, timeRange, disabledReg)

		return goRVSQuery{
			Expr:        expr,
			PlanHex:     hex.EncodeToString(planBytes),
			Description: plan.String(),
			Entries:     entries,
			First:       first,
			Second:      second,
			Disabled:    disabled,
		}
	}

	for _, expr := range goRangeVectorSplittingQueries {
		fixture.Queries = append(fixture.Queries, query(expr, types.NewInstantQueryTimeRange(timestamp.Time(fixture.EvalMs))))
	}
	fixture.RangeQuery = query(`sum_over_time(foo[4h])`, types.NewRangeQueryTimeRange(timestamp.Time(fixture.EvalMs-600_000), timestamp.Time(fixture.EvalMs), time.Minute))

	encoded, err := json.MarshalIndent(fixture, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, append(encoded, '\n'), 0o644))
}
