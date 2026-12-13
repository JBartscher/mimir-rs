// Generates go_frontend_plans.json: the query plans Mimir's Go query-frontend sends to queriers with
// remote execution, sharding and subquery spin-off inside MQE (createQueryFrontendQueryPlanner in
// pkg/mimir/modules.go, with the -querier.mimir-query-engine.* flag defaults), for a corpus of
// queries, shard counts, cardinality estimates and querier plan versions. From the Mimir v3.2.5
// checkout, with overlay.json mapping pkg/streamingpromql/optimize/ast/sharding/go_frontend_plans_test.go
// to this file:
//
//	GO_FRONTEND_PLANS_OUT=$PWD/go_frontend_plans.json go test -overlay overlay.json -run TestGenerateGoFrontendPlans ./pkg/streamingpromql/optimize/ast/sharding/
package sharding

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	frontendspinoff "github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff"
	"github.com/grafana/mimir/pkg/querier/engine"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

var goFrontendPlansExpressions = []string{
	`foo`,
	`sum(foo)`,
	`sum(rate(foo[5m]))`,
	`sum(rate(foo[5m])) / sum(rate(foo[5m]))`,
	`sum(rate(foo[5m])) / count(rate(foo[5m]))`,
	`sum by (a) (foo) + max by (a) (foo)`,
	`sum(foo{a="1"}) / sum(foo)`,
	`sum(foo{a=~"1|2"}) + sum(foo{a="1"})`,
	`avg(foo)`,
	`avg(rate(foo[5m])) + sum(rate(foo[5m]))`,
	`quantile(0.5, foo) - avg(foo)`,
	`count(foo > 1) + sum(foo > 1)`,
	`stddev(foo) + stdvar(foo) + group(foo)`,
	`topk(3, sum by (a) (rate(foo[5m])))`,
	`histogram_quantile(0.9, sum by (le) (rate(bar_bucket[5m])))`,
	`sum by (le) (rate(bar_bucket[5m])) / ignoring (le) group_left sum(rate(bar_bucket[5m]))`,
	`max_over_time(foo[5m]) - min_over_time(foo[5m])`,
	`rate(bar[5m]) / increase(bar[5m])`,
	`foo + foo`,
	`max(foo) - min(foo)`,
	`max(rate(foo[5m])) - min(rate(foo[5m]))`,
	`scalar(sum(foo)) * scalar(sum(foo))`,
	`label_replace(sum by (a) (foo), "b", "$1", "a", "(.*)")`,
	`sum(foo) + on() group_left vector(1)`,
	`max_over_time(sum(rate(foo[5m]))[1h:5m])`,
	`sum_over_time(sum(foo)[5h:30s]) + sum(foo)`,
	`avg_over_time(rate(foo[5m])[30m:1m]) * count(foo)`,
	`vector(1)`,
	`time()`,
}

type goFrontendPlansVariant struct {
	Name                 string `json:"name"`
	TotalShards          int    `json:"total_shards"`
	TargetSeriesPerShard uint64 `json:"target_series_per_shard"`
	EstimatedSeriesCount uint64 `json:"estimated_series_count"`
	MaxVersion           uint64 `json:"max_version"`
}

var goFrontendPlansVariants = []goFrontendPlansVariant{
	{Name: "2 shards", TotalShards: 2, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
	{Name: "4 shards", TotalShards: 4, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
	{Name: "16 shards", TotalShards: 16, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
	{Name: "cardinality estimate limits 16 shards to 2", TotalShards: 16, TargetSeriesPerShard: 1000, EstimatedSeriesCount: 1500, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
	{Name: "4 shards, queriers at v2", TotalShards: 4, MaxVersion: 2},
	{Name: "4 shards, queriers at v7", TotalShards: 4, MaxVersion: 7},
	{Name: "unsharded", TotalShards: 0, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
}

type goFrontendPlan struct {
	Expr     string `json:"expr"`
	Instant  bool   `json:"instant"`
	Variants []int  `json:"variants"`
	PlanHex  string `json:"plan_hex,omitempty"`
	Plan     string `json:"plan,omitempty"`
	Version  uint64 `json:"version"`
	Error    string `json:"error,omitempty"`
}

type goFrontendPlans struct {
	Tenant          string                   `json:"tenant"`
	InstantMs       int64                    `json:"instant_ms"`
	StartMs         int64                    `json:"start_ms"`
	EndMs           int64                    `json:"end_ms"`
	StepMs          int64                    `json:"step_ms"`
	LookbackDeltaMs int64                    `json:"lookback_delta_ms"`
	Variants        []goFrontendPlansVariant `json:"variants"`
	Plans           []goFrontendPlan         `json:"plans"`
}

type goFrontendPlansLimits struct {
	mockLimits
}

func (l *goFrontendPlansLimits) SubquerySpinOffEnabled(string) bool {
	return true
}

func TestGenerateGoFrontendPlans(t *testing.T) {
	out := os.Getenv("GO_FRONTEND_PLANS_OUT")
	if out == "" {
		t.Skip("GO_FRONTEND_PLANS_OUT not set")
	}

	result := goFrontendPlans{
		Tenant:          "tenant-a",
		InstantMs:       (24 * time.Hour).Milliseconds(),
		StartMs:         (23 * time.Hour).Milliseconds(),
		EndMs:           (24 * time.Hour).Milliseconds(),
		StepMs:          time.Minute.Milliseconds(),
		LookbackDeltaMs: (5 * time.Minute).Milliseconds(),
		Variants:        goFrontendPlansVariants,
	}

	newPlanner := func(variant goFrontendPlansVariant) *streamingpromql.QueryPlanner {
		var cfg engine.Config
		flagext.DefaultValues(&cfg)
		reg := prometheus.NewPedanticRegistry()
		opts := engine.NewPromQLEngineOptions(cfg, nil, log.NewNopLogger(), reg, nil)
		opts.CommonOpts.ActiveQueryTracker = nil

		planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewStaticQueryPlanVersionProvider(planning.QueryPlanVersion(variant.MaxVersion)))
		require.NoError(t, err)

		limits := &goFrontendPlansLimits{mockLimits{totalShards: variant.TotalShards, maxShardedQueries: 128, regexpSizeBytes: 4096}}
		planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())
		planner.RegisterASTOptimizationPass(subqueryspinoff.NewOptimizationPass(limits, opts.CommonOpts.NoStepSubqueryIntervalFn, frontendspinoff.Options{}, reg, log.NewNopLogger()))

		var estimator CardinalityEstimator
		if variant.TargetSeriesPerShard > 0 {
			estimator = NewRequestHintsCardinalityEstimator()
		}
		planner.RegisterASTOptimizationPass(NewOptimizationPass(limits, variant.TargetSeriesPerShard, estimator, reg, log.NewNopLogger()))
		return planner
	}

	for _, expr := range goFrontendPlansExpressions {
		for _, instant := range []bool{true, false} {
			timeRange := types.NewRangeQueryTimeRange(timestamp.Time(result.StartMs), timestamp.Time(result.EndMs), time.Minute)
			if instant {
				timeRange = types.NewInstantQueryTimeRange(timestamp.Time(result.InstantMs))
			}

			byPlan := map[string]int{}
			for variantIdx, variant := range goFrontendPlansVariants {
				ctx := user.InjectOrgID(context.Background(), result.Tenant)
				if variant.EstimatedSeriesCount > 0 {
					ctx = querymiddleware.ContextWithRequestHints(ctx, &querymiddleware.Hints{
						CardinalityEstimate: &querymiddleware.EstimatedSeriesCount{EstimatedSeriesCount: variant.EstimatedSeriesCount},
					})
				}

				entry := goFrontendPlan{Expr: expr, Instant: instant}
				plan, err := newPlanner(variant).NewQueryPlan(ctx, expr, timeRange, time.Duration(result.LookbackDeltaMs)*time.Millisecond, false, nil, streamingpromql.NoopPlanningObserver{})
				if err != nil {
					entry.Error = err.Error()
				} else {
					encoded, _, err := plan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions())
					require.NoError(t, err)
					bytes, err := encoded.Marshal()
					require.NoError(t, err)
					entry.PlanHex = hex.EncodeToString(bytes)
					entry.Plan = plan.String()
					entry.Version = uint64(plan.Version)
				}

				key := entry.PlanHex + "\x00" + entry.Error
				if idx, ok := byPlan[key]; ok {
					result.Plans[idx].Variants = append(result.Plans[idx].Variants, variantIdx)
					continue
				}
				entry.Variants = []int{variantIdx}
				byPlan[key] = len(result.Plans)
				result.Plans = append(result.Plans, entry)
			}
		}
	}

	encoded, err := json.MarshalIndent(result, "", " ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, append(encoded, '\n'), 0o644))
}
