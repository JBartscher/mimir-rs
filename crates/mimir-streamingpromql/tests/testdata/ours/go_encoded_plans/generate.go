// Generates go_encoded_plans.json from Mimir's Go query planner and engine, with the production
// defaults for common subexpression elimination and multi-aggregation. From the Mimir v3.2.5
// checkout, with overlay.json mapping pkg/streamingpromql/go_encoded_plans_test.go to this file:
//
//	GO_ENCODED_PLANS_OUT=$PWD/go_encoded_plans.json go test -overlay overlay.json -run TestGenerateGoEncodedPlans ./pkg/streamingpromql/
package streamingpromql

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

const goEncodedPlansData = `
load 1m
  foo{a="1"} 0+1x30
  foo{a="2"} 5+2x30
  foo{a="3", b="x"} 10-1x30
  foo{a="4"} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}x30
  bar{a="1"} 0+10x30
  bar{a="2"} 0+3x15 0+3x14
`

var goEncodedPlansExpressions = []string{
	`foo + foo`,
	`sum(foo) / count(foo)`,
	`sum by (a) (foo) + max by (a) (foo)`,
	`sum(foo{a="1"}) / sum(foo)`,
	`foo{a="1"} * on (a) foo`,
	`quantile(0.5, foo) - avg(foo)`,
	`rate(bar[5m]) / increase(bar[5m])`,
	`max_over_time(foo[5m]) - min_over_time(foo[5m])`,
	`scalar(sum(foo)) * scalar(sum(foo))`,
	`count(foo > 1) + sum(foo > 1)`,
	`stddev(foo) + stdvar(foo) + group(foo)`,
}

type goEncodedPlan struct {
	Expr        string   `json:"expr"`
	Instant     bool     `json:"instant"`
	StartMs     int64    `json:"start_ms"`
	EndMs       int64    `json:"end_ms"`
	StepMs      int64    `json:"step_ms"`
	Version     uint64   `json:"version"`
	PlanHex     string   `json:"plan_hex"`
	Description string   `json:"description"`
	Warnings    []string `json:"warnings"`
	Infos       []string `json:"infos"`
}

type goEncodedPlans struct {
	Data  string          `json:"data"`
	Plans []goEncodedPlan `json:"plans"`
}

func TestGenerateGoEncodedPlans(t *testing.T) {
	out := os.Getenv("GO_ENCODED_PLANS_OUT")
	if out == "" {
		t.Skip("GO_ENCODED_PLANS_OUT not set")
	}

	opts := NewTestEngineOpts()
	opts.EnableNarrowBinarySelectors = false
	opts.EnablePropagateMatchers = false

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)
	storage := promqltest.LoadedStorage(t, goEncodedPlansData)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	ctx := context.Background()
	result := goEncodedPlans{Data: goEncodedPlansData}
	for _, expr := range goEncodedPlansExpressions {
		for _, instant := range []bool{true, false} {
			timeRange := types.NewRangeQueryTimeRange(timestamp.Time(0), timestamp.Time(20*time.Minute.Milliseconds()), time.Minute)
			if instant {
				timeRange = types.NewInstantQueryTimeRange(timestamp.Time(10 * time.Minute.Milliseconds()))
			}

			plan, err := planner.NewQueryPlan(ctx, expr, timeRange, 5*time.Minute, false, nil, NoopPlanningObserver{})
			require.NoError(t, err)
			encoded, _, err := plan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions())
			require.NoError(t, err)
			bytes, err := encoded.Marshal()
			require.NoError(t, err)

			var q promql.Query
			if instant {
				q, err = engine.NewInstantQuery(ctx, storage, nil, expr, timestamp.Time(timeRange.StartT))
			} else {
				q, err = engine.NewRangeQuery(ctx, storage, nil, expr, timestamp.Time(timeRange.StartT), timestamp.Time(timeRange.EndT), time.Minute)
			}
			require.NoError(t, err)
			res := q.Exec(ctx)
			require.NoError(t, res.Err)
			warnings, infos := res.Warnings.AsStrings(expr, 0, 0)
			slices.Sort(warnings)
			slices.Sort(infos)
			q.Close()

			result.Plans = append(result.Plans, goEncodedPlan{
				Expr:        expr,
				Instant:     instant,
				StartMs:     timeRange.StartT,
				EndMs:       timeRange.EndT,
				StepMs:      timeRange.IntervalMilliseconds,
				Version:     uint64(plan.Version),
				PlanHex:     hex.EncodeToString(bytes),
				Description: plan.String(),
				Warnings:    warnings,
				Infos:       infos,
			})
		}
	}

	encoded, err := json.MarshalIndent(result, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, append(encoded, '\n'), 0o644))
}
