// Generates go_planner_plans.json: query plans from Mimir's Go query planner (NewQueryPlanner with
// the -querier.mimir-query-engine.* flag defaults) for every expression in the common subexpression
// elimination and multi-aggregation optimization pass tests, under the option and query plan
// version combinations those passes gate on. From the Mimir v3.2.5 checkout, with overlay.json
// mapping pkg/streamingpromql/go_planner_plans_test.go to this file:
//
//	GO_PLANNER_PLANS_OUT=$PWD/go_planner_plans.json go test -overlay overlay.json -run TestGenerateGoPlannerPlans ./pkg/streamingpromql/
package streamingpromql_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/streamingpromql"
	_ "github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding" // Registers __sharded_concat__ with the parser, like the optimization pass tests.
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

var goPlannerPlansTestFiles = []string{
	"optimize/plan/commonsubexpressionelimination/optimization_pass_test.go",
	"optimize/plan/multiaggregation/optimization_pass_test.go",
}

type goPlannerVariant struct {
	Name       string `json:"name"`
	SSE        bool   `json:"sse"`
	RQRV       bool   `json:"rqrv"`
	MaxVersion uint64 `json:"max_version"`
}

var goPlannerVariants = []goPlannerVariant{
	{Name: "default", SSE: true, RQRV: true, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
	{Name: "sse disabled", SSE: false, RQRV: true, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
	{Name: "range query range vector CSE disabled", SSE: true, RQRV: false, MaxVersion: uint64(planning.MaximumSupportedQueryPlanVersion)},
	{Name: "v18", SSE: true, RQRV: true, MaxVersion: 18},
	{Name: "v14", SSE: true, RQRV: true, MaxVersion: 14},
	{Name: "v10", SSE: true, RQRV: true, MaxVersion: 10},
	{Name: "v7", SSE: true, RQRV: true, MaxVersion: 7},
	{Name: "v6", SSE: true, RQRV: true, MaxVersion: 6},
	{Name: "v4", SSE: true, RQRV: true, MaxVersion: 4},
}

type goPlannerPlan struct {
	Expr     string `json:"expr"`
	Instant  bool   `json:"instant"`
	Variants []int  `json:"variants"`
	Metrics  map[string]float64 `json:"metrics,omitempty"`
	PlanHex  string `json:"plan_hex,omitempty"`
	Plan     string `json:"plan,omitempty"`
	Error    string `json:"error,omitempty"`
}

type goPlannerPlans struct {
	StartMs  int64              `json:"start_ms"`
	EndMs    int64              `json:"end_ms"`
	StepMs   int64              `json:"step_ms"`
	Variants []goPlannerVariant `json:"variants"`
	Plans    []goPlannerPlan    `json:"plans"`
}

// goPlannerPlansExpressions returns the string literal of every "expr" field and every
// "expr :=" / "...Expr :=" assignment in the optimization pass test files, in source order.
func goPlannerPlansExpressions(t *testing.T) []string {
	_, self, _, _ := runtime.Caller(0)
	dir := filepath.Dir(self)
	if _, err := os.Stat(filepath.Join(dir, goPlannerPlansTestFiles[0])); err != nil {
		dir, err = os.Getwd()
		require.NoError(t, err)
	}

	seen := map[string]struct{}{}
	var out []string
	add := func(lit ast.Expr) {
		basic, ok := lit.(*ast.BasicLit)
		if !ok || basic.Kind != token.STRING {
			return
		}
		value, err := strconv.Unquote(basic.Value)
		require.NoError(t, err)
		if _, ok := seen[value]; ok {
			return
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}

	for _, file := range goPlannerPlansTestFiles {
		parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, file), nil, 0)
		require.NoError(t, err)
		ast.Inspect(parsed, func(node ast.Node) bool {
			switch n := node.(type) {
			case *ast.KeyValueExpr:
				if key, ok := n.Key.(*ast.Ident); ok && key.Name == "expr" {
					add(n.Value)
				}
			case *ast.AssignStmt:
				if n.Tok != token.DEFINE || len(n.Lhs) != 1 || len(n.Rhs) != 1 {
					return true
				}
				if ident, ok := n.Lhs[0].(*ast.Ident); ok && (ident.Name == "expr" || len(ident.Name) > 4 && ident.Name[len(ident.Name)-4:] == "Expr") {
					add(n.Rhs[0])
				}
			}
			return true
		})
	}

	return out
}

func TestGenerateGoPlannerPlans(t *testing.T) {
	out := os.Getenv("GO_PLANNER_PLANS_OUT")
	if out == "" {
		t.Skip("GO_PLANNER_PLANS_OUT not set")
	}

	newPlanner := func(variant goPlannerVariant) (*streamingpromql.QueryPlanner, *prometheus.Registry) {
		opts := streamingpromql.NewTestEngineOpts()
		opts.RegisterFlags(flag.NewFlagSet("", flag.PanicOnError))
		opts.EnableSubsetSelectorElimination = variant.SSE
		opts.EnableRangeQueryRangeVectorCommonSubexpressionElimination = variant.RQRV
		reg := prometheus.NewPedanticRegistry()
		opts.CommonOpts.Reg = reg
		planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewStaticQueryPlanVersionProvider(planning.QueryPlanVersion(variant.MaxVersion)))
		require.NoError(t, err)
		return planner, reg
	}

	result := goPlannerPlans{
		StartMs:  0,
		EndMs:    time.Hour.Milliseconds(),
		StepMs:   time.Minute.Milliseconds(),
		Variants: goPlannerVariants,
	}

	ctx := context.Background()
	for _, expr := range goPlannerPlansExpressions(t) {
		for _, instant := range []bool{true, false} {
			timeRange := types.NewRangeQueryTimeRange(timestamp.Time(result.StartMs), timestamp.Time(result.EndMs), time.Minute)
			if instant {
				timeRange = types.NewInstantQueryTimeRange(timestamp.Time(result.EndMs))
			}

			byPlan := map[string]int{}
			for variantIdx, variant := range goPlannerVariants {
				planner, reg := newPlanner(variant)
				entry := goPlannerPlan{Expr: expr, Instant: instant}
				plan, err := planner.NewQueryPlan(ctx, expr, timeRange, streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
				if err != nil {
					entry.Error = err.Error()
				} else {
					encoded, _, err := plan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions())
					require.NoError(t, err)
					bytes, err := encoded.Marshal()
					require.NoError(t, err)
					entry.PlanHex = hex.EncodeToString(bytes)
					entry.Plan = plan.String()
				}

				entry.Metrics = goPlannerPassMetrics(t, reg)
				metricsKey, err := json.Marshal(entry.Metrics)
				require.NoError(t, err)
				key := entry.PlanHex + "\x00" + entry.Error + "\x00" + string(metricsKey)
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

// goPlannerPassMetrics returns the non-zero common subexpression elimination and multi-aggregation
// pass counters, keyed by name and label values.
func goPlannerPassMetrics(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	families, err := reg.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, family := range families {
		name := family.GetName()
		if !strings.HasPrefix(name, "cortex_mimir_query_engine_common_subexpression_elimination_") && !strings.HasPrefix(name, "cortex_mimir_query_engine_multiaggregation_") {
			continue
		}
		for _, metric := range family.GetMetric() {
			key := name
			for _, label := range metric.GetLabel() {
				key += "{" + label.GetName() + "=" + label.GetValue() + "}"
			}
			if value := metric.GetCounter().GetValue(); value != 0 {
				out[key] = value
			}
		}
	}
	return out
}
