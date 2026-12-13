// Generates go_counter_reset_hints.json: the counter reset hint and collision flag Prometheus'
// FloatHistogram.Add, Sub and KahanAdd (model/histogram/float_histogram.go, adjustCounterReset)
// produce for every pair of hints, and the hint of KahanAdd's compensation histogram, with and
// without a caller-provided one. From the Mimir v3.2.5 checkout (vendored Prometheus), with
// overlay.json mapping pkg/streamingpromql/types/go_counter_reset_hints_test.go to this file:
//
//	GO_COUNTER_RESET_HINTS_OUT=$PWD/go_counter_reset_hints.json go test -overlay overlay.json -run TestGenerateGoCounterResetHints ./pkg/streamingpromql/types/
package types_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/stretchr/testify/require"
)

type goCounterResetHintCase struct {
	Op             string `json:"op"`
	Receiver       int    `json:"receiver"`
	Other          int    `json:"other"`
	Compensation   *int   `json:"compensation,omitempty"`
	Result         int    `json:"result"`
	ResultComp     *int   `json:"result_compensation,omitempty"`
	Collision      bool   `json:"collision"`
}

var goCounterResetHints = []histogram.CounterResetHint{histogram.UnknownCounterReset, histogram.CounterReset, histogram.NotCounterReset, histogram.GaugeType}

func goCounterResetHintHistogram(hint histogram.CounterResetHint) *histogram.FloatHistogram {
	return &histogram.FloatHistogram{
		CounterResetHint: hint,
		Schema:           0,
		ZeroThreshold:    0.001,
		ZeroCount:        1,
		Count:            4,
		Sum:              10,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []float64{1, 2},
	}
}

func TestGenerateGoCounterResetHints(t *testing.T) {
	out := os.Getenv("GO_COUNTER_RESET_HINTS_OUT")
	if out == "" {
		t.Skip("GO_COUNTER_RESET_HINTS_OUT not set")
	}

	var cases []goCounterResetHintCase
	for _, receiver := range goCounterResetHints {
		for _, other := range goCounterResetHints {
			for _, op := range []string{"add", "sub"} {
				h := goCounterResetHintHistogram(receiver)
				var collision bool
				var err error
				if op == "add" {
					_, collision, _, err = h.Add(goCounterResetHintHistogram(other))
				} else {
					_, collision, _, err = h.Sub(goCounterResetHintHistogram(other))
				}
				require.NoError(t, err)
				cases = append(cases, goCounterResetHintCase{Op: op, Receiver: int(receiver), Other: int(other), Result: int(h.CounterResetHint), Collision: collision})
			}

			h := goCounterResetHintHistogram(receiver)
			c, collision, _, err := h.KahanAdd(goCounterResetHintHistogram(other), nil)
			require.NoError(t, err)
			resultComp := int(c.CounterResetHint)
			cases = append(cases, goCounterResetHintCase{Op: "kahan_add", Receiver: int(receiver), Other: int(other), Result: int(h.CounterResetHint), ResultComp: &resultComp, Collision: collision})

			for _, compensation := range goCounterResetHints {
				h := goCounterResetHintHistogram(receiver)
				comp := goCounterResetHintHistogram(compensation)
				c, collision, _, err := h.KahanAdd(goCounterResetHintHistogram(other), comp)
				require.NoError(t, err)
				compHint, resultComp := int(compensation), int(c.CounterResetHint)
				cases = append(cases, goCounterResetHintCase{Op: "kahan_add", Receiver: int(receiver), Other: int(other), Compensation: &compHint, Result: int(h.CounterResetHint), ResultComp: &resultComp, Collision: collision})
			}
		}
	}

	encoded, err := json.MarshalIndent(cases, "", " ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, append(encoded, '\n'), 0o644))
}
