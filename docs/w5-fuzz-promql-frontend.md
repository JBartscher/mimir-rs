# W5 fuzz: PromQL engines and query-frontend

`crates/mimir-conformance/tests/w5_fuzz_promql_frontend.rs`, seeded and deterministic.

## What it runs

- `fuzz_promql_classic_vs_mqe_vs_go_seed_{a,b,c}`: 320 queries each over random datasets (NaN, -NaN, +-Inf, -0, StaleNaN,
  float/int/NHCB native histograms, UTF-8 names, empty and sparse series). Rust classic engine is diffed against Go
  Prometheus, Rust MQE against Go MQE, bit-for-bit (`prom-query-exact` in `tests/go-oracle/w5_fuzz_promql.go` ships floats
  as raw IEEE bits, NaN payloads are canonicalised, StaleNaN must never leak).
- `fuzz_promql_math_functions_bit_exact`: every PromQL math function and `^`/`atan2`/`%` over 400 random values per round.
- `fuzz_frontend_sharded_split_cached_equals_unsharded_seed_{a,b}`: the full tripperware with 4 shards, 150s interval
  splitting and an in-memory results cache against the same tripperware with all three off. Each case is sent as a
  miss, a full hit and a shifted (partial hit) window, `Cache-Control: no-store` on a subset. Downstream is a classic
  engine honouring `__query_shard__`, answering in the protobuf format the real querier uses.
- `fuzz_promql_exploratory_sweep` (`W5_SWEEP=n`) and `fuzz_frontend_exploratory_sweep` (`W5_FE_SWEEP=n`): more seeds, off by default.

Allowed differences in the frontend comparison: annotation positions (sharding strips them), operand-order dependent
zero sign and counter-reset-collision warnings, which series pair a duplicate-match error names. Sums that are not
exact under reassociation are compared at 1e-9 relative.

## Bugs found and fixed

- Rust used glibc for sin/cos/tan/asin/acos/atan/atan2/sinh/cosh/tanh/asinh/acosh/atanh/pow, Go uses its own Cephes
  ports: results differed in the last bit. Ported into `mimir_common::math_util` (incl. Payne-Hanek reduction).
- `deg`/`rad` used a float-divided constant instead of Go's exactly rounded constant expression.
- Date functions on NaN/+-Inf/huge samples: Go converts with `int64(x)` (MinInt64 on amd64) and wraps inside
  `time`. New `mimir_common::go_time`.
- `clamp_min`/`clamp_max`/`clamp`: classic engine uses `math.Min/Max` (infinity beats NaN, signed zero), MQE uses
  the builtin min/max (NaN propagates). Both were using `f64::min/max` semantics.
- `FloatHistogram::adjust_counter_reset` checked "receiver unknown" before "other is gauge": sum/avg of
  unknown+gauge histograms lost the gauge hint.
- Classic `topk/bottomk/limitk/limit_ratio` were a sort-based rewrite. Now the exact `container/heap` algorithm with
  `sort.Sort` (pdqsort) for the output order, so ties pick the same series as Go. They also returned before evaluating
  the input when k < 1, dropping its annotations (e.g. `limitk(0, rate(c[5m]))`).
- MQE instant/range `topk/bottomk` used a different sift-down than `container/heap` (wrong tie-breaking) and panicked
  with a subtract overflow on NaN-heavy groups.
- MQE `sum`/`avg` did not `Compact(0)` the resulting histogram.
- MQE `resets()` did not compare the first histogram of the window with itself like upstream.
- MQE `label_replace` with `__name__` as destination only cleared the delayed-name-removal flag on matching series
  (upstream clears it for all) and validated the destination before the regex (upstream: regex first).
- MQE quantile aggregation emitted its parameter warning at plan time instead of in `SeriesMetadata`.
- Histogram `*` and `/` by scalar: classic engine did not compact (Go prom does), MQE compacted (Go MQE does not).
- Classic annotation merge kept the older generic annotation, Go keeps the newer one.
- "incompatible sample types" info lacked the quoted operator (`binary operator "-": histogram - float`).
- Classic `count_values` added the value label after computing the grouping labels; Go adds it first, so
  `without (job)` + `"job"` strips it.
- `absent()` label extraction: empty matcher values must not become labels, and a negative matcher must not poison a
  later equality matcher on the same label (classic and MQE).
- The Go oracle test storage handed out shared histogram pointers that MQE mutates in place, and unsorted series.

## Known open divergences (not fixed here)

All MQE unless noted. Found by the exploratory sweep.

- Many-to-one/one-to-many matching: duplicate series on the "one" side are not always rejected (Rust returns a result,
  Go errors), and when both error the named pair differs.
- `sort*` warning inside step-invariant/subquery contexts: Rust MQE emits "sort is ineffective for range queries", Go
  MQE does not; the frontend split path emits it where the direct run does not.
- Annotations on paths Go short-circuits: "metric might not be a counter" and "conflicting counter resets" are emitted
  by Rust in cases where Go returns an error or an empty result earlier; `absent(<vector op error case>)`.
- Go itself is not deterministic for `topk/limitk` over function output and `count_values` (map iteration), so those
  are compared order-insensitively.
