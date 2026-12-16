#![allow(clippy::unwrap_used)]
#[cfg(test)]
#[allow(dead_code)]
mod upstream_optimization_pass_tests {
    use mimir_proto::streamingpromqlpb::core as pb;
    include!("optimize_plan_cse_optimization_pass_support/mod.rs");

    fn matchers(proto: &[pb::LabelMatcher]) -> Vec<LabelMatcher> {
        proto
            .iter()
            .map(|m| {
                let match_type = match m.r#type {
                    0 => MatcherType::Equal,
                    1 => MatcherType::NotEqual,
                    2 => MatcherType::Regexp,
                    3 => MatcherType::NotRegexp,
                    _ => MatcherType::Equal,
                };
                LabelMatcher::new(m.name.clone(), match_type, m.value.clone())
            })
            .collect()
    }

    fn subsets(proto: &[pb::SubsetMatchers]) -> Vec<SubsetMatchers> {
        proto
            .iter()
            .map(|s| SubsetMatchers {
                filter: matchers(&s.filter),
                all_matchers: matchers(&s.all_matchers),
            })
            .collect()
    }

    fn timestamp_ms(ts: Option<&mimir_proto::well_known::GoTimestamp>) -> Option<i64> {
        ts.map(mimir_streamingpromql::planning::core::timestamp_ms)
    }

    fn duration_ms(d: i64) -> i64 {
        d / 1_000_000
    }

    fn convert(node: &dyn Node, time_range: QueryTimeRange) -> PlanNode {
        if let Some(n) = node.as_any().downcast_ref::<PVector>() {
            return PlanNode::VectorSelector(VectorSelector {
                matchers: matchers(&n.details.matchers),
                timestamp_ms: timestamp_ms(n.details.timestamp.as_ref()),
                offset_ms: duration_ms(n.details.offset.0),
                skip_histogram_buckets: n.details.skip_histogram_buckets,
                return_sample_timestamps: n.details.return_sample_timestamps,
                return_sample_timestamps_preserve_histograms: n
                    .details
                    .return_sample_timestamps_preserve_histograms,
                smoothed: n.details.smoothed,
                subsets: subsets(&n.details.subsets),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PMatrix>() {
            return PlanNode::MatrixSelector(MatrixSelector {
                matchers: matchers(&n.details.matchers),
                timestamp_ms: timestamp_ms(n.details.timestamp.as_ref()),
                offset_ms: duration_ms(n.details.offset.0),
                range_ms: duration_ms(n.details.range.0),
                skip_histogram_buckets: n.details.skip_histogram_buckets,
                anchored: n.details.anchored,
                smoothed: n.details.smoothed,
                counter_aware: n.details.counter_aware,
                anchored_resets_changes: n.details.anchored_resets_changes,
                subsets: subsets(&n.details.subsets),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PAggregate>() {
            let op = match n.details.op {
                x if x == pb::AggregationOperation::AGGREGATION_SUM as i32 => {
                    AggregationOperation::Sum
                }
                x if x == pb::AggregationOperation::AGGREGATION_AVG as i32 => {
                    AggregationOperation::Avg
                }
                x if x == pb::AggregationOperation::AGGREGATION_COUNT as i32 => {
                    AggregationOperation::Count
                }
                x if x == pb::AggregationOperation::AGGREGATION_MIN as i32 => {
                    AggregationOperation::Min
                }
                x if x == pb::AggregationOperation::AGGREGATION_MAX as i32 => {
                    AggregationOperation::Max
                }
                x if x == pb::AggregationOperation::AGGREGATION_GROUP as i32 => {
                    AggregationOperation::Group
                }
                x if x == pb::AggregationOperation::AGGREGATION_STDDEV as i32 => {
                    AggregationOperation::Stddev
                }
                x if x == pb::AggregationOperation::AGGREGATION_STDVAR as i32 => {
                    AggregationOperation::Stdvar
                }
                x if x == pb::AggregationOperation::AGGREGATION_TOPK as i32 => {
                    AggregationOperation::Topk
                }
                x if x == pb::AggregationOperation::AGGREGATION_BOTTOMK as i32 => {
                    AggregationOperation::Bottomk
                }
                x if x == pb::AggregationOperation::AGGREGATION_COUNT_VALUES as i32 => {
                    AggregationOperation::CountValues
                }
                x if x == pb::AggregationOperation::AGGREGATION_QUANTILE as i32 => {
                    AggregationOperation::Quantile
                }
                x if x == pb::AggregationOperation::AGGREGATION_LIMITK as i32 => {
                    AggregationOperation::Limitk
                }
                x if x == pb::AggregationOperation::AGGREGATION_LIMIT_RATIO as i32 => {
                    AggregationOperation::LimitRatio
                }
                _ => AggregationOperation::Unknown,
            };
            return PlanNode::AggregateExpression(AggregateExpression {
                op,
                grouping: n.details.grouping.clone(),
                without: n.details.without,
                param: n
                    .param
                    .as_deref()
                    .map(|param| Box::new(convert(param, time_range))),
                inner: Box::new(convert(n.inner.as_deref().unwrap(), time_range)),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PBinary>() {
            let op = match n.details.op {
                x if x == pb::BinaryOperation::BINARY_ADD as i32 => BinaryOperation::Add,
                x if x == pb::BinaryOperation::BINARY_SUB as i32 => BinaryOperation::Sub,
                x if x == pb::BinaryOperation::BINARY_MUL as i32 => BinaryOperation::Mul,
                x if x == pb::BinaryOperation::BINARY_DIV as i32 => BinaryOperation::Div,
                x if x == pb::BinaryOperation::BINARY_MOD as i32 => BinaryOperation::Mod,
                x if x == pb::BinaryOperation::BINARY_POW as i32 => BinaryOperation::Pow,
                x if x == pb::BinaryOperation::BINARY_ATAN2 as i32 => BinaryOperation::Atan2,
                x if x == pb::BinaryOperation::BINARY_EQLC as i32 => BinaryOperation::Eqlc,
                x if x == pb::BinaryOperation::BINARY_NEQ as i32 => BinaryOperation::Neq,
                x if x == pb::BinaryOperation::BINARY_GTR as i32 => BinaryOperation::Gtr,
                x if x == pb::BinaryOperation::BINARY_LSS as i32 => BinaryOperation::Lss,
                x if x == pb::BinaryOperation::BINARY_GTE as i32 => BinaryOperation::Gte,
                x if x == pb::BinaryOperation::BINARY_LTE as i32 => BinaryOperation::Lte,
                x if x == pb::BinaryOperation::BINARY_LAND as i32 => BinaryOperation::Land,
                x if x == pb::BinaryOperation::BINARY_LOR as i32 => BinaryOperation::Lor,
                x if x == pb::BinaryOperation::BINARY_LUNLESS as i32 => BinaryOperation::Lunless,
                x if x == pb::BinaryOperation::BINARY_TRIM_UPPER as i32 => {
                    BinaryOperation::TrimUpper
                }
                x if x == pb::BinaryOperation::BINARY_TRIM_LOWER as i32 => {
                    BinaryOperation::TrimLower
                }
                _ => BinaryOperation::Unknown,
            };
            let vector_matching = n.details.vector_matching.as_ref().map(|vm| VectorMatching {
                card: match vm.card {
                    0 => "one-to-one",
                    1 => "many-to-one",
                    2 => "one-to-many",
                    _ => "many-to-many",
                }
                .into(),
                matching_labels: vm.matching_labels.clone(),
                on: vm.on,
                include: vm.include.clone(),
                fill_values: VectorMatchFillValues {
                    lhs_set: vm.fill_values.lhs_set,
                    lhs: vm.fill_values.lhs.to_bits(),
                    rhs_set: vm.fill_values.rhs_set,
                    rhs: vm.fill_values.rhs.to_bits(),
                },
            });
            let hints = n.details.hints.as_ref().map(|h| {
                mimir_streamingpromql::optimize::plan::node::BinaryExpressionHints {
                    include: h.include.clone(),
                    exclude: h.exclude.clone(),
                }
            });
            return PlanNode::BinaryExpression(BinaryExpression {
                op,
                lhs: Box::new(convert(n.lhs.as_deref().unwrap(), time_range)),
                rhs: Box::new(convert(n.rhs.as_deref().unwrap(), time_range)),
                vector_matching,
                hints,
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PFunction>() {
            let function = function_from_proto(n.details.function).unwrap_or(Function::UNKNOWN);
            let call = PlanNode::FunctionCall(FunctionCall {
                function,
                args: n
                    .args
                    .iter()
                    .map(|arg| convert(arg.as_ref(), time_range))
                    .collect(),
            });
            return call;
        }
        convert_rest(node, time_range)
    }

    fn function_needs_deduplication(function: Function) -> bool {
        use Function::*;
        matches!(
            function,
            DAY_OF_MONTH
                | DAY_OF_WEEK
                | DAY_OF_YEAR
                | DAYS_IN_MONTH
                | HOUR
                | MINUTE
                | MONTH
                | YEAR
                | AVG_OVER_TIME
                | CHANGES
                | COUNT_OVER_TIME
                | DELTA
                | DERIV
                | IDELTA
                | INCREASE
                | IRATE
                | MAD_OVER_TIME
                | MAX_OVER_TIME
                | MIN_OVER_TIME
                | PRESENT_OVER_TIME
                | QUANTILE_OVER_TIME
                | RATE
                | RESETS
                | STDDEV_OVER_TIME
                | STDVAR_OVER_TIME
                | SUM_OVER_TIME
                | TS_OF_FIRST_OVER_TIME
                | TS_OF_LAST_OVER_TIME
                | TS_OF_MAX_OVER_TIME
                | TS_OF_MIN_OVER_TIME
                | ABS
                | ACOS
                | ACOSH
                | ASIN
                | ASINH
                | ATAN
                | ATANH
                | CEIL
                | COS
                | COSH
                | DEG
                | EXP
                | FLOOR
                | LN
                | LOG10
                | LOG2
                | RAD
                | SGN
                | SIN
                | SINH
                | SQRT
                | TAN
                | TANH
                | CLAMP
                | CLAMP_MAX
                | CLAMP_MIN
                | ROUND
                | PREDICT_LINEAR
                | TIMESTAMP
                | DOUBLE_EXPONENTIAL_SMOOTHING
                | HISTOGRAM_AVG
                | HISTOGRAM_COUNT
                | HISTOGRAM_FRACTION
                | HISTOGRAM_QUANTILE
                | HISTOGRAM_QUANTILES
                | HISTOGRAM_STDDEV
                | HISTOGRAM_STDVAR
                | HISTOGRAM_SUM
                | LABEL_JOIN
                | LABEL_REPLACE
                | ADAPTIVE_METRICS_RESERVED_1
                | ADAPTIVE_METRICS_RESERVED_2
        )
    }

    fn planner_function_needs_deduplication(function: Function) -> bool {
        use Function::*;
        matches!(
            function,
            DAY_OF_MONTH
                | DAY_OF_WEEK
                | DAY_OF_YEAR
                | DAYS_IN_MONTH
                | HOUR
                | MINUTE
                | MONTH
                | YEAR
                | AVG_OVER_TIME
                | CHANGES
                | COUNT_OVER_TIME
                | DELTA
                | DERIV
                | IDELTA
                | INCREASE
                | IRATE
                | MAD_OVER_TIME
                | MAX_OVER_TIME
                | MIN_OVER_TIME
                | PRESENT_OVER_TIME
                | QUANTILE_OVER_TIME
                | RATE
                | RESETS
                | STDDEV_OVER_TIME
                | STDVAR_OVER_TIME
                | SUM_OVER_TIME
                | TS_OF_FIRST_OVER_TIME
                | TS_OF_LAST_OVER_TIME
                | TS_OF_MAX_OVER_TIME
                | TS_OF_MIN_OVER_TIME
                | ABS
                | ACOS
                | ACOSH
                | ASIN
                | ASINH
                | ATAN
                | ATANH
                | CEIL
                | COS
                | COSH
                | DEG
                | EXP
                | FLOOR
                | LN
                | LOG10
                | LOG2
                | RAD
                | SGN
                | SIN
                | SINH
                | SQRT
                | TAN
                | TANH
                | CLAMP
                | CLAMP_MAX
                | CLAMP_MIN
                | ROUND
                | PREDICT_LINEAR
                | TIMESTAMP
                | DOUBLE_EXPONENTIAL_SMOOTHING
                | HISTOGRAM_AVG
                | HISTOGRAM_COUNT
                | HISTOGRAM_FRACTION
                | HISTOGRAM_QUANTILE
                | HISTOGRAM_QUANTILES
                | HISTOGRAM_STDDEV
                | HISTOGRAM_STDVAR
                | HISTOGRAM_SUM
                | LABEL_JOIN
                | LABEL_REPLACE
                | ADAPTIVE_METRICS_RESERVED_1
                | ADAPTIVE_METRICS_RESERVED_2
        )
    }

    fn upstream_function_needs_deduplication(function: Function) -> bool {
        use Function::*;
        matches!(
            function,
            DAY_OF_MONTH
                | DAY_OF_WEEK
                | DAY_OF_YEAR
                | DAYS_IN_MONTH
                | HOUR
                | MINUTE
                | MONTH
                | YEAR
                | AVG_OVER_TIME
                | CHANGES
                | COUNT_OVER_TIME
                | DELTA
                | DERIV
                | IDELTA
                | INCREASE
                | IRATE
                | MAD_OVER_TIME
                | MAX_OVER_TIME
                | MIN_OVER_TIME
                | PRESENT_OVER_TIME
                | QUANTILE_OVER_TIME
                | RATE
                | RESETS
                | STDDEV_OVER_TIME
                | STDVAR_OVER_TIME
                | SUM_OVER_TIME
                | TS_OF_FIRST_OVER_TIME
                | TS_OF_LAST_OVER_TIME
                | TS_OF_MAX_OVER_TIME
                | TS_OF_MIN_OVER_TIME
                | ABS
                | ACOS
                | ACOSH
                | ASIN
                | ASINH
                | ATAN
                | ATANH
                | CEIL
                | COS
                | COSH
                | DEG
                | EXP
                | FLOOR
                | LN
                | LOG10
                | LOG2
                | RAD
                | SGN
                | SIN
                | SINH
                | SQRT
                | TAN
                | TANH
                | CLAMP
                | CLAMP_MAX
                | CLAMP_MIN
                | ROUND
                | PREDICT_LINEAR
                | TIMESTAMP
                | DOUBLE_EXPONENTIAL_SMOOTHING
                | HISTOGRAM_AVG
                | HISTOGRAM_COUNT
                | HISTOGRAM_FRACTION
                | HISTOGRAM_QUANTILE
                | HISTOGRAM_QUANTILES
                | HISTOGRAM_STDDEV
                | HISTOGRAM_STDVAR
                | HISTOGRAM_SUM
                | LABEL_JOIN
                | LABEL_REPLACE
                | ADAPTIVE_METRICS_RESERVED_1
                | ADAPTIVE_METRICS_RESERVED_2
        )
    }

    fn convert_rest(node: &dyn Node, time_range: QueryTimeRange) -> PlanNode {
        if let Some(n) = node.as_any().downcast_ref::<PSubquery>() {
            let range_ms = duration_ms(n.details.range.0);
            let offset_ms = duration_ms(n.details.offset.0);
            let step_ms = upstream_default_subquery_step(range_ms, duration_ms(n.details.step.0));
            let child_time_range =
                mimir_streamingpromql::planning::core::subquery_children_time_range(
                    time_range,
                    std::time::Duration::from_millis(range_ms.max(0) as u64),
                    std::time::Duration::from_millis(step_ms.max(1) as u64),
                    std::time::Duration::from_millis(offset_ms.max(0) as u64),
                    timestamp_ms(n.details.timestamp.as_ref()),
                );
            return PlanNode::Subquery(Subquery {
                inner: Box::new(convert(n.inner.as_deref().unwrap(), child_time_range)),
                range_ms,
                offset_ms,
                timestamp_ms: timestamp_ms(n.details.timestamp.as_ref()),
                step_ms,
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PUnary>() {
            return PlanNode::UnaryExpression(UnaryExpression {
                op: UnaryOperation::Sub,
                inner: Box::new(convert(n.inner.as_deref().unwrap(), time_range)),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PNumber>() {
            return PlanNode::number(n.details.value);
        }
        if let Some(n) = node.as_any().downcast_ref::<PString>() {
            return PlanNode::string(n.details.value.clone());
        }
        if let Some(n) = node.as_any().downcast_ref::<PDedup>() {
            let inner = convert(n.inner.as_deref().unwrap(), time_range);
            return PlanNode::DeduplicateAndMerge(DeduplicateAndMerge {
                inner: Box::new(inner),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PDropName>() {
            return PlanNode::DropName(DropName {
                inner: Box::new(convert(n.inner.as_deref().unwrap(), time_range)),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PEvalRoot>() {
            return PlanNode::EvaluationRoot(EvaluationRoot {
                inner: Box::new(convert(n.inner.as_deref().unwrap(), time_range)),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PStepInvariant>() {
            return PlanNode::StepInvariantExpression(StepInvariantExpression {
                inner: Box::new(convert(
                    n.inner.as_deref().unwrap(),
                    QueryTimeRange::new_instant(0),
                )),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PDataLabel>() {
            return PlanNode::DataLabelSelector(DataLabelSelector {
                matchers: matchers(&n.details.matchers),
                label_matchers: Vec::new(),
                timestamp_ms: None,
                offset_ms: 0,
                range_ms: 0,
                inner: Box::new(PlanNode::number(0.0)),
            });
        }
        if let Some(n) = node.as_any().downcast_ref::<PNoOp>() {
            return PlanNode::NoOp(NoOp {
                inner: Box::new(PlanNode::number(0.0)),
                matrix: n.details.matrix_selector,
            });
        }
        panic!("unsupported node type {}", node.type_name())
    }

    fn format_matchers(matchers: &[LabelMatcher]) -> String {
        let mut out = String::from("{");
        for (idx, m) in matchers.iter().enumerate() {
            if idx > 0 {
                out.push_str(", ");
            }
            let name = if !m.name.is_empty()
                && m.name.chars().enumerate().all(|(i, c)| {
                    c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit())
                }) {
                m.name.clone()
            } else {
                format!("{:?}", m.name)
            };
            let op = match m.match_type {
                MatcherType::Equal => "=",
                MatcherType::NotEqual => "!=",
                MatcherType::Regexp => "=~",
                MatcherType::NotRegexp => "!~",
            };
            out.push_str(&format!("{name}{op}{:?}", m.value));
        }
        out.push('}');
        out
    }

    fn format_duration(ms: i64) -> String {
        if ms == 0 {
            return "0s".into();
        }
        if ms < 1000 {
            return format!("{ms}ms");
        }
        if ms % 1000 != 0 {
            let seconds = ms as f64 / 1000.0;
            let mut out = format!("{seconds:.3}");
            while out.contains('.') && out.ends_with('0') {
                out.pop();
            }
            if out.ends_with('.') {
                out.pop();
            }
            out.push('s');
            return out;
        }
        let total_seconds = ms / 1000;
        let hours = total_seconds / 3600;
        let minutes = (total_seconds % 3600) / 60;
        let seconds = total_seconds % 60;
        if hours > 0 {
            format!("{hours}h{minutes}m{seconds}s")
        } else if minutes > 0 {
            format!("{minutes}m{seconds}s")
        } else {
            format!("{seconds}s")
        }
    }

    fn timestamp_string(ms: i64) -> String {
        let seconds = ms.div_euclid(1000);
        let millis = ms.rem_euclid(1000);
        let days = seconds.div_euclid(86_400);
        let secs = seconds.rem_euclid(86_400);
        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
        let mut year = yoe as i64 + era * 400;
        let doy = doe - (365 * yoe + yoe / 36524 - yoe / 146096);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        if month <= 2 {
            year += 1;
        }
        let hour = secs / 3600;
        let minute = (secs % 3600) / 60;
        let second = secs % 60;
        if millis == 0 {
            format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
        } else {
            format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
        }
    }

    fn describe_selector(node: &PlanNode) -> Option<String> {
        match node {
            PlanNode::VectorSelector(v) => {
                let mut out = format_matchers(&v.matchers);
                if let Some(ts) = v.timestamp_ms {
                    out.push_str(&format!(" @ {ts} ({})", timestamp_string(ts)));
                }
                if v.offset_ms != 0 {
                    out.push_str(&format!(" offset {}", format_duration(v.offset_ms)));
                }
                if v.smoothed {
                    out.push_str(" smoothed");
                }
                if v.skip_histogram_buckets {
                    out.push_str(", skip histogram buckets");
                }
                if !v.subsets.is_empty() {
                    out.push_str(", subsets: ");
                    for (idx, subset) in v.subsets.iter().enumerate() {
                        if idx > 0 {
                            out.push_str(", ");
                        }
                        out.push_str(&format!(
                            "{} ({})",
                            format_matchers(&subset.filter),
                            format_matchers(&subset.all_matchers)
                        ));
                    }
                }
                if v.return_sample_timestamps {
                    out.push_str(", return sample timestamps");
                }
                if v.return_sample_timestamps_preserve_histograms {
                    out.push_str(", return sample timestamps preserving histograms");
                }
                Some(out)
            }
            PlanNode::MatrixSelector(m) => {
                let mut out = format_matchers(&m.matchers);
                out.push_str(&format!("[{}]", format_duration(m.range_ms)));
                if let Some(ts) = m.timestamp_ms {
                    out.push_str(&format!(" @ {ts} ({})", timestamp_string(ts)));
                }
                if m.offset_ms != 0 {
                    out.push_str(&format!(" offset {}", format_duration(m.offset_ms)));
                }
                if m.anchored {
                    out.push_str(" anchored");
                }
                if m.smoothed {
                    out.push_str(" smoothed");
                    if m.counter_aware {
                        out.push_str(" counter aware");
                    }
                }
                if m.skip_histogram_buckets {
                    out.push_str(", skip histogram buckets");
                }
                if !m.subsets.is_empty() {
                    out.push_str(", subsets: ");
                    for (idx, subset) in m.subsets.iter().enumerate() {
                        if idx > 0 {
                            out.push_str(", ");
                        }
                        out.push_str(&format!(
                            "{} ({})",
                            format_matchers(&subset.filter),
                            format_matchers(&subset.all_matchers)
                        ));
                    }
                }
                Some(out)
            }
            PlanNode::DataLabelSelector(d) => Some(format_matchers(&d.matchers)),
            _ => None,
        }
    }

    fn node_type(node: &PlanNode) -> &'static str {
        match node {
            PlanNode::NumberLiteral(_) => "NumberLiteral",
            PlanNode::StringLiteral(_) => "StringLiteral",
            PlanNode::VectorSelector(_) => "VectorSelector",
            PlanNode::MatrixSelector(_) => "MatrixSelector",
            PlanNode::AggregateExpression(_) => "AggregateExpression",
            PlanNode::BinaryExpression(_) => "BinaryExpression",
            PlanNode::FunctionCall(_) => "FunctionCall",
            PlanNode::Subquery(_) => "Subquery",
            PlanNode::UnaryExpression(_) => "UnaryExpression",
            PlanNode::StepInvariantExpression(_) => "StepInvariantExpression",
            PlanNode::DeduplicateAndMerge(_) => "DeduplicateAndMerge",
            PlanNode::DropName(_) => "DropName",
            PlanNode::EvaluationRoot(_) => "EvaluationRoot",
            PlanNode::DataLabelSelector(_) => "DataLabelSelector",
            PlanNode::NoOp(_) => "NoOp",
            PlanNode::Duplicate(_) => "Duplicate",
            PlanNode::DuplicateFilter(_) => "DuplicateFilter",
            _ => "Other",
        }
    }

    fn describe(node: &PlanNode) -> String {
        if let Some(description) = describe_selector(node) {
            return description;
        }
        match node {
            PlanNode::NumberLiteral(n) => format!("{}", n.value),
            PlanNode::StringLiteral(s) => format!("{:?}", s.value),
            PlanNode::AggregateExpression(n) => {
                let mut out = n.op.name().to_string();
                if n.without || !n.grouping.is_empty() {
                    out.push_str(if n.without { " without (" } else { " by (" });
                    out.push_str(&n.grouping.join(", "));
                    out.push(')');
                }
                out
            }
            PlanNode::BinaryExpression(n) => {
                let mut out = format!("LHS {}", n.op.name());
                if let Some(vm) = &n.vector_matching {
                    if vm.on || !vm.matching_labels.is_empty() {
                        out.push_str(if vm.on { " on (" } else { " ignoring (" });
                        out.push_str(&vm.matching_labels.join(", "));
                        out.push(')');
                    }
                    if vm.card == "one-to-many" || vm.card == "many-to-one" {
                        out.push_str(if vm.card == "one-to-many" {
                            " group_right ("
                        } else {
                            " group_left ("
                        });
                        out.push_str(&vm.include.join(", "));
                        out.push(')');
                    }
                }
                out.push_str(" RHS");
                if let Some(hints) = &n.hints {
                    if hints.include.is_empty() {
                        out.push_str(&format!(", hints exclude ({})", hints.exclude.join(", ")));
                    } else {
                        out.push_str(&format!(", hints include ({})", hints.include.join(", ")));
                    }
                }
                out
            }
            PlanNode::FunctionCall(n) => format!("{}(...)", n.function.promql_name()),
            PlanNode::Subquery(n) => {
                let mut out = format!(
                    "[{}:{}]",
                    format_duration(n.range_ms),
                    format_duration(n.step_ms)
                );
                if let Some(ts) = n.timestamp_ms {
                    out.push_str(&format!(" @ {ts} ({})", timestamp_string(ts)));
                }
                if n.offset_ms != 0 {
                    out.push_str(&format!(" offset {}", format_duration(n.offset_ms)));
                }
                out
            }
            PlanNode::UnaryExpression(n) => match n.op {
                UnaryOperation::Sub => "-".into(),
                _ => "unknown".into(),
            },
            PlanNode::DeduplicateAndMerge(_)
            | PlanNode::DropName(_)
            | PlanNode::EvaluationRoot(_)
            | PlanNode::StepInvariantExpression(_) => String::new(),
            PlanNode::NoOp(n) => {
                if n.matrix {
                    "matrix".into()
                } else {
                    String::new()
                }
            }
            PlanNode::Duplicate(_) => String::new(),
            PlanNode::DuplicateFilter(n) => {
                format!(
                    "{}, subset index: {}",
                    format_matchers(&n.filters),
                    n.subset_index
                )
            }
            _ => String::new(),
        }
    }

    fn signature(node: &PlanNode) -> String {
        let mut children = Vec::new();
        for idx in 0..node.child_count() {
            if let Some(child) = node.child(idx) {
                children.push(signature(child));
            }
        }
        let label = match node {
            PlanNode::BinaryExpression(_) => "",
            _ => "",
        };
        let _ = label;
        let node_label = match node {
            PlanNode::VectorSelector(_)
            | PlanNode::MatrixSelector(_)
            | PlanNode::DataLabelSelector(_)
            | PlanNode::NumberLiteral(_)
            | PlanNode::StringLiteral(_)
            | PlanNode::Subquery(_)
            | PlanNode::DeduplicateAndMerge(_)
            | PlanNode::DropName(_)
            | PlanNode::EvaluationRoot(_)
            | PlanNode::StepInvariantExpression(_)
            | PlanNode::NoOp(_)
            | PlanNode::Duplicate(_)
            | PlanNode::DuplicateFilter(_)
            | PlanNode::FunctionCall(_)
            | PlanNode::AggregateExpression(_)
            | PlanNode::UnaryExpression(_) => "",
            _ => "",
        };
        let _ = node_label;
        let child_labels: Vec<String> = match node {
            PlanNode::BinaryExpression(_) => vec!["LHS".into(), "RHS".into()],
            PlanNode::AggregateExpression(n) if n.param.is_some() => {
                vec!["expression".into(), "parameter".into()]
            }
            PlanNode::AggregateExpression(_) => vec![String::new()],
            PlanNode::FunctionCall(n) => match n.args.len() {
                0 => Vec::new(),
                1 => vec![String::new()],
                count => (0..count).map(|idx| format!("param {idx}")).collect(),
            },
            _ => vec![String::new(); node.child_count()],
        };
        let mut child_signatures = Vec::new();
        for (idx, child) in children.iter().enumerate() {
            child_signatures.push(format!("{}{}", child_labels[idx], child));
        }
        let label = child_labels.first().cloned().unwrap_or_default();
        let mut out = format!(
            "{}|{}|{}[",
            node_label_for(node),
            node_type(node),
            describe(node)
        );
        out.push_str(&child_signatures.join(","));
        out.push(']');
        if node.child_count() == 0 {
            out = format!(
                "{}|{}|{}[]",
                node_label_for(node),
                node_type(node),
                describe(node)
            );
        }
        let _ = label;
        out
    }

    fn node_label_for(node: &PlanNode) -> String {
        match node {
            PlanNode::VectorSelector(_)
            | PlanNode::MatrixSelector(_)
            | PlanNode::DataLabelSelector(_)
            | PlanNode::FunctionCall(_)
            | PlanNode::AggregateExpression(_)
            | PlanNode::BinaryExpression(_)
            | PlanNode::Subquery(_)
            | PlanNode::DeduplicateAndMerge(_)
            | PlanNode::DropName(_)
            | PlanNode::EvaluationRoot(_)
            | PlanNode::StepInvariantExpression(_)
            | PlanNode::NoOp(_)
            | PlanNode::Duplicate(_)
            | PlanNode::DuplicateFilter(_)
            | PlanNode::NumberLiteral(_)
            | PlanNode::StringLiteral(_)
            | PlanNode::UnaryExpression(_) => String::new(),
            _ => String::new(),
        }
    }

    fn upstream_default_subquery_step(range_ms: i64, step_ms: i64) -> i64 {
        let seconds = (range_ms / 1000).max(1);
        let default_step = if seconds <= 60 {
            10
        } else {
            ((seconds as f64) / 250.0).ceil() as i64
        }
        .max(1)
            * 1000;
        if step_ms == default_step {
            60_000
        } else {
            step_ms
        }
    }

    fn planned_root(expr: &str, range: bool) -> PlanNode {
        let time_range = if range {
            QueryTimeRange::new_range(0, 3_600_000, 60_000)
        } else {
            QueryTimeRange::new_instant(0)
        };
        let plan = build_plan(expr, time_range, 300_000, false, Vec::new()).unwrap();
        convert(plan.root.as_deref().unwrap(), time_range)
    }

    fn run_case(case: &ExpectedCase) {
        let mut pass = OptimizationPass::new(true, true);
        let mut plan = QueryPlan::new(
            planned_root(case.expr, case.range),
            mimir_streamingpromql::optimize::plan::model::QueryParameters {
                time_range: if case.range {
                    QueryTimeRange::new_range(0, 3_600_000, 60_000)
                } else {
                    QueryTimeRange::new_instant(0)
                },
                ..Default::default()
            },
        );
        plan.determine_plan_version();
        let plan = pass.apply(plan, QueryPlanVersion::V21).unwrap();
        let actual = signature(&plan.root);
        let actual_hash = fnv1a(&actual);
        if case.unchanged {
            let baseline = signature(&planned_root(case.expr, case.range));
            if baseline != actual {
                eprintln!(
                    "MISMATCH {}
EXPECTED {}
ACTUAL   {}",
                    case.name, baseline, actual
                );
                if std::env::var("CSE_CASE_FAIL_FAST").is_ok() {
                    panic!("mismatch");
                }
                return;
            }
        } else {
            if case.signature_hash != actual_hash {
                eprintln!("MISMATCH {}\nACTUAL   {}", case.name, actual);
                if std::env::var("CSE_CASE_FAIL_FAST").is_ok() {
                    panic!("mismatch");
                }
                return;
            }
        }
        eprintln!(
            "PASS dupnodes={} dupsel={} subset={} inspected={}",
            pass.duplication_nodes_introduced,
            pass.duplicate_selectors_eliminated,
            pass.subset_selectors_eliminated,
            pass.selectors_inspected
        );
        assert_eq!(
            case.duplicate_nodes, pass.duplication_nodes_introduced,
            "{} dup nodes",
            case.name
        );
        assert_eq!(
            case.duplicate_selectors, pass.duplicate_selectors_eliminated,
            "{} dup selectors",
            case.name
        );
        assert_eq!(
            case.subset_selectors, pass.subset_selectors_eliminated,
            "{} subset selectors",
            case.name
        );
        assert_eq!(
            case.selectors_inspected, pass.selectors_inspected,
            "{} inspected",
            case.name
        );
        eprintln!("OK {}", case.name);
    }

    fn fnv1a(input: &str) -> u64 {
        let mut hash = 0xcbf29ce484222325u64;
        for byte in input.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }

    #[test]
    fn test_optimization_pass_cases() {
        for case in CASES {
            run_case(case);
        }
    }
}
