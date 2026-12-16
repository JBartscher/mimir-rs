#![allow(clippy::unwrap_used)]
#![allow(dead_code, unused_imports)]
include!("optimize_plan_cse_tests_support/mod.rs");

#[cfg(test)]
mod optimization_pass_tests {
    use super::*;
    use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::optimization_pass::{
        is_safe_to_apply_filtering_after, is_safe_to_apply_filtering_after_function_call,
        selectors_are_duplicate_or_subset, should_skip_child, SelectorRelationship,
        SharedSelectorGroup,
    };
    use mimir_streamingpromql::optimize::plan::kinds::Function;
    use mimir_streamingpromql::optimize::plan::model::{MatcherType, METRIC_NAME_LABEL};
    use mimir_streamingpromql::optimize::plan::node::{
        AggregateExpression, DeduplicateAndMerge, FunctionCall, PlanNode,
        SplitFunctionCall, StringLiteral, UnaryExpression,
    };
    use mimir_streamingpromql::optimize::plan::kinds::{
        AggregationOperation, BinaryOperation, UnaryOperation,
    };

    fn matcher(name: &str, match_type: MatcherType, value: &str) -> LabelMatcher {
        LabelMatcher::new(name, match_type, value)
    }

    fn group_with_filters(filters: Vec<Vec<LabelMatcher>>) -> SharedSelectorGroup {
        SharedSelectorGroup {
            paths: vec![Vec::new(); filters.len()],
            filters: Some(filters),
        }
    }

    fn group_with_filter(name: &str) -> SharedSelectorGroup {
        group_with_filters(vec![vec![matcher(name, MatcherType::Equal, "foo")]])
    }

    fn group_without_filters() -> SharedSelectorGroup {
        SharedSelectorGroup::default()
    }

    fn aggregate(grouping: &[&str], without: bool) -> PlanNode {
        PlanNode::AggregateExpression(AggregateExpression {
            op: AggregationOperation::Sum,
            grouping: grouping.iter().map(|label| (*label).to_string()).collect(),
            without,
            param: None,
            inner: Box::new(PlanNode::vector_selector(vec![])),
        })
    }

    fn function_call(function: Function, args: Vec<PlanNode>) -> PlanNode {
        PlanNode::FunctionCall(FunctionCall { function, args })
    }

    fn string_literal(value: &str) -> PlanNode {
        PlanNode::StringLiteral(StringLiteral {
            value: value.to_string(),
        })
    }

    // Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestShouldSkipChild
    #[test]
    fn test_should_skip_child() {
        let info = function_call(Function::INFO, vec![]);
        assert!(!should_skip_child(&info, 0));
        assert!(should_skip_child(&info, 1));
        let rate = function_call(Function::RATE, vec![]);
        assert!(!should_skip_child(&rate, 0));
        assert!(!should_skip_child(&rate, 1));
        let vector = PlanNode::vector_selector(vec![]);
        assert!(!should_skip_child(&vector, 0));
    }

    // Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestSelectorsAreDuplicateOrSubset
    #[test]
    fn test_selectors_are_duplicate_or_subset() {
        struct Case {
            first: Vec<LabelMatcher>,
            second: Vec<LabelMatcher>,
            expected: SelectorRelationship,
            subset: Vec<LabelMatcher>,
        }
        let equal = |name: &str, value: &str| matcher(name, MatcherType::Equal, value);
        let regex = |name: &str, value: &str| matcher(name, MatcherType::Regexp, value);
        let not_regex = |name: &str, value: &str| matcher(name, MatcherType::NotRegexp, value);
        let not_equal = |name: &str, value: &str| matcher(name, MatcherType::NotEqual, value);
        let cases = vec![
            Case {
                first: vec![],
                second: vec![],
                expected: SelectorRelationship::ExactDuplicateSelectors,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar")],
                second: vec![equal("foo", "bar")],
                expected: SelectorRelationship::ExactDuplicateSelectors,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar"), equal("baz", "qux")],
                second: vec![equal("foo", "bar"), equal("baz", "qux")],
                expected: SelectorRelationship::ExactDuplicateSelectors,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar")],
                second: vec![equal("foo", "baz")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar")],
                second: vec![equal("baz", "bar")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar")],
                second: vec![not_equal("foo", "bar")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar")],
                second: vec![not_equal("baz", "qux")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar"), equal("baz", "qux")],
                second: vec![equal("foo", "bar"), equal("baz", "bar")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![equal("foo", "bar")],
                second: vec![equal("bar", "abc"), equal("baz", "qux")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![equal("b", "1"), equal("d", "3")],
                second: vec![equal("a", "0"), equal("b", "1"), equal("d", "3")],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![equal("a", "0")],
            },
            Case {
                first: vec![equal("b", "1"), equal("d", "3")],
                second: vec![equal("b", "1"), equal("c", "2"), equal("d", "3")],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![equal("c", "2")],
            },
            Case {
                first: vec![equal("b", "1"), equal("d", "3")],
                second: vec![equal("b", "1"), equal("d", "3"), equal("e", "4")],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![equal("e", "4")],
            },
            Case {
                first: vec![equal("c", "2"), equal("f", "5")],
                second: vec![
                    equal("a", "0"),
                    equal("b", "1"),
                    equal("c", "2"),
                    equal("d", "3"),
                    equal("e", "4"),
                    equal("f", "5"),
                    equal("g", "6"),
                    equal("h", "7"),
                ],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![
                    equal("a", "0"),
                    equal("b", "1"),
                    equal("d", "3"),
                    equal("e", "4"),
                    equal("g", "6"),
                    equal("h", "7"),
                ],
            },
            Case {
                first: vec![regex("a", "(a|b|c)")],
                second: vec![regex("a", "(a|b)")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![regex("a", "(a|b|c)")],
                second: vec![equal("a", "a")],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![equal("a", "a")],
            },
            Case {
                first: vec![regex("a", "(a|b|c)")],
                second: vec![equal("a", "z")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![regex("a", "(a|b)")],
                second: vec![equal("a", "a"), equal("c", "x")],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![equal("a", "a"), equal("c", "x")],
            },
            Case {
                first: vec![regex("a", "(a|b)"), equal("b", "x")],
                second: vec![equal("a", "a"), equal("b", "x")],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![equal("a", "a")],
            },
            Case {
                first: vec![regex("c", "a|b"), regex("c", "b|c")],
                second: vec![equal("c", "a")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![regex("c", "a|b"), regex("c", "b|c")],
                second: vec![equal("c", "b")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![regex("a", "(a|b)")],
                second: vec![equal("c", "a")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![regex("c", "(a|b)")],
                second: vec![equal("a", "a")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![not_regex("a", "(a|b)")],
                second: vec![equal("a", "a")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![not_regex("a", "(a|b)")],
                second: vec![equal("a", "x")],
                expected: SelectorRelationship::SubsetSelectors,
                subset: vec![equal("a", "x")],
            },
            Case {
                first: vec![regex("a", "(a|b)")],
                second: vec![not_equal("a", "a")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
            Case {
                first: vec![not_regex("a", "(a|b)")],
                second: vec![not_equal("a", "a")],
                expected: SelectorRelationship::NotDuplicateOrSubset,
                subset: vec![],
            },
        ];
        for case in &cases {
            let (result, subset) = selectors_are_duplicate_or_subset(&case.first, &case.second);
            assert_eq!(
                case.expected, result,
                "first={:?} second={:?}",
                case.first, case.second
            );
            assert_eq!(
                case.subset, subset,
                "first={:?} second={:?}",
                case.first, case.second
            );
            let (reverse, reverse_subset) =
                selectors_are_duplicate_or_subset(&case.second, &case.first);
            match case.expected {
                SelectorRelationship::SubsetSelectors => {
                    assert_eq!(SelectorRelationship::NotDuplicateOrSubset, reverse);
                    assert!(reverse_subset.is_empty());
                }
                _ => {
                    assert_eq!(case.expected, reverse);
                    assert!(reverse_subset.is_empty());
                }
            }
        }
    }

    // Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestIsSafeToApplyFilteringAfter
    #[test]
    fn test_is_safe_to_apply_filtering_after() {
        let env_group = group_with_filter("env");
        let name_group = group_with_filter(METRIC_NAME_LABEL);
        let no_filters = group_without_filters();
        let many_group = group_with_filters(vec![
            vec![
                matcher("env", MatcherType::Equal, "foo"),
                matcher("region", MatcherType::Equal, "foo"),
            ],
            vec![matcher("cluster", MatcherType::Equal, "foo")],
        ]);
        let unary = PlanNode::UnaryExpression(UnaryExpression {
            op: UnaryOperation::Sub,
            inner: Box::new(PlanNode::vector_selector(vec![])),
        });
        assert!(is_safe_to_apply_filtering_after(&unary, &no_filters, false).unwrap());
        assert!(is_safe_to_apply_filtering_after(&unary, &no_filters, true).unwrap());
        assert!(!is_safe_to_apply_filtering_after(&unary, &name_group, false).unwrap());
        assert!(is_safe_to_apply_filtering_after(&unary, &name_group, true).unwrap());
        assert!(is_safe_to_apply_filtering_after(&unary, &env_group, false).unwrap());
        assert!(is_safe_to_apply_filtering_after(&unary, &env_group, true).unwrap());

        assert!(
            is_safe_to_apply_filtering_after(&aggregate(&[], false), &no_filters, false).unwrap()
        );
        assert!(
            !is_safe_to_apply_filtering_after(&aggregate(&["app"], false), &env_group, false)
                .unwrap()
        );
        assert!(
            is_safe_to_apply_filtering_after(&aggregate(&["env"], false), &env_group, false)
                .unwrap()
        );
        assert!(
            !is_safe_to_apply_filtering_after(&aggregate(&["env"], false), &many_group, false)
                .unwrap()
        );
        assert!(is_safe_to_apply_filtering_after(
            &aggregate(&["cluster", "env", "region"], false),
            &many_group,
            false
        )
        .unwrap());
        assert!(
            is_safe_to_apply_filtering_after(&aggregate(&[], true), &no_filters, false).unwrap()
        );
        assert!(
            is_safe_to_apply_filtering_after(&aggregate(&["app"], true), &env_group, false)
                .unwrap()
        );
        assert!(
            !is_safe_to_apply_filtering_after(&aggregate(&["env"], true), &env_group, false)
                .unwrap()
        );
        assert!(
            is_safe_to_apply_filtering_after(&aggregate(&["app"], true), &many_group, false)
                .unwrap()
        );
        assert!(
            !is_safe_to_apply_filtering_after(&aggregate(&["env"], true), &many_group, false)
                .unwrap()
        );
        assert!(!is_safe_to_apply_filtering_after(
            &aggregate(&["cluster", "env", "region"], true),
            &many_group,
            false
        )
        .unwrap());
        assert!(
            !is_safe_to_apply_filtering_after(&aggregate(&[], true), &name_group, false).unwrap()
        );

        let dedup = PlanNode::DeduplicateAndMerge(DeduplicateAndMerge {
            inner: Box::new(PlanNode::vector_selector(vec![])),
        });
        assert!(is_safe_to_apply_filtering_after(&dedup, &no_filters, false).unwrap());
        let split = PlanNode::SplitFunctionCall(SplitFunctionCall {
            inner: Box::new(function_call(Function::RATE, vec![])),
            ranges: Vec::new(),
            split_interval_ms: 0,
            cache_key: Vec::new(),
        });
        assert!(is_safe_to_apply_filtering_after(&split, &env_group, false).unwrap());
        assert!(!is_safe_to_apply_filtering_after(&split, &name_group, false).unwrap());
        assert!(is_safe_to_apply_filtering_after(&split, &name_group, true).unwrap());
        assert!(
            !is_safe_to_apply_filtering_after(&PlanNode::number(1.0), &no_filters, false).unwrap()
        );
    }

    // Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestIsSafeToApplyFilteringAfterFunction
    #[test]
    fn test_is_safe_to_apply_filtering_after_function() {
        let env_group = group_with_filter("env");
        let name_group = group_with_filter(METRIC_NAME_LABEL);
        let bucket_group = group_with_filter("le");
        let no_filters = group_without_filters();
        let check = |function: Function,
                     args: Vec<PlanNode>,
                     group: &SharedSelectorGroup,
                     disabled: bool,
                     enabled: bool| {
            assert_eq!(
                disabled,
                is_safe_to_apply_filtering_after_function_call(function, &args, group, false)
                    .unwrap(),
                "{function:?} disabled"
            );
            assert_eq!(
                enabled,
                is_safe_to_apply_filtering_after_function_call(function, &args, group, true)
                    .unwrap(),
                "{function:?} enabled"
            );
        };
        check(Function::RATE, vec![], &no_filters, true, true);
        check(Function::RATE, vec![], &env_group, true, true);
        check(Function::RATE, vec![], &name_group, false, true);
        check(Function::ABSENT, vec![], &no_filters, false, false);
        check(
            Function::ABSENT_OVER_TIME,
            vec![],
            &no_filters,
            false,
            false,
        );
        check(Function::LAST_OVER_TIME, vec![], &no_filters, true, true);
        check(Function::FIRST_OVER_TIME, vec![], &no_filters, true, true);
        check(Function::SORT, vec![], &no_filters, true, true);
        check(Function::SORT_DESC, vec![], &no_filters, true, true);
        check(Function::SORT_BY_LABEL, vec![], &no_filters, true, true);
        check(
            Function::SORT_BY_LABEL_DESC,
            vec![],
            &no_filters,
            true,
            true,
        );
        check(Function::SCALAR, vec![], &no_filters, false, false);
        check(Function::VECTOR, vec![], &no_filters, false, false);
        check(Function::INFO, vec![], &no_filters, false, false);
        check(Function::PI, vec![], &no_filters, false, false);
        check(Function::TIME, vec![], &no_filters, false, false);
        check(
            Function::LABEL_JOIN,
            vec![
                PlanNode::vector_selector(vec![]),
                string_literal("env"),
                string_literal("-"),
                string_literal("region"),
            ],
            &no_filters,
            true,
            true,
        );
        check(
            Function::LABEL_JOIN,
            vec![
                PlanNode::vector_selector(vec![]),
                string_literal("env"),
                string_literal("-"),
                string_literal("region"),
            ],
            &env_group,
            false,
            false,
        );
        check(
            Function::LABEL_REPLACE,
            vec![
                PlanNode::vector_selector(vec![]),
                string_literal("env"),
                string_literal("$1"),
                string_literal("region"),
                string_literal("(.*)"),
            ],
            &no_filters,
            true,
            true,
        );
        check(
            Function::LABEL_REPLACE,
            vec![
                PlanNode::vector_selector(vec![]),
                string_literal("env"),
                string_literal("$1"),
                string_literal("region"),
                string_literal("(.*)"),
            ],
            &env_group,
            false,
            false,
        );
        check(
            Function::HISTOGRAM_FRACTION,
            vec![],
            &bucket_group,
            false,
            false,
        );
        check(
            Function::HISTOGRAM_FRACTION,
            vec![],
            &name_group,
            false,
            true,
        );
        check(Function::HISTOGRAM_FRACTION, vec![], &env_group, true, true);
        check(
            Function::HISTOGRAM_QUANTILE,
            vec![],
            &bucket_group,
            false,
            false,
        );
        check(
            Function::HISTOGRAM_QUANTILE,
            vec![],
            &name_group,
            false,
            true,
        );
        check(Function::HISTOGRAM_QUANTILE, vec![], &env_group, true, true);
    }

    // Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestIsSafeToApplyFilteringAfterFunction_HandlesAllKnownFunctions
    #[test]
    fn test_is_safe_to_apply_filtering_after_function_handles_all_known_functions() {
        let group = group_without_filters();
        for function in all_functions() {
            let args = if matches!(
                function,
                Function::LABEL_REPLACE | Function::LABEL_JOIN | Function::HISTOGRAM_QUANTILES
            ) {
                vec![
                    PlanNode::vector_selector(vec![]),
                    string_literal("the_label"),
                ]
            } else {
                Vec::new()
            };
            let result =
                is_safe_to_apply_filtering_after_function_call(function, &args, &group, false);
            assert!(result.is_ok(), "{function:?}: {result:?}");
        }
    }

    fn all_functions() -> Vec<Function> {
        use Function::*;
        vec![
            ABS,
            ABSENT,
            ABSENT_OVER_TIME,
            ACOS,
            ACOSH,
            ADAPTIVE_METRICS_RESERVED_1,
            ADAPTIVE_METRICS_RESERVED_2,
            ASIN,
            ASINH,
            ATAN,
            ATANH,
            AVG_OVER_TIME,
            CEIL,
            CHANGES,
            CLAMP,
            CLAMP_MAX,
            CLAMP_MIN,
            COS,
            COSH,
            COUNT_OVER_TIME,
            DAYS_IN_MONTH,
            DAY_OF_MONTH,
            DAY_OF_WEEK,
            DAY_OF_YEAR,
            DEG,
            DELTA,
            DERIV,
            DOUBLE_EXPONENTIAL_SMOOTHING,
            EXP,
            FIRST_OVER_TIME,
            FLOOR,
            HISTOGRAM_AVG,
            HISTOGRAM_COUNT,
            HISTOGRAM_FRACTION,
            HISTOGRAM_QUANTILE,
            HISTOGRAM_QUANTILES,
            HISTOGRAM_STDDEV,
            HISTOGRAM_STDVAR,
            HISTOGRAM_SUM,
            HOUR,
            IDELTA,
            INCREASE,
            INFO,
            IRATE,
            LABEL_JOIN,
            LABEL_REPLACE,
            LAST_OVER_TIME,
            LN,
            LOG10,
            LOG2,
            MAD_OVER_TIME,
            MAX_OF,
            MAX_OVER_TIME,
            MINUTE,
            MIN_OF,
            MIN_OVER_TIME,
            MONTH,
            PI,
            PREDICT_LINEAR,
            PRESENT_OVER_TIME,
            QUANTILE_OVER_TIME,
            RAD,
            RATE,
            RESETS,
            ROUND,
            SCALAR,
            SGN,
            SHARDING_AVG,
            SHARDING_CONCAT,
            SIN,
            SINH,
            SORT,
            SORT_BY_LABEL,
            SORT_BY_LABEL_DESC,
            SORT_DESC,
            SQRT,
            STDDEV_OVER_TIME,
            STDVAR_OVER_TIME,
            SUM_OVER_TIME,
            TAN,
            TANH,
            TIME,
            TIMESTAMP,
            TS_OF_FIRST_OVER_TIME,
            TS_OF_LAST_OVER_TIME,
            TS_OF_MAX_OVER_TIME,
            TS_OF_MIN_OVER_TIME,
            VECTOR,
            YEAR,
        ]
    }
}
