#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/propagate_matchers_test.go

use mimir_streamingpromql::expression::parse_expression;
use mimir_streamingpromql::optimize::ast::PropagateMatchers;

fn run(input: &str) -> String {
    let mut expr = parse_expression(input).unwrap_or_else(|e| panic!("{e}"));
    let mut pass = PropagateMatchers::new();
    pass.apply_expr(&mut expr).unwrap_or_else(|e| panic!("{e}"));
    expr.to_string()
}

fn with_data_cases() -> Vec<(&'static str, &'static str)> {
    vec![
        (r#"up"#, r#"up"#),
        (r#"up{foo="bar"}"#, r#"up{foo="bar"}"#),
        (
            r#"up * on(foo) group_left down"#,
            r#"up * on(foo) group_left down"#,
        ),
        (
            r#"up * ignoring(foo) group_left down"#,
            r#"up * ignoring(foo) group_left down"#,
        ),
        (r#"up{foo="bar"} * 1"#, r#"up{foo="bar"} * 1"#),
        (r#"up * down"#, r#"up * down"#),
        (
            r#"up{foo="bar"} * down{foo="bar"}"#,
            r#"up{foo="bar"} * down{foo="bar"}"#,
        ),
        (
            r#"up{foo="bar"} * down"#,
            r#"up{foo="bar"} * down{foo="bar"}"#,
        ),
        (
            r#"up * down{foo="bar"}"#,
            r#"up{foo="bar"} * down{foo="bar"}"#,
        ),
        (
            r#"up{foo="bar"} * down{baz="fob"}"#,
            r#"up{foo="bar", baz="fob"} * down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"up{foo="bar"} * down{foo!="bar2"}"#,
            r#"up{foo="bar", foo!="bar2"} * down{foo="bar", foo!="bar2"}"#,
        ),
        (
            r#"up{foo="bar"} * ignoring(foo) down"#,
            r#"up{foo="bar"} * ignoring(foo) down"#,
        ),
        (
            r#"up{foo="bar", baz="fob", boo="far", faf="bob"} * ignoring(foo, baz) down"#,
            r#"up{foo="bar", baz="fob", boo="far", faf="bob"} * ignoring(foo, baz) down{boo="far", faf="bob"}"#,
        ),
        (
            r#"up * ignoring(foo) down{foo="bar"}"#,
            r#"up * ignoring(foo) down{foo="bar"}"#,
        ),
        (
            r#"(up{foo="bar"} * down)"#,
            r#"(up{foo="bar"} * down{foo="bar"})"#,
        ),
        (
            r#"((((up{foo="bar"} * down))))"#,
            r#"((((up{foo="bar"} * down{foo="bar"}))))"#,
        ),
        (
            r#"((((((up{foo="bar"})) * (((down)))))))"#,
            r#"((((((up{foo="bar"})) * (((down{foo="bar"})))))))"#,
        ),
        (
            r#"up{foo="bar"} * down * 3"#,
            r#"up{foo="bar"} * down{foo="bar"} * 3"#,
        ),
        (
            r#"up * down{foo="bar"} * 3"#,
            r#"up{foo="bar"} * down{foo="bar"} * 3"#,
        ),
        (
            r#"(up{foo="bar"} * down) * 3"#,
            r#"(up{foo="bar"} * down{foo="bar"}) * 3"#,
        ),
        (
            r#"(up * down{foo="bar"}) * 3"#,
            r#"(up{foo="bar"} * down{foo="bar"}) * 3"#,
        ),
        (
            r#"3 * (up{foo="bar"} * down)"#,
            r#"3 * (up{foo="bar"} * down{foo="bar"})"#,
        ),
        (
            r#"3 * (up * down{foo="bar"})"#,
            r#"3 * (up{foo="bar"} * down{foo="bar"})"#,
        ),
        (
            r#"3 * up{foo="bar"} * down"#,
            r#"3 * up{foo="bar"} * down{foo="bar"}"#,
        ),
        (
            r#"3 * up * down{foo="bar"}"#,
            r#"3 * up{foo="bar"} * down{foo="bar"}"#,
        ),
        (
            r#"up{foo="bar"} * 3 * down"#,
            r#"up{foo="bar"} * 3 * down{foo="bar"}"#,
        ),
        (
            r#"up * 3 * down{foo="bar"}"#,
            r#"up{foo="bar"} * 3 * down{foo="bar"}"#,
        ),
        (
            r#"(up{foo="bar"} * 3) * down"#,
            r#"(up{foo="bar"} * 3) * down{foo="bar"}"#,
        ),
        (
            r#"up{foo="bar"} * (3 * down)"#,
            r#"up{foo="bar"} * (3 * down{foo="bar"})"#,
        ),
        (
            r#"(up * 3) * down{foo="bar"}"#,
            r#"(up{foo="bar"} * 3) * down{foo="bar"}"#,
        ),
        (
            r#"up * (3 * down{foo="bar"})"#,
            r#"up{foo="bar"} * (3 * down{foo="bar"})"#,
        ),
        (
            r#"up * on(foo) down{foo="bar", baz="fob"}"#,
            r#"up{foo="bar"} * on(foo) down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"up * on(foo, baz) down{foo="bar", baz="fob", boo="far", faf="bob"}"#,
            r#"up{foo="bar", baz="fob"} * on(foo, baz) down{foo="bar", baz="fob", boo="far", faf="bob"}"#,
        ),
        (
            r#"up{foo="bar"} * down * left"#,
            r#"up{foo="bar"} * down{foo="bar"} * left{foo="bar"}"#,
        ),
        (
            r#"up * down{foo="bar"} * left"#,
            r#"up{foo="bar"} * down{foo="bar"} * left{foo="bar"}"#,
        ),
        (
            r#"up * down * left{foo="bar"}"#,
            r#"up{foo="bar"} * down{foo="bar"} * left{foo="bar"}"#,
        ),
        (
            r#"vector(3) / up{foo!="bar2"} + down"#,
            r#"vector(3) / up{foo!="bar2"} + down{foo!="bar2"}"#,
        ),
        (
            r#"vector(3) / on(foo) up{foo!="bar2"} + down"#,
            r#"vector(3) / on(foo) up{foo!="bar2"} + down{foo!="bar2"}"#,
        ),
        (
            r#"vector(3) / on(foo) up{foo!="bar2"} + ignoring(foo) down"#,
            r#"vector(3) / on(foo) up{foo!="bar2"} + ignoring(foo) down"#,
        ),
        (
            r#"left / ignoring(foo) up{foo!="bar2"} + on(foo) down"#,
            r#"left / ignoring(foo) up{foo!="bar2"} + on(foo) down"#,
        ),
        (
            r#"left + ignoring(foo) up{foo!="bar2"} / on(foo) down"#,
            r#"left + ignoring(foo) up{foo!="bar2"} / on(foo) down{foo!="bar2"}"#,
        ),
        (
            r#"up and vector(3) / down{foo=~"bar"}"#,
            r#"up{foo=~"bar"} and vector(3) / down{foo=~"bar"}"#,
        ),
        (
            r#"up and vector(3) / ignoring(foo) down{foo=~"bar"}"#,
            r#"up{foo=~"bar"} and vector(3) / ignoring(foo) down{foo=~"bar"}"#,
        ),
        (
            r#"(up and vector(3)) / ignoring(foo) down{foo=~"bar"}"#,
            r#"(up and vector(3)) / ignoring(foo) down{foo=~"bar"}"#,
        ),
        (
            r#"up and vector(3) or down{foo=~"bar"}"#,
            r#"up and vector(3) or down{foo=~"bar"}"#,
        ),
        (r#"up{foo="bar"} or down"#, r#"up{foo="bar"} or down"#),
        (
            r#"up{foo="bar"} unless down"#,
            r#"up{foo="bar"} unless down{foo="bar"}"#,
        ),
        (
            r#"up unless down{foo="bar"}"#,
            r#"up unless down{foo="bar"}"#,
        ),
        (
            r#"up{foo="bar"} unless down{baz="fob"}"#,
            r#"up{foo="bar"} unless down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"{__name__=~"left_side.*"} == ignoring(env) right_side"#,
            r#"{__name__=~"left_side.*"} == ignoring(env) right_side"#,
        ),
        (
            r#"abs(up{foo="bar"}) + sin(down) - left{baz="fob"}"#,
            r#"abs(up{foo="bar", baz="fob"}) + sin(down{foo="bar", baz="fob"}) - left{foo="bar", baz="fob"}"#,
        ),
        (
            r#"up{foo="bar"} / round(down{baz="fob"}, 1)"#,
            r#"up{foo="bar", baz="fob"} / round(down{foo="bar", baz="fob"}, 1)"#,
        ),
        (
            r#"rate(up{foo="bar"}[2m]) + delta(down{baz="fob"}[4m])"#,
            r#"rate(up{foo="bar", baz="fob"}[2m]) + delta(down{foo="bar", baz="fob"}[4m])"#,
        ),
        (
            r#"up * -down{foo="bar"}"#,
            r#"up{foo="bar"} * -down{foo="bar"}"#,
        ),
        (
            r#"up{foo="bar"} @ 1 + down @ 2"#,
            r#"up{foo="bar"} @ 1 + down{foo="bar"} @ 2"#,
        ),
        (
            r#"up{foo="bar"} @ 1 + down"#,
            r#"up{foo="bar"} @ 1 + down{foo="bar"}"#,
        ),
        (
            r#"minute() * down{baz="fob"}"#,
            r#"minute() * down{baz="fob"}"#,
        ),
        (
            r#"minute(up{foo="bar"}) * down{baz="fob"}"#,
            r#"minute(up{foo="bar", baz="fob"}) * down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"round(up{foo="bar"}) * down{baz="fob"}"#,
            r#"round(up{foo="bar", baz="fob"}) * down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"round(up{foo="bar"}, 1) * down{baz="fob"}"#,
            r#"round(up{foo="bar", baz="fob"}, 1) * down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"min_over_time(rate(up{foo="bar"}[5m])[30m:1m]) + min_over_time(rate(down[5m])[30m:1m])"#,
            r#"min_over_time(rate(up{foo="bar"}[5m])[30m:1m]) + min_over_time(rate(down{foo="bar"}[5m])[30m:1m])"#,
        ),
        (r#"sum(up) / sum(down)"#, r#"sum(up) / sum(down)"#),
        (
            r#"sum(up{foo!="bar2"}) / sum(down)"#,
            r#"sum(up{foo!="bar2"}) / sum(down)"#,
        ),
        (
            r#"sum by (foo) (up) / sum by (foo) (down)"#,
            r#"sum by (foo) (up) / sum by (foo) (down)"#,
        ),
        (
            r#"sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down)"#,
            r#"sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down{foo!="bar2"})"#,
        ),
        (
            r#"sum by (foo) (up) / sum by (foo) (down{boo="far"})"#,
            r#"sum by (foo) (up) / sum by (foo) (down{boo="far"})"#,
        ),
        (
            r#"sum by (foo) (up{foo!="bar2", boo="far"}) / sum by (foo) (down)"#,
            r#"sum by (foo) (up{foo!="bar2", boo="far"}) / sum by (foo) (down{foo!="bar2"})"#,
        ),
        (
            r#"sum by (foo) (up) / sum(down)"#,
            r#"sum by (foo) (up) / sum(down)"#,
        ),
        (
            r#"sum by (foo) (up{foo!="bar2"}) / sum(down)"#,
            r#"sum by (foo) (up{foo!="bar2"}) / sum(down)"#,
        ),
        (
            r#"sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down{boo="far"})"#,
            r#"sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down{foo!="bar2", boo="far"})"#,
        ),
        (
            r#"sum by (foo) (up{foo!="bar2"}) / sum by (boo) (down{boo="far"})"#,
            r#"sum by (foo) (up{foo!="bar2"}) / sum by (boo) (down{boo="far"})"#,
        ),
        (
            r#"sum by (foo, boo) (up{foo!="bar2"}) / sum by (foo, boo) (down{boo="far"})"#,
            r#"sum by (foo, boo) (up{foo!="bar2", boo="far"}) / sum by (foo, boo) (down{foo!="bar2", boo="far"})"#,
        ),
        (
            r#"sum by (foo, boo) (up{foo!="bar2"}) / sum by (foo, soo) (down{boo="far"})"#,
            r#"sum by (foo, boo) (up{foo!="bar2"}) / sum by (foo, soo) (down{foo!="bar2", boo="far"})"#,
        ),
        (
            r#"sum by (foo, boo) (up{foo!="bar2"}) / sum by (boo, soo) (down{boo="far"})"#,
            r#"sum by (foo, boo) (up{foo!="bar2", boo="far"}) / sum by (boo, soo) (down{boo="far"})"#,
        ),
        (
            r#"sum by (boo) (up) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
            r#"sum by (boo) (up{boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
        ),
        (
            r#"sum without (foo) (up) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
            r#"sum without (foo) (up{boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
        ),
        (
            r#"sum without (foo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
            r#"sum without (foo) (up{foo="bar", soo="sar", boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far", soo="sar"})"#,
        ),
        (
            r#"sum without (soo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
            r#"sum without (soo) (up{foo="bar", soo="sar", boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
        ),
        (
            r#"sum without (soo, boo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
            r#"sum without (soo, boo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})"#,
        ),
        (
            r#"up * on(foo) sum(down{foo="bar", baz="fob"})"#,
            r#"up * on(foo) sum(down{foo="bar", baz="fob"})"#,
        ),
        (
            r#"up * on(foo) sum by (foo) (down{foo="bar", baz="fob"})"#,
            r#"up{foo="bar"} * on(foo) sum by (foo) (down{foo="bar", baz="fob"})"#,
        ),
        (
            r#"up * on(foo) sum by (baz) (down{foo="bar", baz="fob"})"#,
            r#"up * on(foo) sum by (baz) (down{foo="bar", baz="fob"})"#,
        ),
        (
            r#"up * ignoring(foo) sum by (baz) (down{foo="bar", baz="fob"})"#,
            r#"up{baz="fob"} * ignoring(foo) sum by (baz) (down{foo="bar", baz="fob"})"#,
        ),
        (
            r#"up * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob"})"#,
            r#"up * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob"})"#,
        ),
        (
            r#"up{soo="sar"} * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob"})"#,
            r#"up{soo="sar"} * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob", soo="sar"})"#,
        ),
        (
            r#"topk by (foo) (5, up{foo="bar"}) / bottomk by (baz) (5, down{baz="fob"})"#,
            r#"topk by (foo) (5, up{foo="bar"}) / bottomk by (baz) (5, down{baz="fob"})"#,
        ),
        (
            r#"topk by (foo) (5, up{foo="bar"}) / bottomk by (foo) (5, down{baz="fob"})"#,
            r#"topk by (foo) (5, up{foo="bar"}) / bottomk by (foo) (5, down{foo="bar", baz="fob"})"#,
        ),
        (
            r#"sum by (foo) (abs(up{foo="bar"})) / sum by (foo) (sin(down))"#,
            r#"sum by (foo) (abs(up{foo="bar"})) / sum by (foo) (sin(down{foo="bar"}))"#,
        ),
        (
            r#"max by (baz) (avg by (foo, baz) (up)) / down{foo="bar"}"#,
            r#"max by (baz) (avg by (foo, baz) (up)) / down{foo="bar"}"#,
        ),
        (
            r#"max by (foo) (avg by (foo, baz) (up{foo="bar"})) / down"#,
            r#"max by (foo) (avg by (foo, baz) (up{foo="bar"})) / down{foo="bar"}"#,
        ),
        (
            r#"max by (foo) (avg by (foo, baz) (up)) / down{foo="bar"}"#,
            r#"max by (foo) (avg by (foo, baz) (up{foo="bar"})) / down{foo="bar"}"#,
        ),
        (
            r#"max by (foo, baz) (avg by (foo) (up)) / down{foo="bar"}"#,
            r#"max by (foo, baz) (avg by (foo) (up{foo="bar"})) / down{foo="bar"}"#,
        ),
        (
            r#"max without (foo, baz) (avg without (foo) (up)) / down{foo="bar", baz="fob", soo="sar"}"#,
            r#"max without (foo, baz) (avg without (foo) (up{soo="sar"})) / down{foo="bar", baz="fob", soo="sar"}"#,
        ),
        (
            r#"max by (foo, baz) (avg without (foo) (up)) / down{foo="bar", baz="fob"}"#,
            r#"max by (foo, baz) (avg without (foo) (up{baz="fob"})) / down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"max without (baz) (avg by (foo, baz) (up)) / down{foo="bar", baz="fob"}"#,
            r#"max without (baz) (avg by (foo, baz) (up{foo="bar"})) / down{foo="bar", baz="fob"}"#,
        ),
        (
            r#"up{foo="bar"} + up{foo="bar2"}"#,
            r#"up{foo="bar", foo="bar2"} + up{foo="bar", foo="bar2"}"#,
        ),
        (
            r#"sum by (foo) (up{foo="bar"}) + sum by (foo) (up{foo="bar2"})"#,
            r#"sum by (foo) (up{foo="bar", foo="bar2"}) + sum by (foo) (up{foo="bar", foo="bar2"})"#,
        ),
        (
            r#"sum without (x) (up{foo="bar"}) + sum without (x) (up{foo="bar2"})"#,
            r#"sum without (x) (up{foo="bar", foo="bar2"}) + sum without (x) (up{foo="bar", foo="bar2"})"#,
        ),
        (
            r#"sum by (x) (up{foo="bar"}) + sum by (x) (up{foo="bar2"})"#,
            r#"sum by (x) (up{foo="bar"}) + sum by (x) (up{foo="bar2"})"#,
        ),
        (
            r#"sum without (foo) (up{foo="bar"}) + sum without (foo) (up{foo="bar2"})"#,
            r#"sum without (foo) (up{foo="bar"}) + sum without (foo) (up{foo="bar2"})"#,
        ),
        (
            r#"scalar(up{foo="bar"} * down)"#,
            r#"scalar(up{foo="bar"} * down{foo="bar"})"#,
        ),
        (
            r#"scalar(up{foo="bar"}) * down"#,
            r#"scalar(up{foo="bar"}) * down"#,
        ),
        (
            r#"scalar(up) * down{foo="bar"}"#,
            r#"scalar(up) * down{foo="bar"}"#,
        ),
        (
            r#"absent(up{foo="bar99"}) + down{baz="fob"}"#,
            r#"absent(up{foo="bar99"}) + down{baz="fob"}"#,
        ),
        (
            r#"absent(up{foo="bar99"}) + absent(down{baz="fob99"})"#,
            r#"absent(up{foo="bar99"}) + absent(down{baz="fob99"})"#,
        ),
        (
            r#"absent_over_time(up{foo="bar99"}[5m]) + absent_over_time(down[5m])"#,
            r#"absent_over_time(up{foo="bar99"}[5m]) + absent_over_time(down[5m])"#,
        ),
        (
            r#"label_join(up{foo="bar"}, "joint", "-", "boo", "faf") + label_join(down{baz="fob"}, "joint", "-", "boo", "faf")"#,
            r#"label_join(up{foo="bar"}, "joint", "-", "boo", "faf") + label_join(down{baz="fob"}, "joint", "-", "boo", "faf")"#,
        ),
        (
            r#"label_replace(up{foo="bar"}, "zoo", "$1", "faf", "(.*)") + label_replace(down{baz="fob"}, "zoo", "$1", "faf", "(.*)")"#,
            r#"label_replace(up{foo="bar"}, "zoo", "$1", "faf", "(.*)") + label_replace(down{baz="fob"}, "zoo", "$1", "faf", "(.*)")"#,
        ),
        (
            r#"info(up{foo="bar"}) + info(down{baz="fob"})"#,
            r#"info(up{foo="bar"}) + info(down{baz="fob"})"#,
        ),
        (
            r#"sort(up{foo="bar"}) + sort(down{baz="fob"})"#,
            r#"sort(up{foo="bar"}) + sort(down{baz="fob"})"#,
        ),
        (
            r#"sort_by_label(up{foo="bar"}, "boo") + sort_by_label(down{baz="fob"}, "faf")"#,
            r#"sort_by_label(up{foo="bar"}, "boo") + sort_by_label(down{baz="fob"}, "faf")"#,
        ),
        (
            r#"count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down == 1)"#,
            r#"count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down{foo="bar", baz="fob"} == 1)"#,
        ),
        (
            r#"count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar"} == 1)"#,
            r#"count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar", foo="bar", baz="fob"} == 1)"#,
        ),
        (
            r#"count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down == 1) / count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar"} == 1) == 1"#,
            r#"count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down{foo="bar", baz="fob"} == 1) / count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar", foo="bar", baz="fob"} == 1) == 1"#,
        ),
        (
            r#"(up{foo="bar"} * down) or left"#,
            r#"(up{foo="bar"} * down{foo="bar"}) or left"#,
        ),
        (
            r#"up{foo="bar"} / ((left * down) or right{baz="fob"})"#,
            r#"up{foo="bar"} / ((left * down) or right{baz="fob"})"#,
        ),
        (
            r#"scalar(up{foo="bar"} * down) / left"#,
            r#"scalar(up{foo="bar"} * down{foo="bar"}) / left"#,
        ),
        (
            r#"sort(up{foo="bar"} * down) / left"#,
            r#"sort(up{foo="bar"} * down{foo="bar"}) / left"#,
        ),
    ]
}

fn without_data_cases() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            r#"up{__query_shard__="bar"} + up{__query_shard__="bar2"}"#,
            r#"up{__query_shard__="bar"} + up{__query_shard__="bar2"}"#,
        ),
        (
            r#"sum without (x) (up{__query_shard__="bar"}) + sum without (x) (up{__query_shard__="bar2"})"#,
            r#"sum without (x) (up{__query_shard__="bar"}) + sum without (x) (up{__query_shard__="bar2"})"#,
        ),
        (
            r#"count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready == 1)"#,
            r#"count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready{pod=~"a|b|c", namespace="ns"} == 1)"#,
        ),
        (
            r#"count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z"} == 1)"#,
            r#"count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z", pod=~"a|b|c", namespace="ns"} == 1)"#,
        ),
        (
            r#"count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready == 1) / count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z"} == 1) == 1"#,
            r#"count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready{pod=~"a|b|c", namespace="ns"} == 1) / count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z", pod=~"a|b|c", namespace="ns"} == 1) == 1"#,
        ),
        (
            r#"up{foo="bar"} + fill_right(0) down"#,
            r#"up{foo="bar"} + fill_right(0) down"#,
        ),
        (
            r#"up + fill_right(0) down{foo="bar"}"#,
            r#"up + fill_right(0) down{foo="bar"}"#,
        ),
        (
            r#"up + fill_left(0) down{foo="bar"}"#,
            r#"up{foo="bar"} + fill_left(0) down{foo="bar"}"#,
        ),
        (
            r#"up{foo="bar"} + fill_left(0) down"#,
            r#"up{foo="bar"} + fill_left(0) down"#,
        ),
        (
            r#"up{foo="bar"} + fill(0) down"#,
            r#"up{foo="bar"} + fill(0) down"#,
        ),
        (
            r#"up + fill(0) down{foo="bar"}"#,
            r#"up + fill(0) down{foo="bar"}"#,
        ),
    ]
}

// Upstream: pkg/streamingpromql/optimize/ast/propagate_matchers_test.go::TestPropagateMatchers
#[test]
fn test_propagate_matchers() {
    let cases: Vec<(&str, &str)> = with_data_cases()
        .into_iter()
        .chain(without_data_cases())
        .collect();
    for (input, expected) in cases {
        let expected_expr = parse_expression(expected).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(expected_expr.to_string(), run(input), "input: {input}");
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/propagate_matchers_test.go::TestPropagateMatchersWithData
#[test]
fn test_propagate_matchers_with_data() {
    use mimir_streamingpromql::result::{QueryResult, Value};
    use mimir_streamingpromql::test_engine::TestEngine;
    use mimir_streamingpromql::testutils::in_epsilon_if_not_zero_or_inf;

    fn compare(expected: &QueryResult, actual: &QueryResult) {
        assert_eq!(expected.error, actual.error);
        if expected.error.is_some() {
            return;
        }
        match (&expected.value, &actual.value) {
            (Value::Vector(expected), Value::Vector(actual)) => {
                assert_eq!(expected.len(), actual.len());
                let mut expected = expected.clone();
                let mut actual = actual.clone();
                expected.sort_by(|a, b| a.metric.cmp(&b.metric));
                actual.sort_by(|a, b| a.metric.cmp(&b.metric));
                for (expected, actual) in expected.iter().zip(&actual) {
                    assert_eq!(expected.metric, actual.metric);
                    assert_eq!(expected.t, actual.t);
                    assert!(in_epsilon_if_not_zero_or_inf(expected.f, actual.f));
                }
            }
            (Value::Matrix(expected), Value::Matrix(actual)) => {
                assert_eq!(expected.len(), actual.len());
                let mut expected = expected.clone();
                let mut actual = actual.clone();
                expected.sort_by(|a, b| a.metric.cmp(&b.metric));
                actual.sort_by(|a, b| a.metric.cmp(&b.metric));
                for (expected, actual) in expected.iter().zip(&actual) {
                    assert_eq!(expected.metric, actual.metric);
                    assert_eq!(expected.floats.len(), actual.floats.len());
                    for (expected, actual) in expected.floats.iter().zip(&actual.floats) {
                        assert_eq!(expected.t, actual.t);
                        assert!(in_epsilon_if_not_zero_or_inf(expected.f, actual.f));
                    }
                }
            }
            (Value::Scalar(expected), Value::Scalar(actual)) => {
                assert_eq!(expected.t, actual.t);
                assert!(in_epsilon_if_not_zero_or_inf(expected.v, actual.v));
            }
            (Value::String(expected), Value::String(actual)) => assert_eq!(expected, actual),
            _ => panic!("unexpected value type"),
        }
    }

    let data = r#"load 1m
  up{foo="bar",baz="fob",boo="far",faf="bob"} 0+1x100
  down{foo="bar",baz="fob",boo="far",faf="bob"} 0+2x100
  left{foo="bar",baz="fob",boo="far",faf="bob"} 0+3x100
  right{foo="bar",baz="fob",boo="far",faf="bob"} 0+4x100
  up{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+5x100
  down{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+6x100
  left{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+7x100
  right{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+8x100
"#;
    let engine = TestEngine::new(data).unwrap_or_else(|e| panic!("{e}"));

    for (input, expected) in with_data_cases() {
        if input == expected {
            continue;
        }
        eprintln!("checking input: {input}");
        eprintln!("CASE {input}");
        let expected_instant = engine.eval_instant(expected, 100 * 60_000);
        let actual_instant = engine.eval_instant(input, 100 * 60_000);
        compare(&expected_instant, &actual_instant);

        let expected_range = engine.eval_range(expected, 0, 100 * 60_000, 20_000);
        let actual_range = engine.eval_range(input, 0, 100 * 60_000, 20_000);
        compare(&expected_range, &actual_range);
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/propagate_matchers_test.go::TestFunctionsForVectorSelectorArgumentIndex
#[test]
fn test_functions_for_vector_selector_argument_index() {
    use mimir_promql::ValueType;
    use mimir_streamingpromql::optimize::ast::propagate_matchers::vector_selector_argument_index;
    for (name, f) in mimir_promql::FUNCTIONS.iter() {
        let idx = vector_selector_argument_index(f.name.as_str())
            .unwrap_or_else(|| panic!("unknown function {name}"));
        if idx < 0 {
            continue;
        }
        let arg_type = f
            .arg_types
            .get(idx as usize)
            .copied()
            .unwrap_or(ValueType::None);
        assert!(
            arg_type == ValueType::Vector || arg_type == ValueType::Matrix,
            "function {name} arg {idx} has type {arg_type:?}"
        );
        assert!(
            f.return_type == ValueType::Vector || f.return_type == ValueType::Matrix,
            "function {name} return type {:?}",
            f.return_type
        );
    }
}
