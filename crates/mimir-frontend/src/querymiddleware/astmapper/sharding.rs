//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/sharding.go.

use std::collections::HashMap;

use mimir_promql::{
    AggregateExpr, BinaryExpr, Call, Expr, MatrixSelector, VectorMatchCardinality, VectorMatching,
    VectorSelector,
};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use super::astmapper::{
    clone_expr, clone_vector_selector, map_expr_recursive_with_ctx, MapContext,
};
use super::embedded::{EmbeddedQuery, Squasher, EMBEDDED_QUERIES_SQUASHER};
use super::parallel::{args_with_defaults, can_parallelize, contains_aggregate_expr};
use super::stats::MapperStats;

pub const SHARD_LABEL: &str = "__query_shard__";

pub trait ShardLabeller {
    fn get_label_matcher(&self, shard: usize) -> Result<Option<LabelMatcher>, String>;
    fn get_params(&self, shard: usize) -> Option<std::collections::BTreeMap<String, String>>;
}

#[derive(Clone, Debug)]
pub struct QueryShardLabeller {
    pub shards: usize,
}

impl QueryShardLabeller {
    pub fn new(shards: usize) -> Self {
        Self { shards }
    }
}

impl ShardLabeller for QueryShardLabeller {
    fn get_label_matcher(&self, shard: usize) -> Result<Option<LabelMatcher>, String> {
        LabelMatcher::new(
            MatchType::Equal,
            SHARD_LABEL,
            format_shard_label_value(shard, self.shards),
        )
        .map(Some)
        .map_err(|e| e.to_string())
    }

    fn get_params(&self, _shard: usize) -> Option<std::collections::BTreeMap<String, String>> {
        None
    }
}

pub fn format_shard_label_value(shard: usize, shards: usize) -> String {
    format!("{}_of_{}", shard + 1, shards)
}

pub struct QueryShardSummer {
    shards: usize,
    squasher: Box<dyn Squasher>,
    stats: MapperStats,
    shard_labeller: Box<dyn ShardLabeller>,
    analyzer: ShardingAnalyzer,
}

impl QueryShardSummer {
    pub fn new(shards: usize, squasher: Box<dyn Squasher>, stats: MapperStats) -> Self {
        Self::with_labeller(
            shards,
            squasher,
            stats,
            Box::new(QueryShardLabeller::new(shards)),
        )
    }

    pub fn with_labeller(
        shards: usize,
        squasher: Box<dyn Squasher>,
        stats: MapperStats,
        shard_labeller: Box<dyn ShardLabeller>,
    ) -> Self {
        Self {
            shards,
            squasher,
            stats,
            shard_labeller,
            analyzer: ShardingAnalyzer::new(),
        }
    }

    pub fn new_with_embedded_squasher(shards: usize, stats: MapperStats) -> Self {
        Self::new(shards, Box::new(EMBEDDED_QUERIES_SQUASHER), stats)
    }

    fn copy_with_cur_shard(&self, shard: usize) -> ShardSummerMapper<'_> {
        ShardSummerMapper {
            summer: self,
            current_shard: Some(shard),
        }
    }

    pub fn map(&mut self, expr: Expr) -> Result<Expr, String> {
        let mut mapper = ShardSummerMapper {
            summer: self,
            current_shard: None,
        };
        map_expr_recursive_with_ctx(&mut mapper, &MapContext::background(), expr)
    }

    pub fn map_with_ctx(&mut self, ctx: &MapContext, expr: Expr) -> Result<Expr, String> {
        let mut mapper = ShardSummerMapper {
            summer: self,
            current_shard: None,
        };
        map_expr_recursive_with_ctx(&mut mapper, ctx, expr)
    }
}

pub struct ShardSummerMapper<'a> {
    summer: &'a QueryShardSummer,
    current_shard: Option<usize>,
}

impl ShardSummerMapper<'_> {
    fn map_expr(&self, expr: Expr) -> Result<(Expr, bool), String> {
        match expr {
            Expr::Aggregate(e) => {
                if self.current_shard.is_some() {
                    return Ok((Expr::Aggregate(e), false));
                }
                let aggregate = Expr::Aggregate(e);
                if !can_parallelize(&aggregate) {
                    return Ok((aggregate, false));
                }
                let Expr::Aggregate(inner) = aggregate else {
                    unreachable!()
                };
                self.summer.shard_aggregate(&inner)
            }
            Expr::VectorSelector(e) => match self.current_shard {
                Some(shard) => Ok((self.summer.shard_vector_selector(shard, &e)?, true)),
                None => Ok((Expr::VectorSelector(e), true)),
            },
            Expr::Call(e) => {
                if self.current_shard.is_none() {
                    if is_subquery_call(&e) {
                        let call_expr = Expr::Call(e);
                        if contains_aggregate_expr(&call_expr) {
                            return Ok((call_expr, true));
                        }
                        if !can_parallelize(&call_expr) {
                            return Ok((call_expr, true));
                        }
                        let Expr::Call(call) = call_expr else {
                            unreachable!()
                        };
                        return self.summer.shard_and_squash_func_call(&call);
                    }
                    let analysis = self
                        .summer
                        .analyzer
                        .clone()
                        .analyze(&Expr::Call(e.clone()))?;
                    return Ok((Expr::Call(e), !analysis.will_shard_all_selectors));
                }
                if is_info_call(&e) && !e.args.0.is_empty() {
                    let mut mapped = self
                        .summer
                        .copy_with_cur_shard(self.current_shard.unwrap_or(0));
                    let arg = e.args.0[0].clone();
                    let mapped_arg =
                        map_expr_recursive_with_ctx(&mut mapped, &MapContext::background(), arg)?;
                    let mut call = (*e).clone();
                    call.args.0[0] = mapped_arg;
                    return Ok((Expr::Call(Box::new(call)), true));
                }
                Ok((Expr::Call(e), false))
            }
            Expr::Binary(e) => {
                if self.current_shard.is_some() {
                    return Ok((Expr::Binary(e), false));
                }
                let binary = Expr::Binary(e);
                if can_parallelize(&binary) {
                    let Expr::Binary(inner) = binary else {
                        unreachable!()
                    };
                    if let Some(mapped) = self.summer.shard_bin_op(&inner)? {
                        return Ok((mapped, true));
                    }
                    return Ok((Expr::Binary(inner), false));
                }
                let analysis = self.summer.analyzer.clone().analyze(&binary)?;
                Ok((binary, !analysis.will_shard_all_selectors))
            }
            Expr::Subquery(e) => {
                if self.current_shard.is_some() {
                    return Ok((Expr::Subquery(e), false));
                }
                Ok((Expr::Subquery(e), true))
            }
            other => Ok((other, false)),
        }
    }
}

impl super::astmapper::ExprMapper for ShardSummerMapper<'_> {
    fn map_expr(&mut self, expr: Expr) -> Result<(Expr, bool), String> {
        ShardSummerMapper::map_expr(self, expr)
    }
}

impl QueryShardSummer {
    fn shard_and_squash_func_call(&self, expr: &Call) -> Result<(Expr, bool), String> {
        self.stats.add_sharded_queries(self.shards as i64);
        let mut children = Vec::with_capacity(self.shards);
        for shard in 0..self.shards {
            let cloned = clone_expr(&Expr::Call(Box::new(expr.clone())))?;
            let Expr::Call(mut cloned_call) = cloned else {
                return Err("expected cloned Call".to_string());
            };
            let mut sub_summer = self.copy_with_cur_shard(shard);
            for arg in &mut cloned_call.args.0 {
                let current = std::mem::replace(arg, Expr::NumberLiteral(number_literal_zero()));
                match current {
                    Expr::Subquery(mut sq) => {
                        let mapped = map_expr_recursive_with_ctx(
                            &mut sub_summer,
                            &MapContext::background(),
                            *sq.expr,
                        )?;
                        sq.expr = Box::new(mapped);
                        *arg = Expr::Subquery(sq);
                    }
                    other => {
                        *arg = map_expr_recursive_with_ctx(
                            &mut sub_summer,
                            &MapContext::background(),
                            other,
                        )?;
                    }
                }
            }
            children.push(EmbeddedQuery::new(
                Expr::Call(cloned_call),
                self.shard_labeller.get_params(shard),
            ));
        }
        Ok((self.squasher.squash(&children)?, true))
    }

    fn shard_aggregate(&self, expr: &AggregateExpr) -> Result<(Expr, bool), String> {
        match expr.op {
            mimir_promql::ItemType::Group => Ok((self.shard_group(expr)?, true)),
            mimir_promql::ItemType::Sum => Ok((self.shard_sum(expr)?, true)),
            mimir_promql::ItemType::Count => Ok((self.shard_count(expr)?, true)),
            mimir_promql::ItemType::Max | mimir_promql::ItemType::Min => {
                Ok((self.shard_min_max(expr)?, true))
            }
            mimir_promql::ItemType::Avg => Ok((self.shard_avg(expr)?, true)),
            mimir_promql::ItemType::TopK | mimir_promql::ItemType::BottomK => {
                Ok((self.shard_topk_bottomk(expr)?, true))
            }
            _ => Ok((Expr::Aggregate(Box::new(expr.clone())), false)),
        }
    }

    fn shard_group(&self, expr: &AggregateExpr) -> Result<Expr, String> {
        self.stats.add_sharded_queries(self.shards as i64);
        let sharded = self.shard_and_squash_aggregate_expr(expr, mimir_promql::ItemType::Group)?;
        Ok(Expr::Aggregate(Box::new(AggregateExpr {
            op: mimir_promql::ItemType::Group,
            expr: Some(Box::new(sharded)),
            param: expr.param.clone(),
            grouping: expr.grouping.clone(),
            without: expr.without,
            pos_range: expr.pos_range,
            unquoted_utf8_names: expr.unquoted_utf8_names,
        })))
    }

    fn shard_sum(&self, expr: &AggregateExpr) -> Result<Expr, String> {
        self.stats.add_sharded_queries(self.shards as i64);
        let sharded = self.shard_and_squash_aggregate_expr(expr, mimir_promql::ItemType::Sum)?;
        Ok(Expr::Aggregate(Box::new(AggregateExpr {
            op: mimir_promql::ItemType::Sum,
            expr: Some(Box::new(sharded)),
            param: expr.param.clone(),
            grouping: expr.grouping.clone(),
            without: expr.without,
            pos_range: expr.pos_range,
            unquoted_utf8_names: expr.unquoted_utf8_names,
        })))
    }

    fn shard_count(&self, expr: &AggregateExpr) -> Result<Expr, String> {
        self.stats.add_sharded_queries(self.shards as i64);
        let sharded = self.shard_and_squash_aggregate_expr(expr, mimir_promql::ItemType::Count)?;
        Ok(Expr::Aggregate(Box::new(AggregateExpr {
            op: mimir_promql::ItemType::Sum,
            expr: Some(Box::new(sharded)),
            param: expr.param.clone(),
            grouping: expr.grouping.clone(),
            without: expr.without,
            pos_range: expr.pos_range,
            unquoted_utf8_names: expr.unquoted_utf8_names,
        })))
    }

    fn shard_min_max(&self, expr: &AggregateExpr) -> Result<Expr, String> {
        if !matches!(
            expr.op,
            mimir_promql::ItemType::Min | mimir_promql::ItemType::Max
        ) {
            return Err(format!(
                "expected MIN or MAX aggregation while got {}",
                expr.op
            ));
        }
        self.stats.add_sharded_queries(self.shards as i64);
        let sharded = self.shard_and_squash_aggregate_expr(expr, expr.op)?;
        Ok(Expr::Aggregate(Box::new(AggregateExpr {
            op: expr.op,
            expr: Some(Box::new(sharded)),
            param: expr.param.clone(),
            grouping: expr.grouping.clone(),
            without: expr.without,
            pos_range: expr.pos_range,
            unquoted_utf8_names: expr.unquoted_utf8_names,
        })))
    }

    fn shard_topk_bottomk(&self, expr: &AggregateExpr) -> Result<Expr, String> {
        if !matches!(
            expr.op,
            mimir_promql::ItemType::TopK | mimir_promql::ItemType::BottomK
        ) {
            return Err(format!(
                "expected TOPK or BOTTOMK aggregation while got {}",
                expr.op
            ));
        }
        self.stats.add_sharded_queries(self.shards as i64);
        let sharded = self.shard_and_squash_aggregate_expr(expr, expr.op)?;
        Ok(Expr::Aggregate(Box::new(AggregateExpr {
            op: expr.op,
            expr: Some(Box::new(sharded)),
            param: expr.param.clone(),
            grouping: expr.grouping.clone(),
            without: expr.without,
            pos_range: expr.pos_range,
            unquoted_utf8_names: expr.unquoted_utf8_names,
        })))
    }

    fn shard_avg(&self, expr: &AggregateExpr) -> Result<Expr, String> {
        let sum_expr = self.shard_sum(expr)?;
        let count_expr = self.shard_count(expr)?;
        let div = Expr::Paren(Box::new(mimir_promql::ParenExpr {
            expr: Box::new(Expr::Binary(Box::new(BinaryExpr {
                unquoted_utf8_names: false,
                op: mimir_promql::ItemType::Div,
                lhs: Box::new(sum_expr),
                rhs: Box::new(count_expr),
                vector_matching: Some(VectorMatching {
                    card: VectorMatchCardinality::OneToOne,
                    matching_labels: Vec::new(),
                    on: false,
                    include: Vec::new(),
                    fill_values: Default::default(),
                }),
                return_bool: false,
            }))),
            pos_range: Default::default(),
        }));
        self.squasher.wrap_avg_result(div)
    }

    fn shard_and_squash_aggregate_expr(
        &self,
        expr: &AggregateExpr,
        op: mimir_promql::ItemType,
    ) -> Result<Expr, String> {
        let mut children = Vec::with_capacity(self.shards);
        for shard in 0..self.shards {
            let mut sub_summer = self.copy_with_cur_shard(shard);
            let inner = expr
                .expr
                .as_deref()
                .ok_or_else(|| "aggregate expression has no child".to_string())?;
            let sharded = map_expr_recursive_with_ctx(
                &mut sub_summer,
                &MapContext::background(),
                clone_expr(inner)?,
            )?;
            let param = match &expr.param {
                Some(p) => Some(Box::new(clone_expr(p)?)),
                None => None,
            };
            let agg = AggregateExpr {
                op,
                expr: Some(Box::new(sharded)),
                param,
                without: expr.without,
                pos_range: expr.pos_range,
                grouping: expr.grouping.clone(),
                unquoted_utf8_names: expr.unquoted_utf8_names,
            };
            children.push(EmbeddedQuery::new(
                Expr::Aggregate(Box::new(agg)),
                self.shard_labeller.get_params(shard),
            ));
        }
        self.squasher.squash(&children)
    }

    fn shard_bin_op(&self, expr: &BinaryExpr) -> Result<Option<Expr>, String> {
        if !is_shardable_bin_op(expr) {
            return Ok(None);
        }
        if expr.vector_matching.is_some() {
            return Err(format!(
                "tried to shard a bin op with vector matching: {}",
                expr.to_string()
            ));
        }
        self.stats.add_sharded_queries(self.shards as i64);
        let mut children = Vec::with_capacity(self.shards);
        for shard in 0..self.shards {
            let mut sub_summer = self.copy_with_cur_shard(shard);
            let lhs = map_expr_recursive_with_ctx(
                &mut sub_summer,
                &MapContext::background(),
                clone_expr(&expr.lhs)?,
            )?;
            let rhs = map_expr_recursive_with_ctx(
                &mut sub_summer,
                &MapContext::background(),
                clone_expr(&expr.rhs)?,
            )?;
            children.push(EmbeddedQuery::new(
                Expr::Binary(Box::new(BinaryExpr {
                    unquoted_utf8_names: expr.unquoted_utf8_names,
                    lhs: Box::new(lhs),
                    op: expr.op,
                    rhs: Box::new(rhs),
                    vector_matching: None,
                    return_bool: expr.return_bool,
                })),
                self.shard_labeller.get_params(shard),
            ));
        }
        Ok(Some(self.squasher.squash(&children)?))
    }

    fn shard_vector_selector(
        &self,
        shard: usize,
        selector: &VectorSelector,
    ) -> Result<Expr, String> {
        let Some(shard_matcher) = self.shard_labeller.get_label_matcher(shard)? else {
            return Ok(Expr::VectorSelector(Box::new(selector.clone())));
        };
        let mut cloned = clone_vector_selector(selector)?;
        cloned.label_matchers.insert(0, shard_matcher);
        Ok(Expr::VectorSelector(Box::new(cloned)))
    }
}

fn is_shardable_bin_op(expr: &BinaryExpr) -> bool {
    matches!(
        expr.op,
        mimir_promql::ItemType::Gtr
            | mimir_promql::ItemType::Gte
            | mimir_promql::ItemType::Lss
            | mimir_promql::ItemType::Lte
            | mimir_promql::ItemType::TrimUpper
            | mimir_promql::ItemType::TrimLower
    )
}

pub fn is_info_call(call: &Call) -> bool {
    call.func.name == "info"
}

pub fn is_subquery_call(call: &Call) -> bool {
    call.args.0.iter().any(is_subquery_call_visit)
}

fn is_subquery_call_visit(expr: &Expr) -> bool {
    match expr {
        Expr::Paren(p) => is_subquery_call_visit(&p.expr),
        Expr::Subquery(_) => true,
        _ => false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardingAnalysisResult {
    pub will_shard_all_selectors: bool,
    pub sharded_selectors: i64,
}

impl ShardingAnalysisResult {
    pub fn unsharded() -> Self {
        Self {
            will_shard_all_selectors: false,
            sharded_selectors: 0,
        }
    }

    pub fn sharded(selectors: i64) -> Self {
        Self {
            will_shard_all_selectors: true,
            sharded_selectors: selectors,
        }
    }
}

#[derive(Clone)]
pub struct ShardingAnalyzer {
    cache: HashMap<String, ShardingAnalysisResult>,
}

impl Default for ShardingAnalyzer {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardingAnalyzer {
    pub fn new() -> Self {
        Self {
            cache: HashMap::new(),
        }
    }

    pub fn analyze(&mut self, expr: &Expr) -> Result<ShardingAnalysisResult, String> {
        let key = expr.to_string();
        if let Some(cached) = self.cache.get(&key) {
            return Ok(*cached);
        }
        let result = self.analyze_uncached(expr)?;
        self.cache.insert(key, result);
        Ok(result)
    }

    fn analyze_uncached(&mut self, expr: &Expr) -> Result<ShardingAnalysisResult, String> {
        match expr {
            Expr::VectorSelector(_) | Expr::MatrixSelector(_) => {
                Ok(ShardingAnalysisResult::unsharded())
            }
            Expr::Paren(e) => self.analyze(&e.expr),
            Expr::StepInvariant(e) => self.analyze(&e.expr),
            Expr::Aggregate(e) => {
                if can_parallelize(expr) {
                    let count = if e.op == mimir_promql::ItemType::Avg {
                        2
                    } else {
                        1
                    };
                    return Ok(ShardingAnalysisResult::sharded(count));
                }
                let mut result = match &e.expr {
                    Some(inner) => self.analyze(inner)?,
                    None => ShardingAnalysisResult::sharded(0),
                };
                if !result.will_shard_all_selectors {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                if let Some(param) = &e.param {
                    let param_result = self.analyze(param)?;
                    if !param_result.will_shard_all_selectors {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                    result.sharded_selectors += param_result.sharded_selectors;
                }
                Ok(result)
            }
            Expr::Binary(e) => {
                if is_shardable_bin_op(e) && can_parallelize(expr) {
                    return Ok(ShardingAnalysisResult::sharded(1));
                }
                let lhs = self.analyze(&e.lhs)?;
                if !lhs.will_shard_all_selectors {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                let rhs = self.analyze(&e.rhs)?;
                if !rhs.will_shard_all_selectors {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                Ok(ShardingAnalysisResult::sharded(
                    lhs.sharded_selectors + rhs.sharded_selectors,
                ))
            }
            Expr::Call(e) => {
                if is_subquery_call(e) {
                    if contains_aggregate_expr(expr) {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                    if !can_parallelize(expr) {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                    return Ok(ShardingAnalysisResult::sharded(1));
                }
                if is_info_call(e) {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                for arg in args_with_defaults(e) {
                    let result = self.analyze(&arg)?;
                    if !result.will_shard_all_selectors {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                }
                Ok(ShardingAnalysisResult::sharded(count_selectors(expr)))
            }
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) => {
                Ok(ShardingAnalysisResult::sharded(0))
            }
            Expr::Unary(e) => self.analyze(&e.expr),
            Expr::Subquery(_) => Ok(ShardingAnalysisResult::unsharded()),
            Expr::Duration(_) => Err(format!(
                "unexpected expression type {} in ShardingAnalyzer.Analyze",
                expr.to_string()
            )),
        }
    }
}

pub fn count_selectors(expr: &Expr) -> i64 {
    match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => 1,
        _ => expr.children().iter().map(count_selectors).sum(),
    }
}

#[allow(dead_code)]
fn matrix_selector_range_ns(selector: &MatrixSelector) -> i64 {
    selector.range_ns
}

fn number_literal_zero() -> mimir_promql::NumberLiteral {
    mimir_promql::NumberLiteral {
        val: 0.0,
        duration: false,
        pos_range: mimir_promql::PositionRange::new(0, 0),
    }
}
