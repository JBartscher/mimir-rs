//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/astmapper.go,
//! parallel.go and sharding.go (only the pieces used by MQE query sharding).

use std::cell::Cell;
use std::rc::Rc;

use mimir_promql::{Expr, Function, ItemType, ValueType, VectorMatchCardinality};

pub const SHARD_LABEL: &str = "__query_shard__";
pub const CONCAT_FUNCTION_NAME: &str = "__sharded_concat__";
pub const AVG_FUNCTION_NAME: &str = "__sharded_avg__";
pub const SUBQUERY_SPINOFF_METRIC_NAME: &str = "__subquery_spinoff__";

pub fn concat_function() -> Function {
    Function {
        name: CONCAT_FUNCTION_NAME.to_string(),
        arg_types: vec![ValueType::Vector],
        variadic: -1,
        return_type: ValueType::Vector,
        experimental: false,
    }
}

pub fn avg_function() -> Function {
    Function {
        name: AVG_FUNCTION_NAME.to_string(),
        arg_types: vec![ValueType::Vector],
        variadic: 0,
        return_type: ValueType::Vector,
        experimental: false,
    }
}

pub trait Squasher: Send + Sync {
    fn squash(&self, exprs: Vec<Expr>) -> Result<Expr, String>;
    fn wrap_avg_result(&self, expr: Expr) -> Result<Expr, String>;
}

pub struct ConcatSquasher;

impl Squasher for ConcatSquasher {
    fn squash(&self, exprs: Vec<Expr>) -> Result<Expr, String> {
        Ok(Expr::Call(Box::new(mimir_promql::Call {
            func: concat_function(),
            args: mimir_promql::Expressions(exprs),
            pos_range: Default::default(),
        })))
    }

    fn wrap_avg_result(&self, expr: Expr) -> Result<Expr, String> {
        Ok(Expr::Call(Box::new(mimir_promql::Call {
            func: avg_function(),
            args: mimir_promql::Expressions(vec![expr]),
            pos_range: Default::default(),
        })))
    }
}

pub fn children(expr: &Expr) -> Vec<Expr> {
    expr.children()
}

pub fn children_mut(expr: &mut Expr) -> Vec<&mut Expr> {
    match expr {
        Expr::Aggregate(a) => {
            let mut out = Vec::new();
            if let Some(expr) = &mut a.expr {
                out.push(expr.as_mut());
            }
            if let Some(param) = &mut a.param {
                out.push(param.as_mut());
            }
            out
        }
        Expr::Binary(b) => vec![b.lhs.as_mut(), b.rhs.as_mut()],
        Expr::Call(c) => c.args.0.iter_mut().collect(),
        Expr::MatrixSelector(ms) => vec![ms.vector_selector.as_mut()],
        Expr::Subquery(s) => vec![s.expr.as_mut()],
        Expr::Paren(p) => vec![p.expr.as_mut()],
        Expr::Unary(u) => vec![u.expr.as_mut()],
        Expr::StepInvariant(s) => vec![s.expr.as_mut()],
        Expr::Duration(d) => {
            let mut out = Vec::new();
            if let Some(lhs) = &mut d.lhs {
                out.push(lhs.as_mut());
            }
            if let Some(rhs) = &mut d.rhs {
                out.push(rhs.as_mut());
            }
            out
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => Vec::new(),
    }
}

pub fn any_node<F>(expr: &Expr, predicate: &mut F) -> bool
where
    F: FnMut(&Expr) -> bool,
{
    if predicate(expr) {
        return true;
    }
    for child in expr.children() {
        if any_node(&child, predicate) {
            return true;
        }
    }
    false
}

pub fn count_selectors(expr: &Expr) -> usize {
    match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => 1,
        _ => expr.children().iter().map(count_selectors).sum(),
    }
}

pub fn contains_aggregate_expr(expr: &Expr) -> bool {
    any_node(expr, &mut |node| matches!(node, Expr::Aggregate(_)))
}

pub fn is_constant_scalar(expr: &Expr) -> bool {
    !any_node(expr, &mut |node| match node {
        Expr::NumberLiteral(_) | Expr::Unary(_) | Expr::Paren(_) | Expr::StepInvariant(_) => false,
        Expr::Binary(b) => b.return_bool,
        Expr::Call(c) => c.func.name != "time",
        _ => true,
    })
}

fn summable_aggregate(op: ItemType) -> bool {
    matches!(
        op,
        ItemType::Group
            | ItemType::Sum
            | ItemType::Min
            | ItemType::Max
            | ItemType::Count
            | ItemType::Avg
            | ItemType::TopK
            | ItemType::BottomK
    )
}

fn parallelizable_func(name: &str) -> bool {
    !matches!(
        name,
        "absent"
            | "absent_over_time"
            | "histogram_quantile"
            | "histogram_quantiles"
            | "limitk"
            | "limit_ratio"
            | "sort_desc"
            | "sort_by_label"
            | "sort_by_label_desc"
            | "sort"
            | "time"
            | "vector"
    )
}

fn funcs_with_default_time_arg(name: &str) -> bool {
    matches!(
        name,
        "day_of_month"
            | "day_of_week"
            | "day_of_year"
            | "days_in_month"
            | "hour"
            | "minute"
            | "month"
            | "year"
    )
}

fn time_call() -> Expr {
    Expr::Call(Box::new(mimir_promql::Call {
        func: mimir_promql::FUNCTIONS
            .get("time")
            .cloned()
            .unwrap_or_else(|| Function {
                name: "time".to_string(),
                arg_types: Vec::new(),
                variadic: 0,
                return_type: ValueType::Scalar,
                experimental: false,
            }),
        args: mimir_promql::Expressions(Vec::new()),
        pos_range: Default::default(),
    }))
}

pub fn args_with_defaults(call: &mimir_promql::Call) -> Vec<Expr> {
    if funcs_with_default_time_arg(&call.func.name) && call.args.0.is_empty() {
        return vec![time_call()];
    }
    call.args.0.clone()
}

pub fn can_parallelize(expr: &Expr) -> bool {
    match expr {
        Expr::Aggregate(a) => {
            if !summable_aggregate(a.op) {
                return false;
            }
            if matches!(a.op, ItemType::TopK | ItemType::BottomK)
                && !a.param.as_deref().is_some_and(is_constant_scalar)
            {
                return false;
            }
            if a.expr.as_deref().is_some_and(contains_aggregate_expr) {
                return false;
            }
            a.expr.as_deref().is_none_or(can_parallelize)
        }
        Expr::Binary(b) => {
            if b.vector_matching.is_some() || b.return_bool {
                return false;
            }
            let parallelizable = |a: &Expr, b: &Expr| {
                can_parallelize(a)
                    && !contains_aggregate_expr(a)
                    && !is_constant_scalar(a)
                    && is_constant_scalar(b)
            };
            parallelizable(&b.lhs, &b.rhs) || parallelizable(&b.rhs, &b.lhs)
        }
        Expr::Call(c) => {
            if !parallelizable_func(&c.func.name) {
                return false;
            }
            args_with_defaults(c).iter().all(can_parallelize)
        }
        Expr::Subquery(s) => !contains_aggregate_expr(expr) && can_parallelize(&s.expr),
        Expr::Paren(p) => can_parallelize(&p.expr),
        Expr::StepInvariant(s) => can_parallelize(&s.expr),
        Expr::Unary(u) => can_parallelize(&u.expr),
        Expr::MatrixSelector(_)
        | Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::VectorSelector(_) => true,
        Expr::Duration(_) => false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardingAnalysisResult {
    pub will_shard_all_selectors: bool,
    pub sharded_selectors: usize,
}

impl ShardingAnalysisResult {
    fn unsharded() -> Self {
        Self {
            will_shard_all_selectors: false,
            sharded_selectors: 0,
        }
    }

    fn sharded(sharded_selectors: usize) -> Self {
        Self {
            will_shard_all_selectors: true,
            sharded_selectors,
        }
    }
}

pub struct ShardingAnalyzer;

impl ShardingAnalyzer {
    pub fn analyze(&self, expr: &Expr) -> Result<ShardingAnalysisResult, String> {
        match expr {
            Expr::VectorSelector(_) | Expr::MatrixSelector(_) => {
                Ok(ShardingAnalysisResult::unsharded())
            }
            Expr::Paren(p) => self.analyze(&p.expr),
            Expr::StepInvariant(s) => self.analyze(&s.expr),
            Expr::Aggregate(a) => {
                if can_parallelize(expr) {
                    let selector_count = if a.op == ItemType::Avg { 2 } else { 1 };
                    return Ok(ShardingAnalysisResult::sharded(selector_count));
                }
                let Some(inner) = &a.expr else {
                    return Ok(ShardingAnalysisResult::unsharded());
                };
                let mut result = self.analyze(inner)?;
                if !result.will_shard_all_selectors {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                if let Some(param) = &a.param {
                    let param_result = self.analyze(param)?;
                    if !param_result.will_shard_all_selectors {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                    result.sharded_selectors += param_result.sharded_selectors;
                }
                Ok(result)
            }
            Expr::Binary(b) => {
                if is_shardable_bin_op(b.op) && can_parallelize(expr) {
                    return Ok(ShardingAnalysisResult::sharded(1));
                }
                let lhs = self.analyze(&b.lhs)?;
                if !lhs.will_shard_all_selectors {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                let rhs = self.analyze(&b.rhs)?;
                if !rhs.will_shard_all_selectors {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                Ok(ShardingAnalysisResult::sharded(
                    lhs.sharded_selectors + rhs.sharded_selectors,
                ))
            }
            Expr::Call(c) => {
                if is_subquery_call(c) {
                    if contains_aggregate_expr(expr) {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                    if !can_parallelize(expr) {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                    return Ok(ShardingAnalysisResult::sharded(1));
                }
                if c.func.name == "info" {
                    return Ok(ShardingAnalysisResult::unsharded());
                }
                for arg in args_with_defaults(c) {
                    if !self.analyze(&arg)?.will_shard_all_selectors {
                        return Ok(ShardingAnalysisResult::unsharded());
                    }
                }
                Ok(ShardingAnalysisResult::sharded(count_selectors(expr)))
            }
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) => {
                Ok(ShardingAnalysisResult::sharded(0))
            }
            Expr::Unary(u) => self.analyze(&u.expr),
            Expr::Subquery(_) => Ok(ShardingAnalysisResult::unsharded()),
            Expr::Duration(_) => Ok(ShardingAnalysisResult::unsharded()),
        }
    }
}

pub fn is_shardable_bin_op(op: ItemType) -> bool {
    matches!(
        op,
        ItemType::Gtr
            | ItemType::Gte
            | ItemType::Lss
            | ItemType::Lte
            | ItemType::TrimUpper
            | ItemType::TrimLower
    )
}

pub fn is_subquery_call(call: &mimir_promql::Call) -> bool {
    call.args.0.iter().any(is_subquery_call_visit)
}

fn is_subquery_call_visit(expr: &Expr) -> bool {
    match expr {
        Expr::Paren(p) => is_subquery_call_visit(&p.expr),
        Expr::Subquery(_) => true,
        _ => false,
    }
}

pub fn contains_spun_off_subquery(expr: &Expr) -> bool {
    any_node(expr, &mut |node| {
        let Expr::MatrixSelector(ms) = node else {
            return false;
        };
        let Expr::VectorSelector(vs) = ms.vector_selector.as_ref() else {
            return false;
        };
        vs.label_matchers.iter().any(|m| {
            m.name == mimir_promql::labels::METRIC_NAME
                && m.match_type == mimir_promql::labels::MatchType::Equal
                && m.value == SUBQUERY_SPINOFF_METRIC_NAME
        })
    })
}

pub struct QueryShardSummer {
    shards: usize,
    current_shard: Option<usize>,
    squasher: Rc<dyn Squasher>,
    pub sharded_queries: Rc<Cell<usize>>,
}

impl QueryShardSummer {
    pub fn new(shards: usize, squasher: Rc<dyn Squasher>) -> Self {
        Self {
            shards,
            current_shard: None,
            squasher,
            sharded_queries: Rc::new(Cell::new(0)),
        }
    }

    fn with_shard(&self, shard: usize) -> Self {
        Self {
            shards: self.shards,
            current_shard: Some(shard),
            squasher: Rc::clone(&self.squasher),
            sharded_queries: Rc::clone(&self.sharded_queries),
        }
    }

    fn add_sharded_queries(&self, count: usize) {
        self.sharded_queries.set(self.sharded_queries.get() + count);
    }

    pub fn map(&mut self, expr: &mut Expr) -> Result<(), String> {
        // Clone the node so decisions can be made without holding a mutable borrow
        // of the tree while recursing.
        match expr.clone() {
            Expr::Aggregate(agg) => {
                if self.current_shard.is_some() {
                    if let Expr::Aggregate(a) = expr {
                        if let Some(inner) = &mut a.expr {
                            self.map(inner)?;
                        }
                        if let Some(param) = &mut a.param {
                            self.map(param)?;
                        }
                    }
                    return Ok(());
                }
                if can_parallelize(&Expr::Aggregate(agg.clone())) {
                    *expr = self.shard_aggregate(&agg)?;
                    return Ok(());
                }
                if let Expr::Aggregate(a) = expr {
                    if let Some(inner) = &mut a.expr {
                        self.map(inner)?;
                    }
                    if let Some(param) = &mut a.param {
                        self.map(param)?;
                    }
                }
            }
            Expr::VectorSelector(vs) => {
                if let Some(shard) = self.current_shard {
                    *expr = self.shard_vector_selector(&vs, shard)?;
                }
            }
            Expr::Call(call) => {
                if self.current_shard.is_none() {
                    if is_subquery_call(&call) {
                        let call_expr = Expr::Call(call.clone());
                        if contains_aggregate_expr(&call_expr) {
                            return Ok(());
                        }
                        if !can_parallelize(&call_expr) {
                            return Ok(());
                        }
                        *expr = self.shard_and_squash_func_call(&call)?;
                        return Ok(());
                    }

                    let analysis = ShardingAnalyzer.analyze(&Expr::Call(call))?;
                    if !analysis.will_shard_all_selectors {
                        return Ok(());
                    }
                } else if call.func.name == "info" {
                    if let Expr::Call(c) = expr {
                        if let Some(first) = c.args.0.first_mut() {
                            self.map(first)?;
                        }
                    }
                    return Ok(());
                }

                if let Expr::Call(c) = expr {
                    for arg in &mut c.args.0 {
                        self.map(arg)?;
                    }
                }
            }
            Expr::Binary(b) => {
                if self.current_shard.is_some() {
                    if let Expr::Binary(binary) = expr {
                        self.map(&mut binary.lhs)?;
                        self.map(&mut binary.rhs)?;
                    }
                    return Ok(());
                }
                if can_parallelize(&Expr::Binary(b.clone())) {
                    *expr = self.shard_bin_op(&b)?;
                    return Ok(());
                }
                let analysis = ShardingAnalyzer.analyze(&Expr::Binary(b))?;
                if !analysis.will_shard_all_selectors {
                    return Ok(());
                }
                if let Expr::Binary(binary) = expr {
                    self.map(&mut binary.lhs)?;
                    self.map(&mut binary.rhs)?;
                }
            }
            Expr::Subquery(_) => {
                if self.current_shard.is_some() {
                    if let Expr::Subquery(s) = expr {
                        self.map(&mut s.expr)?;
                    }
                }
            }
            Expr::MatrixSelector(_) => {
                if let Expr::MatrixSelector(ms) = expr {
                    self.map(&mut ms.vector_selector)?;
                }
            }
            Expr::Paren(_) => {
                if let Expr::Paren(p) = expr {
                    self.map(&mut p.expr)?;
                }
            }
            Expr::Unary(_) => {
                if let Expr::Unary(u) = expr {
                    self.map(&mut u.expr)?;
                }
            }
            Expr::StepInvariant(_) => {
                if let Expr::StepInvariant(s) = expr {
                    self.map(&mut s.expr)?;
                }
            }
            Expr::Duration(_) | Expr::NumberLiteral(_) | Expr::StringLiteral(_) => {}
        }
        Ok(())
    }

    fn shard_vector_selector(
        &self,
        selector: &mimir_promql::VectorSelector,
        shard: usize,
    ) -> Result<Expr, String> {
        let shard_matcher = mimir_promql::labels::LabelMatcher::new(
            mimir_promql::labels::MatchType::Equal,
            SHARD_LABEL,
            shard_label_value(shard, self.shards),
        )
        .map_err(|e| e.to_string())?;
        let mut cloned = selector.clone();
        cloned.label_matchers.insert(0, shard_matcher);
        Ok(Expr::VectorSelector(Box::new(cloned)))
    }

    fn shard_aggregate(&mut self, expr: &mimir_promql::AggregateExpr) -> Result<Expr, String> {
        match expr.op {
            ItemType::Group
            | ItemType::Sum
            | ItemType::Min
            | ItemType::Max
            | ItemType::TopK
            | ItemType::BottomK => {
                self.add_sharded_queries(self.shards);
                let sharded = self.shard_and_squash_aggregate_expr(expr, expr.op)?;
                Ok(Expr::Aggregate(Box::new(mimir_promql::AggregateExpr {
                    op: expr.op,
                    expr: Some(Box::new(sharded)),
                    param: expr.param.clone(),
                    grouping: expr.grouping.clone(),
                    without: expr.without,
                    pos_range: expr.pos_range,
                    unquoted_utf8_names: expr.unquoted_utf8_names,
                })))
            }
            ItemType::Count => {
                self.add_sharded_queries(self.shards);
                let sharded = self.shard_and_squash_aggregate_expr(expr, ItemType::Count)?;
                Ok(Expr::Aggregate(Box::new(mimir_promql::AggregateExpr {
                    op: ItemType::Sum,
                    expr: Some(Box::new(sharded)),
                    param: expr.param.clone(),
                    grouping: expr.grouping.clone(),
                    without: expr.without,
                    pos_range: expr.pos_range,
                    unquoted_utf8_names: expr.unquoted_utf8_names,
                })))
            }
            ItemType::Avg => {
                let sum_expr = self.shard_aggregate_inner(expr, ItemType::Sum)?;
                let count_expr = self.shard_aggregate_inner(expr, ItemType::Count)?;
                let div = Expr::Paren(Box::new(mimir_promql::ParenExpr {
                    expr: Box::new(Expr::Binary(Box::new(mimir_promql::BinaryExpr {
                        op: ItemType::Div,
                        lhs: Box::new(sum_expr),
                        rhs: Box::new(count_expr),
                        vector_matching: Some(mimir_promql::VectorMatching {
                            card: VectorMatchCardinality::OneToOne,
                            matching_labels: Vec::new(),
                            on: false,
                            include: Vec::new(),
                            fill_values: Default::default(),
                        }),
                        return_bool: false,
                        unquoted_utf8_names: false,
                    }))),
                    pos_range: Default::default(),
                }));
                self.squasher.wrap_avg_result(div)
            }
            _ => Ok(Expr::Aggregate(Box::new(expr.clone()))),
        }
    }

    fn shard_aggregate_inner(
        &mut self,
        expr: &mimir_promql::AggregateExpr,
        op: ItemType,
    ) -> Result<Expr, String> {
        self.add_sharded_queries(self.shards);
        let sharded = self.shard_and_squash_aggregate_expr(expr, op)?;
        Ok(Expr::Aggregate(Box::new(mimir_promql::AggregateExpr {
            op: if op == ItemType::Count {
                ItemType::Sum
            } else {
                op
            },
            expr: Some(Box::new(sharded)),
            param: expr.param.clone(),
            grouping: expr.grouping.clone(),
            without: expr.without,
            pos_range: expr.pos_range,
            unquoted_utf8_names: expr.unquoted_utf8_names,
        })))
    }

    fn shard_and_squash_aggregate_expr(
        &mut self,
        expr: &mimir_promql::AggregateExpr,
        op: ItemType,
    ) -> Result<Expr, String> {
        let mut children = Vec::with_capacity(self.shards);
        for shard in 0..self.shards {
            let mut inner = expr.expr.clone().unwrap_or_else(|| {
                Box::new(Expr::NumberLiteral(mimir_promql::NumberLiteral {
                    val: 0.0,
                    duration: false,
                    pos_range: Default::default(),
                }))
            });
            let mut child = self.with_shard(shard);
            child.map(&mut inner)?;

            let param = expr.param.clone();
            children.push(Expr::Aggregate(Box::new(mimir_promql::AggregateExpr {
                op,
                expr: Some(inner),
                param,
                grouping: expr.grouping.clone(),
                without: expr.without,
                pos_range: expr.pos_range,
                unquoted_utf8_names: expr.unquoted_utf8_names,
            })));
        }
        self.squasher.squash(children)
    }

    fn shard_and_squash_func_call(&mut self, call: &mimir_promql::Call) -> Result<Expr, String> {
        self.add_sharded_queries(self.shards);
        let mut children = Vec::with_capacity(self.shards);
        for shard in 0..self.shards {
            let mut cloned = call.clone();
            let mut child = self.with_shard(shard);
            for arg in &mut cloned.args.0 {
                match arg {
                    Expr::Subquery(s) => child.map(&mut s.expr)?,
                    _ => child.map(arg)?,
                }
            }
            children.push(Expr::Call(Box::new(cloned)));
        }
        self.squasher.squash(children)
    }

    fn shard_bin_op(&mut self, expr: &mimir_promql::BinaryExpr) -> Result<Expr, String> {
        if !is_shardable_bin_op(expr.op) {
            return Ok(Expr::Binary(Box::new(expr.clone())));
        }
        if expr.vector_matching.is_some() {
            return Err(format!(
                "tried to shard a bin op with vector matching: {}",
                expr.to_string()
            ));
        }
        self.add_sharded_queries(self.shards);
        let mut children = Vec::with_capacity(self.shards);
        for shard in 0..self.shards {
            let mut lhs = expr.lhs.clone();
            let mut rhs = expr.rhs.clone();
            let mut child = self.with_shard(shard);
            child.map(&mut lhs)?;
            child.map(&mut rhs)?;
            children.push(Expr::Binary(Box::new(mimir_promql::BinaryExpr {
                op: expr.op,
                lhs,
                rhs,
                vector_matching: None,
                return_bool: expr.return_bool,
                unquoted_utf8_names: expr.unquoted_utf8_names,
            })));
        }
        self.squasher.squash(children)
    }
}

pub fn shard_label_value(shard_index: usize, shard_count: usize) -> String {
    format!("{}_of_{}", shard_index + 1, shard_count)
}
