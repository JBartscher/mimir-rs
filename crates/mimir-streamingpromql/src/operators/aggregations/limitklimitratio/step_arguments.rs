//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/limitklimitratio/step_arguments.go.

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::annotations::{Annotations, Error};
use crate::types::operator::ScalarOperator;
use crate::types::pool::{get_fpoint_slice, put_fpoint_slice};

pub trait LimitArgument: Send {
    fn annotations(&self) -> &Annotations;
    fn close(&mut self, tracker: &MemoryConsumptionTracker);
}

pub struct LimitRatioArgument {
    pub ratios: Vec<f64>,
    annotations: Annotations,
}

impl LimitRatioArgument {
    pub fn new(
        param: &mut dyn ScalarOperator,
        step_count: usize,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(Self, usize), Error> {
        let mut values = param.get_values()?;
        let mut ratios = Vec::with_capacity(step_count);
        let mut annotations = Annotations::new();
        let mut above = false;
        let mut below = false;
        let mut zeros = 0;
        for step in 0..step_count {
            let mut value = values.samples.get(step).map(|p| p.f).unwrap_or(f64::NAN);
            if value.is_nan() {
                return Err("Ratio value is NaN".into());
            }
            if value > 1.0 {
                if !above {
                    annotations.add(crate::types::annotations::new_invalid_ratio_warning(
                        value,
                        1.0,
                        param.expression_position(),
                    ));
                    above = true;
                }
                value = 1.0;
            } else if value < -1.0 {
                if !below {
                    annotations.add(crate::types::annotations::new_invalid_ratio_warning(
                        value,
                        -1.0,
                        param.expression_position(),
                    ));
                    below = true;
                }
                value = -1.0;
            }
            if value == 0.0 {
                zeros += 1;
            }
            ratios.push(value);
        }
        let mut samples = std::mem::take(&mut values.samples);
        put_fpoint_slice(&mut samples, tracker);
        Ok((
            Self {
                ratios,
                annotations,
            },
            zeros,
        ))
    }
}

impl LimitArgument for LimitRatioArgument {
    fn annotations(&self) -> &Annotations {
        &self.annotations
    }

    fn close(&mut self, _: &MemoryConsumptionTracker) {
        self.ratios.clear();
    }
}

pub struct LimitKArgument {
    pub k: Vec<i64>,
    pub k_max: i64,
}

impl LimitKArgument {
    pub fn new(
        param: &mut dyn ScalarOperator,
        step_count: usize,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(Self, usize), Error> {
        let mut values = param.get_values()?;
        let mut k = Vec::with_capacity(step_count);
        let mut k_max = 0i64;
        let mut zeros = 0;
        for step in 0..step_count {
            let value = values.samples.get(step).map(|p| p.f).unwrap_or(f64::NAN);
            validate_limitk_param(value)?;
            let value = (value as i64).max(0);
            if value > 0 {
                k_max = k_max.max(value);
            } else {
                zeros += 1;
            }
            k.push(value);
        }
        let mut samples = std::mem::take(&mut values.samples);
        put_fpoint_slice(&mut samples, tracker);
        Ok((Self { k, k_max }, zeros))
    }
}

impl LimitArgument for LimitKArgument {
    fn annotations(&self) -> &Annotations {
        static EMPTY: std::sync::LazyLock<Annotations> = std::sync::LazyLock::new(Annotations::new);
        &EMPTY
    }

    fn close(&mut self, _: &MemoryConsumptionTracker) {
        self.k.clear();
    }
}

pub fn validate_limitk_param(value: f64) -> Result<(), Error> {
    if value.is_nan() {
        return Err("Parameter value is NaN".into());
    }
    if value <= i64::MIN as f64 {
        return Err(format!(
            "Scalar value {} underflows int64",
            format_parameter_value(value)
        )
        .into());
    }
    if value >= i64::MAX as f64 {
        return Err(format!(
            "Scalar value {} overflows int64",
            format_parameter_value(value)
        )
        .into());
    }
    Ok(())
}

fn format_parameter_value(value: f64) -> String {
    if value == f64::INFINITY {
        return "+Inf".to_string();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    value.to_string()
}

#[allow(dead_code)]
fn _unused(
    param: &mut dyn ScalarOperator,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    let mut values = get_fpoint_slice(0, tracker)?;
    values.clear();
    let _ = param;
    Ok(())
}
