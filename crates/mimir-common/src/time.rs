//! Time conversion, parsing, jitter and Unix-seconds JSON helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/util/time.go

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};

pub const NANOS_PER_MILLI: i64 = 1_000_000;

pub fn time_to_millis(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64 * 1000 + i64::from(d.subsec_millis()),
        Err(e) => {
            let nanos = e.duration().as_nanos();
            let millis = nanos / 1_000_000 + u128::from(nanos % 1_000_000 != 0);
            -(i64::try_from(millis).unwrap_or(i64::MAX))
        }
    }
}

pub fn time_from_millis(ms: i64) -> DateTime<Utc> {
    let secs = ms.div_euclid(1000);
    let millis = ms.rem_euclid(1000) as u32;
    DateTime::<Utc>::from_timestamp(secs, millis * 1_000_000).unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

/// Go time.Time.String() for UTC (used by FormatTimeMillis).
pub fn format_time_millis(ms: i64) -> String {
    time_from_millis(ms)
        .format("%Y-%m-%d %H:%M:%S%.f +0000 UTC")
        .to_string()
}

pub fn format_rfc3339(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        sec_of_day / 3600,
        (sec_of_day % 3600) / 60,
        sec_of_day % 60
    )
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = (z - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_prime + 2) / 5 + 1) as u32;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    } as u32;
    if month <= 2 {
        year += 1;
    }
    (year, month, day)
}

pub fn parse_time(s: &str) -> Result<i64, String> {
    if let Ok(t) = s.parse::<f64>() {
        let secs = t.trunc() as i64;
        let millis = (t.fract() * 1000.0).round() as i64;
        let tm = DateTime::<Utc>::from_timestamp(secs, 0)
            .ok_or_else(|| format!("cannot parse {s:?} to a valid timestamp"))?;
        return Ok(time_to_millis(tm.into()) + millis);
    }
    if let Ok(tm) = DateTime::parse_from_rfc3339(s) {
        return Ok(time_to_millis(tm.with_timezone(&Utc).into()));
    }
    Err(format!("cannot parse {s:?} to a valid timestamp"))
}

pub fn parse_duration_ms(s: &str) -> Result<i64, String> {
    if let Ok(d) = s.parse::<f64>() {
        let ms = d * 1000.0;
        if ms > i64::MAX as f64 || ms < i64::MIN as f64 {
            return Err(format!(
                "cannot parse {s:?} to a valid duration. It overflows int64"
            ));
        }
        return Ok(ms as i64);
    }
    parse_prometheus_duration(s)
        .map(|d| d / 1_000_000)
        .ok_or_else(|| format!("cannot parse {s:?} to a valid duration"))
}

fn parse_prometheus_duration(s: &str) -> Option<i64> {
    let mut rest = s;
    let mut total_ms: i64 = 0;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        let value: i64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let unit_end = rest
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(rest.len());
        let unit = &rest[..unit_end];
        rest = &rest[unit_end..];
        let multiplier = match unit {
            "ms" => 1,
            "s" => 1000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 604_800_000,
            "y" => 31_536_000_000,
            _ => return None,
        };
        total_ms = total_ms.checked_add(value.checked_mul(multiplier)?)?;
    }
    Some(total_ms)
}

pub fn duration_with_jitter(input: Duration, variance_perc: f64) -> Duration {
    let variance = (input.as_nanos() as f64 * variance_perc) as i128;
    if variance <= 0 {
        return input;
    }
    let jitter = rand::random::<u64>() as i128 % (variance * 2) - variance;
    let nanos = input.as_nanos() as i128 + jitter;
    Duration::from_nanos(nanos.max(0) as u64)
}

pub fn duration_with_positive_jitter(input: Duration, variance_perc: f64) -> Duration {
    let variance = (input.as_nanos() as f64 * variance_perc) as i128;
    if variance <= 0 {
        return input;
    }
    let jitter = rand::random::<u64>() as i128 % variance;
    Duration::from_nanos((input.as_nanos() as i128 + jitter).max(0) as u64)
}

pub fn duration_with_negative_jitter(input: Duration, variance_perc: f64) -> Duration {
    let variance = (input.as_nanos() as f64 * variance_perc) as i128;
    if variance <= 0 {
        return input;
    }
    let jitter = rand::random::<u64>() as i128 % variance;
    Duration::from_nanos((input.as_nanos() as i128 - jitter).max(0) as u64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UnixSeconds(pub i64);

impl UnixSeconds {
    pub fn from_time(t: SystemTime) -> Self {
        let secs = match t.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs() as i64,
            Err(e) => -(e.duration().as_secs() as i64),
        };
        Self(secs)
    }

    pub fn time(self) -> SystemTime {
        if self.0 >= 0 {
            UNIX_EPOCH + Duration::from_secs(self.0 as u64)
        } else {
            UNIX_EPOCH - Duration::from_secs(self.0.unsigned_abs())
        }
    }

    pub fn as_secs(self) -> i64 {
        self.0
    }
}

impl serde::Serialize for UnixSeconds {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_i64(self.0)
    }
}

impl<'de> serde::Deserialize<'de> for UnixSeconds {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self(i64::deserialize(deserializer)?))
    }
}

/// Prometheus MinTime and MaxTime constants (web/api/v1/api.go).
pub fn prometheus_min_time() -> SystemTime {
    let secs = i64::MIN / 1000 + 62_135_596_801;
    if secs >= 0 {
        UNIX_EPOCH + Duration::from_secs(secs as u64)
    } else {
        UNIX_EPOCH - Duration::from_secs(secs.unsigned_abs())
    }
}

pub fn prometheus_max_time() -> SystemTime {
    let secs = i64::MAX / 1000 - 62_135_596_801;
    UNIX_EPOCH + Duration::from_secs(secs as u64) + Duration::from_nanos(999_999_999)
}
