//! Go `time` package calendar arithmetic (UTC), bit-for-bit including the wrap-around
//! behaviour for out-of-range instants, which PromQL's date functions reach through
//! `time.Unix(int64(math.Floor(v)), 0)` for infinite, NaN or huge sample values.
//!
//! Ported from Go's src/time/time.go (absSeconds / absDays / dateToAbsDays) and the amd64
//! float-to-int conversion semantics of the Go compiler.

const ABSOLUTE_YEARS: i128 = 292_277_022_400;
const SECONDS_PER_DAY: i128 = 86_400;
const MARCH_THRU_DECEMBER: i128 = 306;
const INTERNAL_TO_ABSOLUTE: i64 =
    ((ABSOLUTE_YEARS / 400 * 146_097 + MARCH_THRU_DECEMBER) * SECONDS_PER_DAY) as i64;
const UNIX_TO_INTERNAL: i64 = (719_162 * SECONDS_PER_DAY) as i64;
const UNIX_TO_ABSOLUTE: i64 = UNIX_TO_INTERNAL.wrapping_add(INTERNAL_TO_ABSOLUTE);
const ABSOLUTE_YEARS_U64: u64 = ABSOLUTE_YEARS as u64;

/// Go `int64(f)` on amd64 (CVTTSD2SQ): NaN and anything outside the int64 range yield
/// math.MinInt64.
pub fn go_float_to_i64(f: f64) -> i64 {
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    if f.is_nan() || f >= TWO_POW_63 || f < -TWO_POW_63 {
        i64::MIN
    } else {
        f as i64
    }
}

/// A UTC instant reduced to Go's "absolute seconds" (seconds since March 1, -292277022400).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GoUtc {
    abs: u64,
}

struct Split {
    century: u64,
    cyear: u32,
    ayday: u32,
}

fn split_days(days: u64) -> Split {
    let d = days.wrapping_mul(4).wrapping_add(3);
    let century = d / 146_097;
    let cd = ((d % 146_097) as u32) | 3;
    let prod = 2_939_745u64 * cd as u64;
    let hi = (prod >> 32) as u32;
    let lo = prod as u32;
    Split {
        century,
        cyear: hi,
        ayday: lo / 2_939_745 / 4,
    }
}

fn split_ayday(ayday: u32) -> (u32, u32) {
    let d = 2141u32.wrapping_mul(ayday).wrapping_add(197_913);
    (d >> 16, 1 + (d & 0xFFFF) / 2141)
}

fn jan_feb(ayday: u32) -> u32 {
    u32::from(ayday >= MARCH_THRU_DECEMBER as u32)
}

fn go_year(s: &Split, jf: u32) -> i64 {
    (s.century.wrapping_mul(100).wrapping_sub(ABSOLUTE_YEARS_U64)) as i64
        + s.cyear as i64
        + jf as i64
}

/// Go dateToAbsDays.
fn date_to_abs_days(year: i64, month: u32, day: i64) -> u64 {
    let jf = u32::from(month < 3);
    let amonth = month + 12 * jf;
    let y = (year as u64)
        .wrapping_sub(jf as u64)
        .wrapping_add(ABSOLUTE_YEARS_U64);
    let ayday = (979 * amonth - 2919) >> 5;
    let century = y / 100;
    let cyear = (y % 100) as u32;
    let cday = 1461 * cyear / 4;
    let centurydays = 146_097u64.wrapping_mul(century) / 4;
    centurydays.wrapping_add(((cday + ayday) as i64).wrapping_add(day).wrapping_sub(1) as u64)
}

impl GoUtc {
    /// `time.Unix(sec, 0).UTC()`.
    pub fn from_unix(sec: i64) -> Self {
        GoUtc {
            abs: sec.wrapping_add(UNIX_TO_ABSOLUTE) as u64,
        }
    }

    fn days(self) -> u64 {
        self.abs / 86_400
    }

    pub fn year(self) -> i64 {
        let s = split_days(self.days());
        go_year(&s, jan_feb(s.ayday))
    }

    pub fn month(self) -> u32 {
        let s = split_days(self.days());
        let (amonth, _) = split_ayday(s.ayday);
        amonth - jan_feb(s.ayday) * 12
    }

    pub fn day(self) -> u32 {
        let s = split_days(self.days());
        split_ayday(s.ayday).1
    }

    /// Sunday = 0.
    pub fn weekday(self) -> u32 {
        ((self.days() + 3) % 7) as u32
    }

    pub fn hour(self) -> u32 {
        ((self.abs % 86_400) as i64 / 3600) as u32
    }

    pub fn minute(self) -> u32 {
        ((self.abs % 3600) as i64 / 60) as u32
    }

    pub fn year_day(self) -> u32 {
        let s = split_days(self.days());
        let jf = jan_feb(s.ayday);
        let leap =
            u32::from(s.cyear.is_multiple_of(4) && (s.cyear != 0 || s.century.is_multiple_of(4)));
        (s.ayday as i64 + 60 + (leap & !jf) as i64 - 365 * jf as i64) as u32
    }

    /// `32 - time.Date(t.Year(), t.Month(), 32, 0, 0, 0, 0, time.UTC).Day()`.
    pub fn days_in_month(self) -> u32 {
        let days = date_to_abs_days(self.year(), self.month(), 32);
        let normalized = GoUtc {
            abs: days.wrapping_mul(86_400),
        };
        32u32.wrapping_sub(normalized.day())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_and_leap_day() {
        let t = GoUtc::from_unix(0);
        assert_eq!(
            (t.year(), t.month(), t.day(), t.weekday(), t.year_day()),
            (1970, 1, 1, 4, 1)
        );
        let t = GoUtc::from_unix(951_782_400 + 3600 * 5 + 60 * 7);
        assert_eq!(
            (t.year(), t.month(), t.day(), t.hour(), t.minute()),
            (2000, 2, 29, 5, 7)
        );
        assert_eq!((t.year_day(), t.days_in_month()), (60, 29));
    }

    #[test]
    fn before_epoch() {
        let t = GoUtc::from_unix(-1);
        assert_eq!(
            (t.year(), t.month(), t.day(), t.hour(), t.minute()),
            (1969, 12, 31, 23, 59)
        );
    }

    #[test]
    fn out_of_range_float_conversion_matches_amd64() {
        assert_eq!(go_float_to_i64(f64::NAN), i64::MIN);
        assert_eq!(go_float_to_i64(f64::INFINITY), i64::MIN);
        assert_eq!(go_float_to_i64(f64::NEG_INFINITY), i64::MIN);
        assert_eq!(go_float_to_i64(1e300), i64::MIN);
        assert_eq!(go_float_to_i64(-2.5), -2);
    }
}
