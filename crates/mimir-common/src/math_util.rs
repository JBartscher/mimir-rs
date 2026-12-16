//! Ported from github.com/grafana/mimir/pkg/util/math (digits.go, powertwo.go, rate.go).
//!
//! Ported Go math routines used by PromQL and histogram interpolation.
//! Rust's stdlib transcendental functions differ by a few ULPs from Go's math
//! package. That is enough to break strict Go-vs-Rust differential conformance,
//! so these helpers mirror the Go implementations used by the Mimir oracle.
//! The literals intentionally preserve the exact constants from Go's math
//! package; clippy's generic precision lints would change their bit patterns.

#![allow(clippy::approx_constant, clippy::excessive_precision)]

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::RwLock;
use std::time::Duration;

#[allow(clippy::approx_constant)]
const LN2_HI: f64 = 6.93147180369123816490e-01;
const LN2_LO: f64 = 1.90821492927058770002e-10;
// Go's amd64 Exp uses a different split of ln(2) than its Log.
#[allow(clippy::approx_constant)]
const EXP_LN2_HI: f64 = 0.69314718055966295651160180568695068359375;
const EXP_LN2_LO: f64 = 2.8235290563031577122588448175013436025525412068e-13;

fn normalize(x: f64) -> (f64, i32) {
    const SMALLEST_NORMAL: f64 = 2.2250738585072014e-308;
    if x.abs() < SMALLEST_NORMAL {
        (x * 4503599627370496.0, -52)
    } else {
        (x, 0)
    }
}

/// Go `math.Frexp`.
pub fn frexp(f: f64) -> (f64, i32) {
    if f == 0.0 || f.is_infinite() || f.is_nan() {
        return (f, 0);
    }
    let (f, mut exp) = normalize(f);
    let mut bits = f.to_bits();
    exp += ((bits >> 52) & 0x7ff) as i32 - 1023 + 1;
    bits &= !(0x7ffu64 << 52);
    bits |= 1022u64 << 52;
    (f64::from_bits(bits), exp)
}

/// Go `math.Ldexp`.
pub fn ldexp(frac: f64, exp_delta: i32) -> f64 {
    if frac == 0.0 {
        return frac;
    }
    if frac.is_infinite() || frac.is_nan() {
        return frac;
    }
    let (frac, mut exp) = normalize(frac);
    exp += exp_delta;
    let mut bits = frac.to_bits();
    exp += ((bits >> 52) & 0x7ff) as i32 - 1023;
    if exp < -1075 {
        return 0.0f64.copysign(frac);
    }
    if exp > 1023 {
        return if frac < 0.0 {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        };
    }
    let mut m = 1.0;
    if exp < -1022 {
        exp += 53;
        m = 1.0 / 9007199254740992.0;
    }
    bits &= !(0x7ffu64 << 52);
    bits |= ((exp + 1023) as u64) << 52;
    m * f64::from_bits(bits)
}

/// Go math.Log, including the amd64 assembly path used by the oracle host.
pub fn log(x: f64) -> f64 {
    const L1: f64 = 6.666666666666735130e-01;
    const L2: f64 = 3.999999999940941908e-01;
    const L3: f64 = 2.857142874366239149e-01;
    const L4: f64 = 2.222219843214978396e-01;
    const L5: f64 = 1.818357216161805012e-01;
    const L6: f64 = 1.531383769920937332e-01;
    const L7: f64 = 1.479819860511658591e-01;
    const GO_NAN: f64 = f64::from_bits(0x7ff8_0000_0000_0001);
    if x.is_nan() || x == f64::INFINITY {
        return x;
    }
    if x < 0.0 {
        return GO_NAN;
    }
    if x == 0.0 {
        return f64::NEG_INFINITY;
    }
    // Go's amd64 Log assembly does not normalize subnormals: it extracts the
    // exponent and fraction bits directly, so a subnormal is treated as a
    // fraction in [0.5, 1) with exponent -1022.
    let bits = x.to_bits();
    let mut f1 = f64::from_bits((bits & 0x000f_ffff_ffff_ffff) | 0x3fe0_0000_0000_0000);
    let mut ki = ((bits >> 52) & 0x7ff) as i32 - 0x3fe;
    if f1 < std::f64::consts::FRAC_1_SQRT_2 {
        f1 *= 2.0;
        ki -= 1;
    }
    let f = f1 - 1.0;
    let k = ki as f64;
    let s = f / (2.0 + f);
    let s2 = s * s;
    let s4 = s2 * s2;
    let t1 = s2 * (L1 + s4 * (L3 + s4 * (L5 + s4 * L7)));
    let t2 = s4 * (L2 + s4 * (L4 + s4 * L6));
    let r = t1 + t2;
    let hfsq = 0.5 * f * f;
    k * LN2_HI - ((hfsq - (s * (hfsq + r) + k * LN2_LO)) - f)
}

/// Go math.Log10.
pub fn log10(x: f64) -> f64 {
    log(x) * std::f64::consts::LOG10_E
}

/// Go math.Log2.
pub fn log2(x: f64) -> f64 {
    let (frac, exp) = frexp(x);
    if frac == 0.5 {
        return (exp - 1) as f64;
    }
    log(frac) * std::f64::consts::LOG2_E + exp as f64
}

fn expmulti(hi: f64, lo: f64, k: i32) -> f64 {
    const P1: f64 = 1.66666666666666657415e-01;
    const P2: f64 = -2.77777777770155933842e-03;
    const P3: f64 = 6.61375632143793436117e-05;
    const P4: f64 = -1.65339022054652515390e-06;
    const P5: f64 = 4.13813679705723846039e-08;
    let r = hi - lo;
    let t = r * r;
    let c = r - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
    let y = 1.0 - ((lo - (r * c) / (2.0 - c)) - hi);
    ldexp(y, k)
}

/// Go math.Exp, including the amd64 assembly path used by the oracle host.
pub fn exp(x: f64) -> f64 {
    const LOG2E: f64 = 1.4426950408889634073599246810018920;
    if x.is_nan() {
        return x;
    }
    if x > 7.09782712893384e+02 {
        return f64::INFINITY;
    }
    if x < -7.45133219101941108420e+02 {
        return 0.0;
    }
    let mut k = (LOG2E * x).round_ties_even() as i64;
    let kd = k as f64;
    let mut reduced = (-EXP_LN2_HI).mul_add(kd, x);
    reduced = (-EXP_LN2_LO).mul_add(kd, reduced);
    let mut r = reduced * 0.0625;
    let mut p: f64 = 2.4801587301587301587e-5;
    p = p.mul_add(r, 1.9841269841269841270e-4);
    p = p.mul_add(r, 1.3888888888888888889e-3);
    p = p.mul_add(r, 8.3333333333333333333e-3);
    p = p.mul_add(r, 4.1666666666666666667e-2);
    p = p.mul_add(r, 1.6666666666666666667e-1);
    p = p.mul_add(r, 0.5);
    p = p.mul_add(r, 1.0);
    r *= p;
    let mut p2 = r + 2.0;
    r *= p2;
    p2 = r + 2.0;
    r *= p2;
    p2 = r + 2.0;
    r *= p2;
    p2 = r + 2.0;
    r = p2.mul_add(r, 1.0);

    k += 0x3ff;
    if k <= 0 {
        if k < -52 {
            return 0.0;
        }
        k += 0x3fe;
        r *= f64::from_bits((k as u64) << 52);
        k = 1;
    }
    if k >= 0x7ff {
        return f64::INFINITY;
    }
    r * f64::from_bits((k as u64) << 52)
}

/// Go math.Exp2.
pub fn exp2(x: f64) -> f64 {
    if x.is_nan() {
        return x;
    }
    if x > 1.0239999999999999e+03 {
        return f64::INFINITY;
    }
    if x < -1.0740e+03 {
        return 0.0;
    }
    let k = if x > 0.0 {
        (x + 0.5) as i32
    } else if x < 0.0 {
        (x - 0.5) as i32
    } else {
        0
    };
    let t = x - k as f64;
    expmulti(t * LN2_HI, -t * LN2_LO, k)
}

// ---------------------------------------------------------------------------
// Pure-Go trigonometric / hyperbolic / power routines (Go's amd64 build has no
// assembly for these, so their rounding differs from glibc / Rust's std).
// ---------------------------------------------------------------------------

const PI4A: f64 = 7.85398125648498535156e-1;
const PI4B: f64 = 3.77489470793079817668e-8;
const PI4C: f64 = 2.69515142907905952645e-15;
/// Go constant expression 4/Pi, rounded once.
const FOUR_OVER_PI: f64 = 1.273239544735162686151070106980114896275677165923651589981338752;
const THREE_PI_OVER_4: f64 = 2.356194490192344928846982537459627163147877049531329365731208444;
const REDUCE_THRESHOLD: f64 = (1u64 << 29) as f64;
/// Go constant expression 180/Pi and Pi/180, each rounded once.
pub const DEG_PER_RAD: f64 = 57.29577951308232087679815481410517033240547246656432154916;
pub const RAD_PER_DEG: f64 = 0.01745329251994329576923690768488612713442871888541725456097;

const SIN_COEF: [f64; 6] = [
    1.58962301576546568060e-10,
    -2.50507477628578072866e-8,
    2.75573136213857245213e-6,
    -1.98412698295895385996e-4,
    8.33333333332211858878e-3,
    -1.66666666666666307295e-1,
];
const COS_COEF: [f64; 6] = [
    -1.13585365213876817300e-11,
    2.08757008419747316778e-9,
    -2.75573141792967388112e-7,
    2.48015872888517045348e-5,
    -1.38888888888730564116e-3,
    4.16666666666665929218e-2,
];
const TAN_P: [f64; 3] = [
    -1.30936939181383777646e4,
    1.15351664838587416140e6,
    -1.79565251976484877988e7,
];
const TAN_Q: [f64; 5] = [
    1.00000000000000000000e0,
    1.36812963470692954678e4,
    -1.32089234440210967447e6,
    2.50083801823357915839e7,
    -5.38695755929454629881e7,
];
const M_PI4: [u64; 20] = [
    0x0000000000000001,
    0x45f306dc9c882a53,
    0xf84eafa3ea69bb81,
    0xb6c52b3278872083,
    0xfca2c757bd778ac3,
    0x6e48dc74849ba5c0,
    0x0c925dd413a32439,
    0xfc3bd63962534e7d,
    0xd1046bea5d768909,
    0xd338e04d68befc82,
    0x7323ac7306a673e9,
    0x3908bf177bf25076,
    0x3ff12fffbc0b301f,
    0xde5e2316b414da3e,
    0xda6cfd9e4f96136e,
    0x9e8c7ecd3cbfd45a,
    0xea4f758fd7cbe2f6,
    0x7a0e73ef14a525d4,
    0xd7f6bf623f1aba10,
    0xac06608df8f6d757,
];

/// Go shifts of a uint64 by >= 64 yield 0.
fn go_shl(x: u64, n: u32) -> u64 {
    if n >= 64 {
        0
    } else {
        x << n
    }
}

fn go_shr(x: u64, n: u32) -> u64 {
    if n >= 64 {
        0
    } else {
        x >> n
    }
}

fn mul64(a: u64, b: u64) -> (u64, u64) {
    let p = (a as u128) * (b as u128);
    ((p >> 64) as u64, p as u64)
}

fn add64(a: u64, b: u64, carry: u64) -> (u64, u64) {
    let sum = a.wrapping_add(b).wrapping_add(carry);
    let carry_out = ((a & b) | ((a | b) & !sum)) >> 63;
    (sum, carry_out)
}

/// Go math.trigReduce (Payne-Hanek reduction for large arguments).
fn trig_reduce(x: f64) -> (u64, f64) {
    const PI4: f64 = std::f64::consts::FRAC_PI_4;
    if x < PI4 {
        return (0, x);
    }
    let mut ix = x.to_bits();
    let exp = ((ix >> 52) & 0x7ff) as i64 - 1023 - 52;
    ix &= !(0x7ffu64 << 52);
    ix |= 1 << 52;
    let digit = ((exp + 61) as u64 / 64) as usize;
    let bitshift = ((exp + 61) as u64 % 64) as u32;
    let z0 = go_shl(M_PI4[digit], bitshift) | go_shr(M_PI4[digit + 1], 64 - bitshift);
    let z1 = go_shl(M_PI4[digit + 1], bitshift) | go_shr(M_PI4[digit + 2], 64 - bitshift);
    let z2 = go_shl(M_PI4[digit + 2], bitshift) | go_shr(M_PI4[digit + 3], 64 - bitshift);
    let (z2hi, _) = mul64(z2, ix);
    let (z1hi, z1lo) = mul64(z1, ix);
    let z0lo = z0.wrapping_mul(ix);
    let (lo, c) = add64(z1lo, z2hi, 0);
    let (hi, _) = add64(z0lo, z1hi, c);
    let mut j = hi >> 61;
    let mut hi = (hi << 3) | (lo >> 61);
    let lz = hi.leading_zeros();
    let e = (1023u64).wrapping_sub((lz + 1) as u64);
    hi = go_shl(hi, lz + 1) | go_shr(lo, 64 - (lz + 1));
    hi >>= 64 - 52;
    hi |= e << 52;
    let mut z = f64::from_bits(hi);
    if j & 1 == 1 {
        j += 1;
        j &= 7;
        z -= 1.0;
    }
    (j, z * PI4)
}

/// Go math.Max: +Inf wins over NaN, NaN wins over everything else, +0 beats -0.
pub fn go_max(x: f64, y: f64) -> f64 {
    if x == f64::INFINITY || y == f64::INFINITY {
        return f64::INFINITY;
    }
    if x.is_nan() || y.is_nan() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    if x == 0.0 && x == y {
        return if x.is_sign_negative() { y } else { x };
    }
    if x > y {
        x
    } else {
        y
    }
}

/// Go math.Min: -Inf wins over NaN, NaN wins over everything else, -0 beats +0.
pub fn go_min(x: f64, y: f64) -> f64 {
    if x == f64::NEG_INFINITY || y == f64::NEG_INFINITY {
        return f64::NEG_INFINITY;
    }
    if x.is_nan() || y.is_nan() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    if x == 0.0 && x == y {
        return if x.is_sign_negative() { x } else { y };
    }
    if x < y {
        x
    } else {
        y
    }
}

/// Go's builtin min for floats: NaN propagates, -0 is smaller than +0.
pub fn builtin_min(x: f64, y: f64) -> f64 {
    if x.is_nan() {
        return x;
    }
    if y.is_nan() {
        return y;
    }
    if x == 0.0 && y == 0.0 {
        return if x.is_sign_negative() { x } else { y };
    }
    if x < y {
        x
    } else {
        y
    }
}

/// Go's builtin max for floats: NaN propagates, +0 is larger than -0.
pub fn builtin_max(x: f64, y: f64) -> f64 {
    if x.is_nan() {
        return x;
    }
    if y.is_nan() {
        return y;
    }
    if x == 0.0 && y == 0.0 {
        return if x.is_sign_negative() { y } else { x };
    }
    if x > y {
        x
    } else {
        y
    }
}

/// Go math.Cos.
pub fn cos(x: f64) -> f64 {
    if x.is_nan() || x.is_infinite() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    let mut sign = false;
    let x = x.abs();
    let mut j: u64;
    let mut y: f64;
    let z: f64;
    if x >= REDUCE_THRESHOLD {
        let (jj, zz) = trig_reduce(x);
        j = jj;
        z = zz;
    } else {
        j = (x * FOUR_OVER_PI) as u64;
        y = j as f64;
        if j & 1 == 1 {
            j += 1;
            y += 1.0;
        }
        j &= 7;
        z = ((x - y * PI4A) - y * PI4B) - y * PI4C;
    }
    if j > 3 {
        j -= 4;
        sign = !sign;
    }
    if j > 1 {
        sign = !sign;
    }
    let zz = z * z;
    let y = if j == 1 || j == 2 {
        z + z
            * zz
            * ((((((SIN_COEF[0] * zz) + SIN_COEF[1]) * zz + SIN_COEF[2]) * zz + SIN_COEF[3]) * zz
                + SIN_COEF[4])
                * zz
                + SIN_COEF[5])
    } else {
        1.0 - 0.5 * zz
            + zz * zz
                * ((((((COS_COEF[0] * zz) + COS_COEF[1]) * zz + COS_COEF[2]) * zz + COS_COEF[3])
                    * zz
                    + COS_COEF[4])
                    * zz
                    + COS_COEF[5])
    };
    if sign {
        -y
    } else {
        y
    }
}

/// Go math.Sin.
pub fn sin(x: f64) -> f64 {
    if x == 0.0 || x.is_nan() {
        return x;
    }
    if x.is_infinite() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    let mut sign = false;
    let mut x = x;
    if x < 0.0 {
        x = -x;
        sign = true;
    }
    let mut j: u64;
    let mut y: f64;
    let z: f64;
    if x >= REDUCE_THRESHOLD {
        let (jj, zz) = trig_reduce(x);
        j = jj;
        z = zz;
    } else {
        j = (x * FOUR_OVER_PI) as u64;
        y = j as f64;
        if j & 1 == 1 {
            j += 1;
            y += 1.0;
        }
        j &= 7;
        z = ((x - y * PI4A) - y * PI4B) - y * PI4C;
    }
    if j > 3 {
        sign = !sign;
        j -= 4;
    }
    let zz = z * z;
    let y = if j == 1 || j == 2 {
        1.0 - 0.5 * zz
            + zz * zz
                * ((((((COS_COEF[0] * zz) + COS_COEF[1]) * zz + COS_COEF[2]) * zz + COS_COEF[3])
                    * zz
                    + COS_COEF[4])
                    * zz
                    + COS_COEF[5])
    } else {
        z + z
            * zz
            * ((((((SIN_COEF[0] * zz) + SIN_COEF[1]) * zz + SIN_COEF[2]) * zz + SIN_COEF[3]) * zz
                + SIN_COEF[4])
                * zz
                + SIN_COEF[5])
    };
    if sign {
        -y
    } else {
        y
    }
}

/// Go math.Tan.
pub fn tan(x: f64) -> f64 {
    if x == 0.0 || x.is_nan() {
        return x;
    }
    if x.is_infinite() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    let mut sign = false;
    let mut x = x;
    if x < 0.0 {
        x = -x;
        sign = true;
    }
    let mut j: u64;
    let mut y: f64;
    let z: f64;
    if x >= REDUCE_THRESHOLD {
        let (jj, zz) = trig_reduce(x);
        j = jj;
        z = zz;
    } else {
        j = (x * FOUR_OVER_PI) as u64;
        y = j as f64;
        if j & 1 == 1 {
            j += 1;
            y += 1.0;
        }
        z = ((x - y * PI4A) - y * PI4B) - y * PI4C;
    }
    let zz = z * z;
    let mut y = if zz > 1e-14 {
        z + z
            * (zz * (((TAN_P[0] * zz) + TAN_P[1]) * zz + TAN_P[2])
                / ((((zz + TAN_Q[1]) * zz + TAN_Q[2]) * zz + TAN_Q[3]) * zz + TAN_Q[4]))
    } else {
        z
    };
    if j & 2 == 2 {
        y = -1.0 / y;
    }
    if sign {
        -y
    } else {
        y
    }
}

fn xatan(x: f64) -> f64 {
    const P0: f64 = -8.750608600031904122785e-01;
    const P1: f64 = -1.615753718733365076637e+01;
    const P2: f64 = -7.500855792314704667340e+01;
    const P3: f64 = -1.228866684490136173410e+02;
    const P4: f64 = -6.485021904942025371773e+01;
    const Q0: f64 = 2.485846490142306297962e+01;
    const Q1: f64 = 1.650270098316988542046e+02;
    const Q2: f64 = 4.328810604912902668951e+02;
    const Q3: f64 = 4.853903996359136964868e+02;
    const Q4: f64 = 1.945506571482613964425e+02;
    let mut z = x * x;
    z = z * ((((P0 * z + P1) * z + P2) * z + P3) * z + P4)
        / (((((z + Q0) * z + Q1) * z + Q2) * z + Q3) * z + Q4);
    x * z + x
}

fn satan(x: f64) -> f64 {
    const MOREBITS: f64 = 6.123233995736765886130e-17;
    const TAN3PIO8: f64 = 2.41421356237309504880;
    if x <= 0.66 {
        return xatan(x);
    }
    if x > TAN3PIO8 {
        return std::f64::consts::FRAC_PI_2 - xatan(1.0 / x) + MOREBITS;
    }
    std::f64::consts::FRAC_PI_4 + xatan((x - 1.0) / (x + 1.0)) + 0.5 * MOREBITS
}

/// Go math.Atan.
pub fn atan(x: f64) -> f64 {
    if x == 0.0 {
        return x;
    }
    if x > 0.0 {
        return satan(x);
    }
    -satan(-x)
}

/// Go math.Asin.
pub fn asin(x: f64) -> f64 {
    if x == 0.0 {
        return x;
    }
    let mut x = x;
    let mut sign = false;
    if x < 0.0 {
        x = -x;
        sign = true;
    }
    if x > 1.0 {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    let mut temp = (1.0 - x * x).sqrt();
    if x > 0.7 {
        temp = std::f64::consts::FRAC_PI_2 - satan(temp / x);
    } else {
        temp = satan(x / temp);
    }
    if sign {
        -temp
    } else {
        temp
    }
}

/// Go math.Acos.
pub fn acos(x: f64) -> f64 {
    std::f64::consts::FRAC_PI_2 - asin(x)
}

/// Go math.Atan2.
pub fn atan2(y: f64, x: f64) -> f64 {
    const PI: f64 = std::f64::consts::PI;
    if y.is_nan() || x.is_nan() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    if y == 0.0 {
        if x >= 0.0 && !x.is_sign_negative() {
            return 0.0f64.copysign(y);
        }
        return PI.copysign(y);
    }
    if x == 0.0 {
        return std::f64::consts::FRAC_PI_2.copysign(y);
    }
    if x.is_infinite() {
        if x > 0.0 {
            return if y.is_infinite() {
                std::f64::consts::FRAC_PI_4.copysign(y)
            } else {
                0.0f64.copysign(y)
            };
        }
        return if y.is_infinite() {
            THREE_PI_OVER_4.copysign(y)
        } else {
            PI.copysign(y)
        };
    }
    if y.is_infinite() {
        return std::f64::consts::FRAC_PI_2.copysign(y);
    }
    let q = atan(y / x);
    if x < 0.0 {
        if q <= 0.0 {
            return q + PI;
        }
        return q - PI;
    }
    q
}

/// Go math.Sinh.
pub fn sinh(x: f64) -> f64 {
    const P0: f64 = -0.6307673640497716991184787251e+6;
    const P1: f64 = -0.8991272022039509355398013511e+5;
    const P2: f64 = -0.2894211355989563807284660366e+4;
    const P3: f64 = -0.2630563213397497062819489e+2;
    const Q0: f64 = -0.6307673640497716991212077277e+6;
    const Q1: f64 = 0.1521517378790019070696485176e+5;
    const Q2: f64 = -0.173678953558233699533450911e+3;
    let mut x = x;
    let mut sign = false;
    if x < 0.0 {
        x = -x;
        sign = true;
    }
    let temp = if x > 21.0 {
        exp(x) * 0.5
    } else if x > 0.5 {
        let ex = exp(x);
        (ex - 1.0 / ex) * 0.5
    } else {
        let sq = x * x;
        let t = (((P3 * sq + P2) * sq + P1) * sq + P0) * x;
        t / (((sq + Q2) * sq + Q1) * sq + Q0)
    };
    if sign {
        -temp
    } else {
        temp
    }
}

/// Go math.Cosh.
pub fn cosh(x: f64) -> f64 {
    let x = x.abs();
    if x > 21.0 {
        return exp(x) * 0.5;
    }
    let ex = exp(x);
    (ex + 1.0 / ex) * 0.5
}

/// Go math.Tanh.
pub fn tanh(x: f64) -> f64 {
    const P: [f64; 3] = [
        -9.64399179425052238628e-1,
        -9.92877231001918586564e1,
        -1.61468768441708447952e3,
    ];
    const Q: [f64; 3] = [
        1.12811678491632931402e2,
        2.23548839060100448583e3,
        4.84406305325125486048e3,
    ];
    const MAXLOG: f64 = 8.8029691931113054295988e+01;
    let mut z = x.abs();
    if z > 0.5 * MAXLOG {
        return if x < 0.0 { -1.0 } else { 1.0 };
    } else if z >= 0.625 {
        let s = exp(2.0 * z);
        z = 1.0 - 2.0 / (s + 1.0);
        if x < 0.0 {
            z = -z;
        }
    } else {
        if x == 0.0 {
            return x;
        }
        let s = x * x;
        z = x + x * s * ((P[0] * s + P[1]) * s + P[2]) / (((s + Q[0]) * s + Q[1]) * s + Q[2]);
    }
    z
}

/// Go math.Log1p.
pub fn log1p(x: f64) -> f64 {
    const SQRT2M1: f64 = 4.142135623730950488017e-01;
    const SQRT2HALFM1: f64 = -2.928932188134524755992e-01;
    const SMALL: f64 = 1.0 / (1u64 << 29) as f64;
    const TINY: f64 = 1.0 / (1u64 << 54) as f64;
    const TWO53: f64 = (1u64 << 53) as f64;
    const LN2_HI_P: f64 = 6.93147180369123816490e-01;
    const LN2_LO_P: f64 = 1.90821492927058770002e-10;
    const LP1: f64 = 6.666666666666735130e-01;
    const LP2: f64 = 3.999999999940941908e-01;
    const LP3: f64 = 2.857142874366239149e-01;
    const LP4: f64 = 2.222219843214978396e-01;
    const LP5: f64 = 1.818357216161805012e-01;
    const LP6: f64 = 1.531383769920937332e-01;
    const LP7: f64 = 1.479819860511658591e-01;
    if x < -1.0 || x.is_nan() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    if x == -1.0 {
        return f64::NEG_INFINITY;
    }
    if x == f64::INFINITY {
        return f64::INFINITY;
    }
    let absx = x.abs();
    let mut f = 0.0f64;
    let mut iu: u64 = 0;
    let mut k: i64 = 1;
    if absx < SQRT2M1 {
        if absx < SMALL {
            if absx < TINY {
                return x;
            }
            return x - x * x * 0.5;
        }
        if x > SQRT2HALFM1 {
            k = 0;
            f = x;
            iu = 1;
        }
    }
    let mut c = 0.0f64;
    if k != 0 {
        let mut u: f64;
        if absx < TWO53 {
            u = 1.0 + x;
            iu = u.to_bits();
            k = ((iu >> 52) as i64) - 1023;
            if k > 0 {
                c = 1.0 - (u - x);
            } else {
                c = x - (u - 1.0);
            }
            c /= u;
        } else {
            u = x;
            iu = u.to_bits();
            k = ((iu >> 52) as i64) - 1023;
            c = 0.0;
        }
        iu &= 0x000f_ffff_ffff_ffff;
        if iu < 0x0006_a09e_667f_3bcd {
            u = f64::from_bits(iu | 0x3ff0_0000_0000_0000);
        } else {
            k += 1;
            u = f64::from_bits(iu | 0x3fe0_0000_0000_0000);
            iu = (0x0010_0000_0000_0000 - iu) >> 2;
        }
        f = u - 1.0;
    }
    let hfsq = 0.5 * f * f;
    let kf = k as f64;
    if iu == 0 {
        if f == 0.0 {
            if k == 0 {
                return 0.0;
            }
            c += kf * LN2_LO_P;
            return kf * LN2_HI_P + c;
        }
        let r = hfsq * (1.0 - 0.66666666666666666 * f);
        if k == 0 {
            return f - r;
        }
        return kf * LN2_HI_P - ((r - (kf * LN2_LO_P + c)) - f);
    }
    let s = f / (2.0 + f);
    let z = s * s;
    let r = z * (LP1 + z * (LP2 + z * (LP3 + z * (LP4 + z * (LP5 + z * (LP6 + z * LP7))))));
    if k == 0 {
        return f - (hfsq - s * (hfsq + r));
    }
    kf * LN2_HI_P - ((hfsq - (s * (hfsq + r) + (kf * LN2_LO_P + c))) - f)
}

/// Go math.Asinh.
pub fn asinh(x: f64) -> f64 {
    const LN2_C: f64 = 6.93147180559945286227e-01;
    const NEAR_ZERO: f64 = 1.0 / (1u64 << 28) as f64;
    const LARGE: f64 = (1u64 << 28) as f64;
    if x.is_nan() || x.is_infinite() {
        return x;
    }
    let mut x = x;
    let mut sign = false;
    if x < 0.0 {
        x = -x;
        sign = true;
    }
    let temp = if x > LARGE {
        log(x) + LN2_C
    } else if x > 2.0 {
        log(2.0 * x + 1.0 / ((x * x + 1.0).sqrt() + x))
    } else if x < NEAR_ZERO {
        x
    } else {
        log1p(x + x * x / (1.0 + (1.0 + x * x).sqrt()))
    };
    if sign {
        -temp
    } else {
        temp
    }
}

/// Go math.Acosh.
pub fn acosh(x: f64) -> f64 {
    const LARGE: f64 = (1u64 << 28) as f64;
    if x < 1.0 || x.is_nan() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    if x == 1.0 {
        return 0.0;
    }
    if x >= LARGE {
        return log(x) + std::f64::consts::LN_2;
    }
    if x > 2.0 {
        return log(2.0 * x - 1.0 / (x + (x * x - 1.0).sqrt()));
    }
    let t = x - 1.0;
    log1p(t + (2.0 * t + t * t).sqrt())
}

/// Go math.Atanh.
pub fn atanh(x: f64) -> f64 {
    const NEAR_ZERO: f64 = 1.0 / (1u64 << 28) as f64;
    if x < -1.0 || x > 1.0 || x.is_nan() {
        return f64::from_bits(0x7ff8_0000_0000_0001);
    }
    if x == 1.0 {
        return f64::INFINITY;
    }
    if x == -1.0 {
        return f64::NEG_INFINITY;
    }
    let mut x = x;
    let mut sign = false;
    if x < 0.0 {
        x = -x;
        sign = true;
    }
    let temp = if x < NEAR_ZERO {
        x
    } else if x < 0.5 {
        let t = x + x;
        0.5 * log1p(t + t * x / (1.0 - x))
    } else {
        0.5 * log1p((x + x) / (1.0 - x))
    };
    if sign {
        -temp
    } else {
        temp
    }
}

fn go_modf(f: f64) -> (f64, f64) {
    let integer = f.trunc();
    (integer, (f - integer).copysign(f))
}

fn is_odd_int(x: f64) -> bool {
    if x.abs() >= (1u64 << 53) as f64 {
        return false;
    }
    let (xi, xf) = go_modf(x);
    xf == 0.0 && (xi as i64) & 1 == 1
}

/// Go math.Pow.
pub fn pow(x: f64, y: f64) -> f64 {
    let nan = f64::from_bits(0x7ff8_0000_0000_0001);
    if y == 0.0 || x == 1.0 {
        return 1.0;
    }
    if y == 1.0 {
        return x;
    }
    if x.is_nan() || y.is_nan() {
        return nan;
    }
    if x == 0.0 {
        if y < 0.0 {
            if x.is_sign_negative() && is_odd_int(y) {
                return f64::NEG_INFINITY;
            }
            return f64::INFINITY;
        } else if y > 0.0 {
            if x.is_sign_negative() && is_odd_int(y) {
                return x;
            }
            return 0.0;
        }
    } else if y.is_infinite() {
        if x == -1.0 {
            return 1.0;
        }
        if (x.abs() < 1.0) == (y > 0.0) {
            return 0.0;
        }
        return f64::INFINITY;
    } else if x.is_infinite() {
        if x < 0.0 {
            return pow(1.0 / x, -y);
        }
        if y < 0.0 {
            return 0.0;
        } else if y > 0.0 {
            return f64::INFINITY;
        }
    } else if y == 0.5 {
        return x.sqrt();
    } else if y == -0.5 {
        return 1.0 / x.sqrt();
    }
    let (mut yi, mut yf) = go_modf(y.abs());
    if yf != 0.0 && x < 0.0 {
        return nan;
    }
    if yi >= 9.223372036854775808e18 {
        if x == -1.0 {
            return 1.0;
        }
        if (x.abs() < 1.0) == (y > 0.0) {
            return 0.0;
        }
        return f64::INFINITY;
    }
    let mut a1 = 1.0f64;
    let mut ae: i64 = 0;
    if yf != 0.0 {
        if yf > 0.5 {
            yf -= 1.0;
            yi += 1.0;
        }
        a1 = exp(yf * log(x));
    }
    let (mut x1, xe32) = frexp(x);
    let mut xe = xe32 as i64;
    let mut i = yi as i64;
    while i != 0 {
        if !(-(1 << 12)..=(1 << 12)).contains(&xe) {
            ae += xe;
            break;
        }
        if i & 1 == 1 {
            a1 *= x1;
            ae += xe;
        }
        x1 *= x1;
        xe <<= 1;
        if x1 < 0.5 {
            x1 += x1;
            xe -= 1;
        }
        i >>= 1;
    }
    if y < 0.0 {
        a1 = 1.0 / a1;
        ae = -ae;
    }
    ldexp(a1, ae.clamp(-1_000_000, 1_000_000) as i32)
}

#[cfg(test)]
mod go_math_tests {
    use super::{exp, exp2, log, log10, log2};

    fn unhex(s: &str) -> f64 {
        match u64::from_str_radix(s, 16) {
            Ok(bits) => f64::from_bits(bits),
            Err(_) => panic!("invalid test vector {s}"),
        }
    }

    #[test]
    fn matches_go_math_for_documented_vectors() {
        let vectors = [
            ("3ff9c041f7ed8d33", log(5.0)),
            ("3fe65df657b04300", log10(5.0)),
            ("4002934f0979a371", log2(5.0)),
            ("40628d389970338f", exp(5.0)),
            ("4011ed3fe64fc542", exp(1.5)),
            ("3feae89f995ad3ae", exp2(-0.25)),
            ("3fe65df657b04300", log10(5.0)),
            ("3fe34413509f79ff", log10(4.0)),
            ("3fbd2b643bc124f4", log10(1.3)),
            ("4073400000000000", log10(1e308)),
            ("c072c00000000000", log10(1e-300)),
            ("40862991d5d62a5e", log(1e308)),
            ("3ff0000000000000", exp(1e-300)),
            ("3fd78b56362cef38", exp(-1.0)),
            ("36ea8c1f14e2af5d", exp(-100.0)),
        ];
        for (want, got) in vectors {
            assert_eq!(got.to_bits(), unhex(want).to_bits(), "want {want}");
        }
        assert!(log(-1.0).is_nan());
        assert_eq!(log(0.0), f64::NEG_INFINITY);
        assert_eq!(exp(f64::INFINITY), f64::INFINITY);
        assert_eq!(exp(f64::NEG_INFINITY), 0.0);
        assert!(exp(f64::NAN).is_nan());
        assert_eq!(log2(f64::INFINITY), f64::INFINITY);
        assert_eq!(log2(0.0), f64::NEG_INFINITY);
    }
}

/// Returns the number of digits required to represent `value` with base 10.
pub fn digits<T: Into<i64>>(value: T) -> usize {
    let value = value.into();
    if value == 0 {
        return 1;
    }
    let sign = usize::from(value < 0);
    sign + value.unsigned_abs().ilog10() as usize + 1
}

/// Returns the estimated number of digits required to represent `value` with base 10.
/// The estimation is always >= the actual number of digits.
pub fn estimated_digits_int32(value: i32) -> usize {
    if value == 0 {
        return 1;
    }
    let mut value = value;
    let mut sign = 0usize;
    if value < 0 {
        value = -value;
        sign += 1;
    }
    let bits = 32 - (value as u32).leading_zeros() as usize;
    sign + ((bits as f64) / 3.3).ceil() as usize
}

/// Returns the estimated number of digits required to represent `value` with base 10.
/// The estimation is always >= the actual number of digits.
pub fn estimated_digits_int64(value: i64) -> usize {
    if value == 0 {
        return 1;
    }
    let mut value = value;
    let mut sign = 0usize;
    if value < 0 {
        value = -value;
        sign += 1;
    }
    let bits = 64 - (value as u64).leading_zeros() as usize;
    sign + ((bits as f64) / 3.3).ceil() as usize
}

/// Returns the next int greater than or equal to `n` which is a power of 2.
pub fn next_power_two(n: i64) -> i64 {
    if n <= 1 {
        return 2;
    }
    let u = (n - 1) as u64;
    let shift = 64 - u.leading_zeros();
    1i64 << shift
}

/// Tracks an exponentially weighted moving average of a per-second rate.
#[derive(Debug)]
pub struct EwmaRate {
    new_events: AtomicI64,
    alpha: f64,
    interval: Duration,
    inner: RwLock<EwmaRateInner>,
}

#[derive(Debug, Default)]
struct EwmaRateInner {
    last_rate: f64,
    init: bool,
}

impl EwmaRate {
    pub fn new(alpha: f64, interval: Duration) -> Self {
        Self {
            new_events: AtomicI64::new(0),
            alpha,
            interval,
            inner: RwLock::new(EwmaRateInner::default()),
        }
    }

    /// Returns the per-second rate.
    pub fn rate(&self) -> f64 {
        self.inner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .last_rate
    }

    /// Assumes to be called every `interval`.
    pub fn tick(&self) {
        let new_events = self.new_events.swap(0, Ordering::SeqCst);
        let instant_rate = new_events as f64 / self.interval.as_secs_f64();
        let mut inner = self.inner.write().unwrap_or_else(|p| p.into_inner());
        if inner.init {
            inner.last_rate += self.alpha * (instant_rate - inner.last_rate);
        } else {
            inner.init = true;
            inner.last_rate = instant_rate;
        }
    }

    pub fn inc(&self) {
        self.new_events.fetch_add(1, Ordering::SeqCst);
    }

    pub fn add(&self, delta: i64) {
        self.new_events.fetch_add(delta, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/util/math/digits_test.go::TestDigits
    #[test]
    fn test_digits() {
        assert_eq!(1, digits(0i64));
        assert_eq!(1, digits(1i64));
        assert_eq!(2, digits(-1i64));
        assert_eq!(2, digits(10i64));
        assert_eq!(3, digits(-10i64));
        assert_eq!(6, digits(123456i64));
        assert_eq!(7, digits(-123456i64));
        assert_eq!(i64::MAX.to_string().len(), digits(i64::MAX));
        assert_eq!((i64::MIN + 1).to_string().len(), digits(i64::MIN + 1));
    }

    // Upstream: pkg/util/math/digits_test.go::TestEstimatedDigitsInt32
    #[test]
    fn test_estimated_digits_int32() {
        for i in -10000i32..10000 {
            let est = estimated_digits_int32(i);
            let actual = digits(i as i64);
            assert!(est >= actual, "est {est} < actual {actual} for {i}");
            assert!(est <= actual + 1, "est {est} > actual+1 {actual} for {i}");
        }
        let mut i = -10000i32;
        while i > i32::MIN / 2 {
            let est = estimated_digits_int32(i);
            let actual = digits(i as i64);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
        let mut i = 10000i32;
        while i < i32::MAX / 2 {
            let est = estimated_digits_int32(i);
            let actual = digits(i as i64);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
    }

    // Upstream: pkg/util/math/digits_test.go::TestEstimatedDigitsInt64
    #[test]
    fn test_estimated_digits_int64() {
        for i in -10000i64..10000 {
            let est = estimated_digits_int64(i);
            let actual = digits(i);
            assert!(est >= actual);
            assert!(est <= actual + 1);
        }
        let mut i = -10000i64;
        while i > i64::MIN / 2 {
            let est = estimated_digits_int64(i);
            let actual = digits(i);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
        let mut i = 10000i64;
        while i < i64::MAX / 2 {
            let est = estimated_digits_int64(i);
            let actual = digits(i);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
    }

    // Upstream: pkg/util/math/powertwo_test.go::TestPowerTwo
    #[test]
    fn test_power_two() {
        for (value, expected) in [(0, 2), (1, 2), (2, 2), (3, 4), (4, 4), (5, 8)] {
            assert_eq!(expected, next_power_two(value));
        }
    }

    // Upstream: pkg/util/math/rate_test.go::TestRate
    #[test]
    fn test_rate() {
        let ticks = [
            (60, 1.0),
            (30, 0.9),
            (0, 0.72),
            (60, 0.776),
            (0, 0.6208),
            (0, 0.49664),
            (0, 0.397312),
            (0, 0.3178496),
            (0, 0.25427968),
            (0, 0.203423744),
            (0, 0.1627389952),
        ];
        let r = EwmaRate::new(0.2, Duration::from_secs(60));
        for (events, want) in ticks {
            for _ in 0..events {
                r.inc();
            }
            r.tick();
            assert!(
                (want - r.rate()).abs() < 1e-9,
                "want {want}, got {}",
                r.rate()
            );
        }
        let r = EwmaRate::new(0.2, Duration::from_secs(60));
        for (events, want) in ticks {
            r.add(events);
            r.tick();
            assert!(
                (want - r.rate()).abs() < 1e-9,
                "want {want}, got {}",
                r.rate()
            );
        }
    }
}

#[cfg(test)]
mod go_trig_and_pow_tests {
    use super::*;

    /// Expected bits captured from Go (go1.27, linux/amd64) via math.Float64bits.
    #[test]
    fn matches_go_math_bit_for_bit() {
        let vectors: [(&str, f64, u64); 30] = [
            ("sin(1e10)", sin(1e10), 0xbfdf334c7896a4e4),
            ("sin(0.7)", sin(0.7), 0x3fe49d6e694619b8),
            ("cos(1e22)", cos(1e22), 0x3fe0be2cef01c8f3),
            ("cos(2.5)", cos(2.5), 0xbfe9a2f7ef858b7d),
            ("tan(2.5)", tan(2.5), 0xbfe7e79b4e00bb15),
            ("tan(1e9)", tan(1e9), 0x3fe4d8b249e3dba5),
            ("atan(0.7)", atan(0.7), 0x3fe38b112d7bd4ad),
            ("atan(3.3)", atan(3.3), 0x3ff46ccc069c173f),
            ("atan2(3,0.9)", atan2(3.0, 0.9), 0x3ff4782cbabc8156),
            ("atan2(-1,-2)", atan2(-1.0, -2.0), 0xc0056c6e7397f5ae),
            ("asin(0.9)", asin(0.9), 0x3ff1ea93705fa172),
            ("acos(0.3)", acos(0.3), 0x3ff441f5ecbeef58),
            ("sinh(0.4)", sinh(0.4), 0x3fda49c41f850ed3),
            ("sinh(5)", sinh(5.0), 0x40528d0166f07374),
            ("cosh(3.7)", cosh(3.7), 0x40343c6b68e7bd63),
            ("cosh(50)", cosh(50.0), 0x44619103e4080b45),
            ("tanh(0.4)", tanh(0.4), 0x3fd8511573c242d6),
            ("tanh(0.9)", tanh(0.9), 0x3fe6ebe982d6605d),
            ("asinh(1.5)", asinh(1.5), 0x3ff31dc0090b63d9),
            ("asinh(1e9)", asinh(1e9), 0x40356a9a0b23d187),
            ("acosh(5)", acosh(5.0), 0x400256e66a48a3b6),
            ("acosh(1.3)", acosh(1.3), 0x3fe834b2cab7f58e),
            ("atanh(0.4)", atanh(0.4), 0x3fdb1d10670aae9a),
            ("atanh(0.9)", atanh(0.9), 0x3ff78e360604b32d),
            ("log1p(0.3)", log1p(0.3), 0x3fd0ca937be1b9dc),
            ("pow(7,0.3)", pow(7.0, 0.3), 0x3ffcaf448719fef8),
            ("pow(2,-1.5)", pow(2.0, -1.5), 0x3fd6a09e667f3bcd),
            (
                "pow(1.0001,12345)",
                pow(1.0001, 12345.0),
                0x400b7dd84483dd52,
            ),
            ("pow(-3,5)", pow(-3.0, 5.0), 0xc06e600000000000),
            ("pow(10,-300)", pow(10.0, -300.0), 0x01a56e1fc2f8f355),
        ];
        for (name, got, want) in vectors {
            assert_eq!(got.to_bits(), want, "{name}");
        }
    }

    #[test]
    fn special_values_follow_go() {
        assert!(
            sin(f64::INFINITY).is_nan()
                && cos(f64::NAN).is_nan()
                && tan(f64::NEG_INFINITY).is_nan()
        );
        assert_eq!(sin(-0.0).to_bits(), (-0.0f64).to_bits());
        assert_eq!(atan2(0.0, -1.0), std::f64::consts::PI);
        assert_eq!(atan2(-0.0, -1.0), -std::f64::consts::PI);
        assert_eq!(pow(0.0, -1.0), f64::INFINITY);
        assert_eq!(pow(-0.0, -3.0), f64::NEG_INFINITY);
        assert_eq!(pow(-1.0, f64::INFINITY), 1.0);
        assert!(pow(-8.0, 0.5).is_nan());
        assert!(asin(1.5).is_nan() && acosh(0.5).is_nan() && atanh(2.0).is_nan());
        assert_eq!(atanh(1.0), f64::INFINITY);
    }

    #[test]
    fn go_min_max_prefer_infinities_over_nan_but_builtins_do_not() {
        assert_eq!(go_max(f64::NAN, f64::INFINITY), f64::INFINITY);
        assert_eq!(go_min(f64::NAN, f64::NEG_INFINITY), f64::NEG_INFINITY);
        assert!(go_max(f64::NAN, 1.0).is_nan() && go_min(1.0, f64::NAN).is_nan());
        assert!(builtin_max(f64::NAN, f64::INFINITY).is_nan());
        assert!(builtin_min(f64::NEG_INFINITY, f64::NAN).is_nan());
        assert!(go_min(0.0, -0.0).is_sign_negative() && go_max(-0.0, 0.0).is_sign_positive());
        assert!(
            builtin_min(0.0, -0.0).is_sign_negative() && builtin_max(-0.0, 0.0).is_sign_positive()
        );
    }
}
