//! Exact sums of decimal score × weight products. Round only for the report.
use crate::config::{ArchiveConfigError, score_parts};
use std::fmt::Write;
use std::ops::{Add, Sub};

// The smallest f64 decimal is 5e-324. Two factors need 648 fractional
// places. Even the difference of two sums of 12 products fits in 630
// integer places (24 × (1.8e308)^2 < 1e618). Pack 18 digits per i64 so
// a pair of blocks and a carry always fit.
const WIDTH: i64 = 18;
const BASE: i64 = 10_i64.pow(WIDTH as u32);
const INTEGER_BLOCKS: usize = 630 / WIDTH as usize;
const BLOCKS: usize = INTEGER_BLOCKS + 648 / WIDTH as usize;

// Most significant block first. Only that block can be negative, so
// lexicographic order is numeric order, including for negative scores.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Decimal([i64; BLOCKS]);

impl Decimal {
    pub(super) const ZERO: Self = Self([0; BLOCKS]);

    pub(super) fn product(a: f64, b: f64) -> Result<Self, ArchiveConfigError> {
        if a == 0. || b == 0. {
            return Ok(Self::ZERO);
        }
        let (a, ea) = score_parts(a)?;
        let (b, eb) = score_parts(b)?;
        // Each significand is a JSON integer or at most 17 decimal digits.
        let magnitude = a.unsigned_abs() * b.unsigned_abs();
        let value = Self::scaled(magnitude, ea + eb);
        Ok(if (a < 0) != (b < 0) {
            Self::ZERO - value
        } else {
            value
        })
    }

    pub(super) fn bytes(n: u64) -> Self {
        Self::scaled(u128::from(n), 0)
    }

    fn scaled(magnitude: u128, exponent: i64) -> Self {
        let mut value = Self::ZERO;
        for (power, digit) in (exponent..).zip(magnitude.to_string().bytes().rev()) {
            let block = INTEGER_BLOCKS as i64 - 1 - power.div_euclid(WIDTH);
            value.0[block as usize] +=
                i64::from(digit - b'0') * 10_i64.pow(power.rem_euclid(WIDTH) as u32);
        }
        value
    }

    fn combine(mut self, other: Self, sign: i64) -> Self {
        let mut carry = 0;
        for i in (1..BLOCKS).rev() {
            let sum = self.0[i] + sign * other.0[i] + carry;
            self.0[i] = sum.rem_euclid(BASE);
            carry = sum.div_euclid(BASE);
        }
        self.0[0] += sign * other.0[0] + carry;
        self
    }

    pub(super) fn report(self) -> Result<f64, ArchiveConfigError> {
        if self == Self::ZERO {
            return Ok(0.);
        }
        let negative = self < Self::ZERO;
        let magnitude = if negative { Self::ZERO - self } else { self };
        let mut digits = String::new();
        if negative {
            digits.push('-');
        }
        let mut blocks = magnitude.0.as_slice();
        while blocks.last() == Some(&0) {
            blocks = &blocks[..blocks.len() - 1];
        }
        let exponent = (INTEGER_BLOCKS as i64 - blocks.len() as i64) * WIDTH;
        for block in blocks.iter().skip_while(|&&b| b == 0) {
            write!(digits, "{block:018}")
                .map_err(|_| ArchiveConfigError::Invalid("invalid score"))?;
        }
        format!("{digits}e{exponent}")
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .ok_or(ArchiveConfigError::Invalid("weighted score overflow"))
    }
}

impl Add for Decimal {
    type Output = Self;
    fn add(self, other: Self) -> Self {
        self.combine(other, 1)
    }
}

impl Sub for Decimal {
    type Output = Self;
    fn sub(self, other: Self) -> Self {
        self.combine(other, -1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_preserves_the_smallest_product_and_reports_overflow() {
        let tiny = f64::from_bits(1);
        let smallest = Decimal::product(tiny, tiny).unwrap();
        let largest = Decimal::product(f64::MAX, f64::MAX).unwrap();
        assert!(smallest > Decimal::ZERO);
        assert!(largest + smallest - largest == smallest);
        assert!(smallest - largest + largest == smallest);
        assert!(largest.report().is_err());
        for v in [tiny, -tiny, 0.1, -1.2, f64::MAX, f64::MIN] {
            assert_eq!(Decimal::product(v, 1.).unwrap().report().unwrap(), v);
        }
    }

    #[test]
    fn exact_json_integers_use_all_digits_even_above_two_to_the_53() {
        let n = 1_u64 << 63;
        let value = Decimal::product(n as f64, 1.).unwrap();
        assert!(value == Decimal::bytes(n));
        assert!(value + Decimal::bytes(n - 1) == Decimal::bytes(u64::MAX));
    }
}
