// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub trait SafeMul: Sized {
	fn checked_mul(&self, r: &Self) -> Option<Self>;
	fn saturating_mul(&self, r: &Self) -> Self;
	fn wrapping_mul(&self, r: &Self) -> Self;
}

macro_rules! impl_safe_mul {
    ($($t:ty),*) => {
        $(
            impl SafeMul for $t {
                fn checked_mul(&self, r: &Self) -> Option<Self> {
                    <$t>::checked_mul(*self, *r)
                }
                fn saturating_mul(&self, r: &Self) -> Self {
                    <$t>::saturating_mul(*self, *r)
                }
                fn wrapping_mul(&self, r: &Self) -> Self {
                    <$t>::wrapping_mul(*self, *r)
                }
            }
        )*
    };
}

impl_safe_mul!(i8, i16, i32, i64, i128, u8, u16, u32, u64, u128);

use crate::value::decimal::Decimal;

impl SafeMul for Decimal {
	fn checked_mul(&self, r: &Self) -> Option<Self> {
		Decimal::checked_mul(self, r)
	}

	fn saturating_mul(&self, r: &Self) -> Self {
		Decimal::saturating_mul(self, r)
	}

	fn wrapping_mul(&self, r: &Self) -> Self {
		Decimal::saturating_mul(self, r)
	}
}

impl SafeMul for f32 {
	fn checked_mul(&self, r: &Self) -> Option<Self> {
		let result = *self * *r;
		if result.is_infinite() && self.is_finite() && r.is_finite() {
			None
		} else {
			Some(result)
		}
	}

	fn saturating_mul(&self, r: &Self) -> Self {
		let result = *self * *r;
		if result.is_infinite() {
			if result.is_sign_positive() {
				f32::MAX
			} else {
				f32::MIN
			}
		} else {
			result
		}
	}

	fn wrapping_mul(&self, r: &Self) -> Self {
		let result = *self * *r;
		if result.is_infinite() || result.is_nan() {
			let sign = if (self.is_sign_positive() && r.is_sign_positive())
				|| (self.is_sign_negative() && r.is_sign_negative())
			{
				1.0
			} else {
				-1.0
			};

			let wrapped_val = f32::MAX / 2.0;
			wrapped_val * sign
		} else {
			result
		}
	}
}

impl SafeMul for f64 {
	fn checked_mul(&self, r: &Self) -> Option<Self> {
		let result = *self * *r;
		if result.is_infinite() && self.is_finite() && r.is_finite() {
			None
		} else {
			Some(result)
		}
	}

	fn saturating_mul(&self, r: &Self) -> Self {
		let result = *self * *r;
		if result.is_infinite() {
			if result.is_sign_positive() {
				f64::MAX
			} else {
				f64::MIN
			}
		} else {
			result
		}
	}

	fn wrapping_mul(&self, r: &Self) -> Self {
		let result = *self * *r;
		if result.is_infinite() || result.is_nan() {
			let sign = if (self.is_sign_positive() && r.is_sign_positive())
				|| (self.is_sign_negative() && r.is_sign_negative())
			{
				1.0
			} else {
				-1.0
			};

			let wrapped_val = f64::MAX / 2.0;
			wrapped_val * sign
		} else {
			result
		}
	}
}

#[cfg(test)]
pub mod tests;
