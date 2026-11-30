// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub trait SafeDiv: Sized {
	fn checked_div(&self, r: &Self) -> Option<Self>;
	fn saturating_div(&self, r: &Self) -> Self;
	fn wrapping_div(&self, r: &Self) -> Self;
	fn is_zero(&self) -> bool;
}

macro_rules! impl_safe_div_signed {
    ($($t:ty),*) => {
        $(
            impl SafeDiv for $t {
                fn checked_div(&self, r: &Self) -> Option<Self> {
                    <$t>::checked_div(*self, *r)
                }
                fn saturating_div(&self, r: &Self) -> Self {
                    match <$t>::checked_div(*self, *r) {
                        Some(result) => result,
                        None => {
                            if *r == 0 {
                                0
                            } else {
                                <$t>::MAX
                            }
                        }
                    }
                }
                fn wrapping_div(&self, r: &Self) -> Self {
                    if *r == 0 { 0 } else { <$t>::wrapping_div(*self, *r) }
                }
                fn is_zero(&self) -> bool {
                    *self == 0
                }
            }
        )*
    };
}

macro_rules! impl_safe_div_unsigned {
    ($($t:ty),*) => {
        $(
            impl SafeDiv for $t {
                fn checked_div(&self, r: &Self) -> Option<Self> {
                    <$t>::checked_div(*self, *r)
                }
                fn saturating_div(&self, r: &Self) -> Self {
                    match <$t>::checked_div(*self, *r) {
                        Some(result) => result,
                        None => 0
                    }
                }
                fn wrapping_div(&self, r: &Self) -> Self {
                   if *r == 0 { 0 } else { <$t>::wrapping_div(*self, *r) }
                }
                fn is_zero(&self) -> bool {
                    *self == 0
                }
            }
        )*
    };
}

impl_safe_div_signed!(i8, i16, i32, i64, i128);
impl_safe_div_unsigned!(u8, u16, u32, u64, u128);

use crate::value::decimal::Decimal;

impl SafeDiv for Decimal {
	fn checked_div(&self, r: &Self) -> Option<Self> {
		Decimal::checked_div(self, r)
	}

	fn saturating_div(&self, r: &Self) -> Self {
		Decimal::saturating_div(self, r)
	}

	fn wrapping_div(&self, r: &Self) -> Self {
		if r.is_zero() {
			return Decimal::zero();
		}
		Decimal::saturating_div(self, r)
	}

	fn is_zero(&self) -> bool {
		Decimal::is_zero(self)
	}
}

impl SafeDiv for f32 {
	fn checked_div(&self, r: &Self) -> Option<Self> {
		let result = *self / *r;
		if result.is_infinite() && self.is_finite() && r.is_finite() {
			None
		} else {
			Some(result)
		}
	}

	fn saturating_div(&self, r: &Self) -> Self {
		let result = *self / *r;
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

	fn wrapping_div(&self, r: &Self) -> Self {
		let result = *self / *r;
		if result.is_finite() {
			result
		} else {
			0.0
		}
	}

	fn is_zero(&self) -> bool {
		*self == 0.0
	}
}

impl SafeDiv for f64 {
	fn checked_div(&self, r: &Self) -> Option<Self> {
		let result = *self / *r;
		if result.is_infinite() && self.is_finite() && r.is_finite() {
			None
		} else {
			Some(result)
		}
	}

	fn saturating_div(&self, r: &Self) -> Self {
		let result = *self / *r;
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

	fn wrapping_div(&self, r: &Self) -> Self {
		let result = *self / *r;
		if result.is_finite() {
			result
		} else {
			0.0
		}
	}

	fn is_zero(&self) -> bool {
		*self == 0.0
	}
}

#[cfg(test)]
pub mod tests;
