// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub trait SafeRemainder: Sized {
	fn checked_rem(&self, r: &Self) -> Option<Self>;
	fn saturating_rem(&self, r: &Self) -> Self;
	fn wrapping_rem(&self, r: &Self) -> Self;
	fn is_zero(&self) -> bool;
}

macro_rules! impl_safe_rem_signed {
    ($($t:ty),*) => {
        $(
            impl SafeRemainder for $t {
                fn checked_rem(&self, r: &Self) -> Option<Self> {
                    if *r == 0 || (*self == <$t>::MIN && *r == -1) {
                        None
                    } else {
                        Some(*self % *r)
                    }
                }
                fn saturating_rem(&self, r: &Self) -> Self {
                    if *r == 0 {
                        0
                    } else if *self == <$t>::MIN && *r == -1 {
                        0
                    } else {
                        *self % *r
                    }
                }
                fn wrapping_rem(&self, r: &Self) -> Self {
                    if *r == 0 {
                        0
                    } else {
                        (*self).wrapping_rem(*r)
                    }
                }
                fn is_zero(&self) -> bool {
                    *self == 0
                }
            }
        )*
    };
}

macro_rules! impl_safe_rem_unsigned {
    ($($t:ty),*) => {
        $(
            impl SafeRemainder for $t {
                fn checked_rem(&self, r: &Self) -> Option<Self> {
                    if *r == 0 {
                        None
                    } else {
                        Some(*self % *r)
                    }
                }
                fn saturating_rem(&self, r: &Self) -> Self {
                    if *r == 0 {
                        0
                    } else {
                        *self % *r
                    }
                }
                fn wrapping_rem(&self, r: &Self) -> Self {
                    if *r == 0 {
                        0
                    } else {
                        *self % *r
                    }
                }
                fn is_zero(&self) -> bool {
                    *self == 0
                }
            }
        )*
    };
}

impl_safe_rem_signed!(i8, i16, i32, i64, i128);
impl_safe_rem_unsigned!(u8, u16, u32, u64, u128);

use crate::value::decimal::Decimal;

impl SafeRemainder for Decimal {
	fn checked_rem(&self, r: &Self) -> Option<Self> {
		Decimal::checked_rem(self, r)
	}

	fn saturating_rem(&self, r: &Self) -> Self {
		Decimal::saturating_rem(self, r)
	}

	fn wrapping_rem(&self, r: &Self) -> Self {
		Decimal::saturating_rem(self, r)
	}

	fn is_zero(&self) -> bool {
		Decimal::is_zero(self)
	}
}

impl SafeRemainder for f32 {
	fn checked_rem(&self, r: &Self) -> Option<Self> {
		if *r == 0.0 {
			None
		} else {
			Some(*self % *r)
		}
	}

	fn saturating_rem(&self, r: &Self) -> Self {
		if *r == 0.0 || r.is_nan() || self.is_nan() {
			0.0
		} else {
			let result = *self % *r;
			if result.is_finite() {
				result
			} else {
				0.0
			}
		}
	}

	fn wrapping_rem(&self, r: &Self) -> Self {
		if *r == 0.0 {
			0.0
		} else {
			let result = *self % *r;
			if result.is_infinite() || result.is_nan() {
				0.0
			} else {
				result
			}
		}
	}

	fn is_zero(&self) -> bool {
		*self == 0.0
	}
}

impl SafeRemainder for f64 {
	fn checked_rem(&self, r: &Self) -> Option<Self> {
		if *r == 0.0 {
			None
		} else {
			Some(*self % *r)
		}
	}

	fn saturating_rem(&self, r: &Self) -> Self {
		if *r == 0.0 || r.is_nan() || self.is_nan() {
			0.0
		} else {
			let result = *self % *r;
			if result.is_finite() {
				result
			} else {
				0.0
			}
		}
	}

	fn wrapping_rem(&self, r: &Self) -> Self {
		if *r == 0.0 {
			0.0
		} else {
			let result = *self % *r;
			if result.is_infinite() || result.is_nan() {
				0.0
			} else {
				result
			}
		}
	}

	fn is_zero(&self) -> bool {
		*self == 0.0
	}
}

#[cfg(test)]
pub mod tests;
