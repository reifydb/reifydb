// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

macro_rules! impl_safe_convert_decimal_to_int {
    ($($dst:ty),*) => {
        $(
            impl SafeConvert<$dst> for Decimal {
                fn checked_convert(self) -> Option<$dst> {
                    narrow_i256(self.trunc())
                }

                fn saturating_convert(self) -> $dst {
                    if let Some(value) = narrow_i256(self.trunc()) {
                        value
                    } else if self.is_negative() {
                        <$dst>::MIN
                    } else {
                        <$dst>::MAX
                    }
                }

                fn wrapping_convert(self) -> $dst {
                    self.saturating_convert()
                }
            }
        )*
    };
}

macro_rules! impl_safe_convert_decimal_to_float {
    ($($dst:ty => $to:ident),*) => {
        $(
            impl SafeConvert<$dst> for Decimal {
                fn checked_convert(self) -> Option<$dst> {
                    let value = self.$to();
                    value.is_finite().then_some(value)
                }

                fn saturating_convert(self) -> $dst {
                    let value = self.$to();
                    if value.is_finite() {
                        value
                    } else if value.is_sign_negative() {
                        <$dst>::MIN
                    } else {
                        <$dst>::MAX
                    }
                }

                fn wrapping_convert(self) -> $dst {
                    self.saturating_convert()
                }
            }
        )*
    };
}

impl_safe_convert_decimal_to_int!(i8, i16, i32, i64, i128, u8, u16, u32, u64, u128);
impl_safe_convert_decimal_to_float!(f32 => to_f32, f64 => to_f64);

#[cfg(test)]
pub mod tests;
