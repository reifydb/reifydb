// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl_safe_convert_unsigned_demote!(u128 => u8, u16, u32, u64);

impl_safe_unsigned_convert!(u128 => i8, i16, i32, i64, i128);

impl_safe_convert_unsigned_to_float!(24; u128 => f32);
impl_safe_convert_unsigned_to_float!(53; u128 => f64);

impl_safe_convert_to_decimal_from_large_int!(u128);

#[cfg(test)]
pub mod tests;
