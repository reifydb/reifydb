// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl_safe_convert_unsigned_demote!(u16 => u8);
impl_safe_convert_promote!(u16 => u32, u64, u128);

impl_safe_unsigned_convert!(u16 => i8, i16, i32, i64, i128);

impl_safe_convert_unsigned_to_float!(24; u16 => f32);
impl_safe_convert_unsigned_to_float!(53; u16 => f64);

impl_safe_convert_to_decimal_from_int!(u16);

#[cfg(test)]
pub mod tests;
