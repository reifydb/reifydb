// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl_safe_convert_unsigned_demote!(u32 => u8, u16);
impl_safe_convert_promote!(u32 => u64, u128);

impl_safe_unsigned_convert!(u32 => i8, i16, i32, i64, i128);

impl_safe_convert_unsigned_to_float!(24; u32 => f32);
impl_safe_convert_unsigned_to_float!(53; u32 => f64);

impl_safe_convert_to_decimal_from_int!(u32);

#[cfg(test)]
pub mod tests;
