// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl_safe_convert_demote!(i128 => i8, i16, i32, i64);

impl_safe_convert!(i128 => u8, u16, u32, u64, u128);

impl_safe_convert_signed_to_float!(24; i128 => f32);
impl_safe_convert_signed_to_float!(53; i128 => f64);

impl_safe_convert_to_decimal_from_large_int!(i128);

#[cfg(test)]
pub mod tests;
