// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl_safe_convert_demote!(i32 => i8, i16);
impl_safe_convert_promote!(i32 => i64, i128);

impl_safe_convert!(i32 => u8, u16, u32, u64, u128);

impl_safe_convert_signed_to_float!(24; i32 => f32);
impl_safe_convert_signed_to_float!(53; i32 => f64);

impl_safe_convert_to_decimal_from_int!(i32);

#[cfg(test)]
pub mod tests;
