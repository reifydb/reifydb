// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl_safe_convert_float_demote!(f64 => f32);

impl_safe_convert_float_to_signed!(f64 => i8, i16, i32, i64, i128);

impl_safe_convert_float_to_unsigned!(f64 => u8, u16, u32, u64, u128);

impl_safe_convert_to_decimal_from_float!(f64 => from_f64);

#[cfg(test)]
pub mod tests;
