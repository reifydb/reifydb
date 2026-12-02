// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::decimal::Decimal;

impl From<i8> for Decimal {
	fn from(value: i8) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i16> for Decimal {
	fn from(value: i16) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i32> for Decimal {
	fn from(value: i32) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i64> for Decimal {
	fn from(value: i64) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<i128> for Decimal {
	fn from(value: i128) -> Self {
		Self::from_i128(value)
	}
}

impl From<u8> for Decimal {
	fn from(value: u8) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u16> for Decimal {
	fn from(value: u16) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u32> for Decimal {
	fn from(value: u32) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u64> for Decimal {
	fn from(value: u64) -> Self {
		Self::from_i128(value as i128)
	}
}

impl From<u128> for Decimal {
	fn from(value: u128) -> Self {
		Self::from_u128(value)
	}
}

impl From<f32> for Decimal {
	fn from(value: f32) -> Self {
		if !value.is_finite() {
			return Self::zero();
		}
		Self::from_f32(value).unwrap_or_else(|| Self::saturated(value < 0.0, 0))
	}
}

impl From<f64> for Decimal {
	fn from(value: f64) -> Self {
		if !value.is_finite() {
			return Self::zero();
		}
		Self::from_f64(value).unwrap_or_else(|| Self::saturated(value < 0.0, 0))
	}
}
