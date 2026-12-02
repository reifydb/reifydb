// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::TypeError,
	value::duration::{Duration, NANOS_PER_DAY},
};

impl Duration {
	pub fn try_add(self, rhs: Self) -> Result<Self, Box<TypeError>> {
		let months = self
			.months
			.checked_add(rhs.months)
			.ok_or_else(|| Box::new(Self::overflow_err("the months component overflows Duration range")))?;
		let days = self
			.days
			.checked_add(rhs.days)
			.ok_or_else(|| Box::new(Self::overflow_err("the days component overflows Duration range")))?;
		let nanos = self.nanos.checked_add(rhs.nanos).ok_or_else(|| {
			Box::new(Self::overflow_err("the nanoseconds component overflows Duration range"))
		})?;
		Self::normalized(months, days, nanos)
	}

	pub fn try_sub(self, rhs: Self) -> Result<Self, Box<TypeError>> {
		let months = self
			.months
			.checked_sub(rhs.months)
			.ok_or_else(|| Box::new(Self::overflow_err("the months component overflows Duration range")))?;
		let days = self
			.days
			.checked_sub(rhs.days)
			.ok_or_else(|| Box::new(Self::overflow_err("the days component overflows Duration range")))?;
		let nanos = self.nanos.checked_sub(rhs.nanos).ok_or_else(|| {
			Box::new(Self::overflow_err("the nanoseconds component overflows Duration range"))
		})?;
		Self::normalized(months, days, nanos)
	}

	pub fn try_mul(self, rhs: i64) -> Result<Self, Box<TypeError>> {
		let rhs_i32 = i32::try_from(rhs).map_err(|_| {
			Box::new(Self::overflow_err(format!("multiplier {} overflows Duration range", rhs)))
		})?;
		let months = self
			.months
			.checked_mul(rhs_i32)
			.ok_or_else(|| Box::new(Self::overflow_err("the months component overflows Duration range")))?;
		let days = self
			.days
			.checked_mul(rhs_i32)
			.ok_or_else(|| Box::new(Self::overflow_err("the days component overflows Duration range")))?;
		let nanos = self.nanos.checked_mul(rhs).ok_or_else(|| {
			Box::new(Self::overflow_err("the nanoseconds component overflows Duration range"))
		})?;
		Self::normalized(months, days, nanos)
	}

	pub fn div_duration(self, rhs: Self) -> Result<i64, Box<TypeError>> {
		let divisor = rhs.as_nanos()?;
		if divisor == 0 {
			return Err(Box::new(Self::overflow_err("cannot divide a duration by a zero duration")));
		}
		Ok(self.as_nanos()? / divisor)
	}

	fn saturating_normalized(months: i32, days: i32, nanos: i64) -> Self {
		let total = days as i128 * NANOS_PER_DAY as i128 + nanos as i128;
		let new_days = (total / NANOS_PER_DAY as i128).clamp(i32::MIN as i128, i32::MAX as i128) as i32;
		let new_nanos = (total % NANOS_PER_DAY as i128) as i64;
		Self {
			months,
			days: new_days,
			nanos: new_nanos,
		}
	}

	pub fn saturating_add(self, rhs: Self) -> Self {
		Self::saturating_normalized(
			self.months.saturating_add(rhs.months),
			self.days.saturating_add(rhs.days),
			self.nanos.saturating_add(rhs.nanos),
		)
	}

	pub fn saturating_sub(self, rhs: Self) -> Self {
		Self::saturating_normalized(
			self.months.saturating_sub(rhs.months),
			self.days.saturating_sub(rhs.days),
			self.nanos.saturating_sub(rhs.nanos),
		)
	}

	pub fn saturating_mul(self, rhs: i64) -> Self {
		let months = (self.months as i128 * rhs as i128).clamp(i32::MIN as i128, i32::MAX as i128) as i32;
		let days = (self.days as i128 * rhs as i128).clamp(i32::MIN as i128, i32::MAX as i128) as i32;
		Self::saturating_normalized(months, days, self.nanos.saturating_mul(rhs))
	}
}
