// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_types)]

use std::{
	fmt::{self, Display, Formatter, Write},
	str::FromStr,
	time::Duration as StdDuration,
};

use serde::{Deserialize, Deserializer, Serialize, de::Error as DeserializeError};

use crate::{
	error::{TemporalKind, TypeError, ValueError},
	fragment::Fragment,
	reifydb_assertions,
	value::temporal::parse::duration::parse_duration,
};

#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct Duration {
	months: i32,
	days: i32,
	nanos: i64,
}

impl<'de> Deserialize<'de> for Duration {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: Deserializer<'de>,
	{
		#[derive(Deserialize)]
		struct RawDuration {
			months: i32,
			days: i32,
			nanos: i64,
		}

		let raw = RawDuration::deserialize(deserializer)?;
		Duration::normalized(raw.months, raw.days, raw.nanos).map_err(DeserializeError::custom)
	}
}

const NANOS_PER_DAY: i64 = 86_400_000_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
const DAYS_PER_MONTH: i64 = 30;
const SECONDS_PER_YEAR: i64 = 31_557_600;

impl Default for Duration {
	fn default() -> Self {
		Self::zero()
	}
}

impl Duration {
	fn overflow_err(message: impl Into<String>) -> TypeError {
		TypeError::Temporal {
			kind: TemporalKind::DurationOverflow {
				message: message.into(),
			},
			message: "duration overflow".to_string(),
			fragment: Fragment::None,
		}
	}

	fn mixed_sign_err(days: i32, nanos: i64) -> TypeError {
		TypeError::Temporal {
			kind: TemporalKind::DurationMixedSign {
				days,
				nanos,
			},
			message: format!(
				"duration days and nanos must share the same sign, got days={days}, nanos={nanos}"
			),
			fragment: Fragment::None,
		}
	}

	fn normalized(months: i32, days: i32, nanos: i64) -> Result<Self, Box<TypeError>> {
		let extra_days = i32::try_from(nanos / NANOS_PER_DAY)
			.map_err(|_| Box::new(Self::overflow_err("the days component overflows Duration range")))?;
		let nanos = nanos % NANOS_PER_DAY;
		let days = days
			.checked_add(extra_days)
			.ok_or_else(|| Box::new(Self::overflow_err("the days component overflows Duration range")))?;

		if (days > 0 && nanos < 0) || (days < 0 && nanos > 0) {
			return Err(Box::new(Self::mixed_sign_err(days, nanos)));
		}

		Ok(Self {
			months,
			days,
			nanos,
		})
	}

	pub fn new(months: i32, days: i32, nanos: i64) -> Result<Self, Box<TypeError>> {
		Self::normalized(months, days, nanos)
	}

	pub fn from_seconds(seconds: i64) -> Result<Self, Box<TypeError>> {
		Self::normalized(0, 0, Self::scaled(seconds, 1_000_000_000, "seconds")?)
	}

	pub fn from_milliseconds(milliseconds: i64) -> Result<Self, Box<TypeError>> {
		Self::normalized(0, 0, Self::scaled(milliseconds, 1_000_000, "milliseconds")?)
	}

	fn scaled(amount: i64, nanos_per_unit: i64, unit: &str) -> Result<i64, Box<TypeError>> {
		amount.checked_mul(nanos_per_unit).ok_or_else(|| {
			Box::new(Self::overflow_err(format!("{} {} overflows Duration range", amount, unit)))
		})
	}

	pub fn from_microseconds(microseconds: i64) -> Result<Self, Box<TypeError>> {
		let nanos = microseconds.checked_mul(1_000).ok_or_else(|| {
			Box::new(Self::overflow_err(format!("{} microseconds overflows Duration range", microseconds)))
		})?;
		Self::normalized(0, 0, nanos)
	}

	pub fn from_micros_infallible(microseconds: u64) -> Self {
		const US_PER_DAY: u64 = 86_400_000_000;
		let whole_days = microseconds / US_PER_DAY;
		let remainder_us = microseconds % US_PER_DAY;
		let days = if whole_days > i32::MAX as u64 {
			i32::MAX
		} else {
			whole_days as i32
		};
		Self {
			months: 0,
			days,
			nanos: (remainder_us * 1_000) as i64,
		}
	}

	pub fn from_nanos_infallible(nanoseconds: u64) -> Self {
		const NS_PER_DAY: u64 = 86_400_000_000_000;
		let whole_days = nanoseconds / NS_PER_DAY;
		let remainder_ns = nanoseconds % NS_PER_DAY;
		let days = if whole_days > i32::MAX as u64 {
			i32::MAX
		} else {
			whole_days as i32
		};
		Self {
			months: 0,
			days,
			nanos: remainder_ns as i64,
		}
	}

	pub const fn from_nanoseconds_const(nanoseconds: i64) -> Self {
		reifydb_assertions! {
			let day_count = nanoseconds / NANOS_PER_DAY;
			assert!(
				day_count >= i32::MIN as i64 && day_count <= i32::MAX as i64,
				"nanoseconds overflows Duration range"
			);
		}
		Self {
			months: 0,
			days: (nanoseconds / NANOS_PER_DAY) as i32,
			nanos: nanoseconds % NANOS_PER_DAY,
		}
	}

	pub const fn from_microseconds_const(microseconds: i64) -> Self {
		reifydb_assertions! {
			assert!(
				microseconds.checked_mul(1_000).is_some(),
				"microseconds overflows Duration range"
			);
		}
		Self::from_nanoseconds_const(microseconds * 1_000)
	}

	pub const fn from_milliseconds_const(milliseconds: i64) -> Self {
		reifydb_assertions! {
			assert!(
				milliseconds.checked_mul(1_000_000).is_some(),
				"milliseconds overflows Duration range"
			);
		}
		Self::from_nanoseconds_const(milliseconds * 1_000_000)
	}

	pub const fn from_seconds_const(seconds: i64) -> Self {
		reifydb_assertions! {
			assert!(
				seconds.checked_mul(1_000_000_000).is_some(),
				"seconds overflows Duration range"
			);
		}
		Self::from_nanoseconds_const(seconds * 1_000_000_000)
	}

	pub const fn from_minutes_const(minutes: i64) -> Self {
		reifydb_assertions! {
			assert!(
				minutes.checked_mul(60_000_000_000).is_some(),
				"minutes overflows Duration range"
			);
		}
		Self::from_nanoseconds_const(minutes * 60_000_000_000)
	}

	pub const fn from_hours_const(hours: i64) -> Self {
		reifydb_assertions! {
			assert!(
				hours.checked_mul(3_600_000_000_000).is_some(),
				"hours overflows Duration range"
			);
		}
		Self::from_nanoseconds_const(hours * 3_600_000_000_000)
	}

	pub fn from_nanoseconds(nanoseconds: i64) -> Result<Self, Box<TypeError>> {
		Self::normalized(0, 0, nanoseconds)
	}

	pub fn from_minutes(minutes: i64) -> Result<Self, Box<TypeError>> {
		Self::normalized(0, 0, Self::scaled(minutes, 60_000_000_000, "minutes")?)
	}

	pub fn from_hours(hours: i64) -> Result<Self, Box<TypeError>> {
		Self::normalized(0, 0, Self::scaled(hours, 3_600_000_000_000, "hours")?)
	}

	pub fn from_days(days: i64) -> Result<Self, Box<TypeError>> {
		let days = i32::try_from(days)
			.map_err(|_| Box::new(Self::overflow_err(format!("{} days overflows Duration range", days))))?;
		Self::normalized(0, days, 0)
	}

	pub fn from_weeks(weeks: i64) -> Result<Self, Box<TypeError>> {
		let days = weeks.checked_mul(7).ok_or_else(|| {
			Box::new(Self::overflow_err(format!("{} weeks overflows Duration range", weeks)))
		})?;
		let days = i32::try_from(days).map_err(|_| {
			Box::new(Self::overflow_err(format!("{} weeks overflows Duration range", weeks)))
		})?;
		Self::normalized(0, days, 0)
	}

	pub fn from_months(months: i64) -> Result<Self, Box<TypeError>> {
		let months = i32::try_from(months).map_err(|_| {
			Box::new(Self::overflow_err(format!("{} months overflows Duration range", months)))
		})?;
		Self::normalized(months, 0, 0)
	}

	pub fn from_years(years: i64) -> Result<Self, Box<TypeError>> {
		let months = years.checked_mul(12).ok_or_else(|| {
			Box::new(Self::overflow_err(format!("{} years overflows Duration range", years)))
		})?;
		let months = i32::try_from(months).map_err(|_| {
			Box::new(Self::overflow_err(format!("{} years overflows Duration range", years)))
		})?;
		Self::normalized(months, 0, 0)
	}

	pub fn zero() -> Self {
		Self {
			months: 0,
			days: 0,
			nanos: 0,
		}
	}

	pub const MAX: Self = Self {
		months: i32::MAX,
		days: i32::MAX,
		nanos: NANOS_PER_DAY - 1,
	};

	fn checked_total(
		&self,
		per_year: i64,
		per_month: i64,
		per_day: i64,
		sub_day: i64,
		unit: &str,
	) -> Result<i64, Box<TypeError>> {
		let years = (self.months / 12) as i64;
		let rem_months = (self.months % 12) as i64;
		years.checked_mul(per_year)
			.and_then(|a| rem_months.checked_mul(per_month).and_then(|b| a.checked_add(b)))
			.and_then(|a| (self.days as i64).checked_mul(per_day).and_then(|b| a.checked_add(b)))
			.and_then(|a| a.checked_add(sub_day))
			.ok_or_else(|| Box::new(Self::overflow_err(format!("Duration overflows {} range", unit))))
	}

	pub fn seconds(&self) -> Result<i64, Box<TypeError>> {
		self.checked_total(
			SECONDS_PER_YEAR,
			DAYS_PER_MONTH * SECONDS_PER_DAY,
			SECONDS_PER_DAY,
			self.nanos / 1_000_000_000,
			"seconds",
		)
	}

	pub fn milliseconds(&self) -> Result<i64, Box<TypeError>> {
		self.checked_total(
			SECONDS_PER_YEAR * 1_000,
			DAYS_PER_MONTH * SECONDS_PER_DAY * 1_000,
			SECONDS_PER_DAY * 1_000,
			self.nanos / 1_000_000,
			"milliseconds",
		)
	}

	pub fn microseconds(&self) -> Result<i64, Box<TypeError>> {
		self.checked_total(
			SECONDS_PER_YEAR * 1_000_000,
			DAYS_PER_MONTH * SECONDS_PER_DAY * 1_000_000,
			SECONDS_PER_DAY * 1_000_000,
			self.nanos / 1_000,
			"microseconds",
		)
	}

	pub fn nanoseconds(&self) -> Result<i64, Box<TypeError>> {
		self.checked_total(
			SECONDS_PER_YEAR * 1_000_000_000,
			NANOS_PER_DAY * DAYS_PER_MONTH,
			NANOS_PER_DAY,
			self.nanos,
			"nanoseconds",
		)
	}

	pub fn get_months(&self) -> i32 {
		self.months
	}

	pub fn get_days(&self) -> i32 {
		self.days
	}

	pub fn get_nanos(&self) -> i64 {
		self.nanos
	}

	pub fn as_nanos(&self) -> Result<i64, Box<TypeError>> {
		self.nanoseconds()
	}

	pub fn is_positive(&self) -> bool {
		self.months >= 0
			&& self.days >= 0 && self.nanos >= 0
			&& (self.months > 0 || self.days > 0 || self.nanos > 0)
	}

	pub fn is_negative(&self) -> bool {
		self.months <= 0
			&& self.days <= 0 && self.nanos <= 0
			&& (self.months < 0 || self.days < 0 || self.nanos < 0)
	}

	pub fn abs(&self) -> Result<Self, Box<TypeError>> {
		let absed = self
			.months
			.checked_abs()
			.zip(self.days.checked_abs())
			.zip(self.nanos.checked_abs())
			.ok_or_else(|| {
				Box::new(Self::overflow_err(
					"taking the absolute value of the Duration overflows its range".to_string(),
				))
			})?;
		let ((months, days), nanos) = absed;
		Ok(Self {
			months,
			days,
			nanos,
		})
	}

	pub fn negate(&self) -> Result<Self, Box<TypeError>> {
		let negated = self
			.months
			.checked_neg()
			.zip(self.days.checked_neg())
			.zip(self.nanos.checked_neg())
			.ok_or_else(|| {
				Box::new(Self::overflow_err("negating the Duration overflows its range".to_string()))
			})?;
		let ((months, days), nanos) = negated;
		Ok(Self {
			months,
			days,
			nanos,
		})
	}

	pub fn to_iso_string(&self) -> String {
		if self.months == 0 && self.days == 0 && self.nanos == 0 {
			return "PT0S".to_string();
		}

		let mut result = String::from("P");

		let years = self.months / 12;
		let months = self.months % 12;

		if years != 0 {
			write!(result, "{}Y", years).unwrap();
		}
		if months != 0 {
			write!(result, "{}M", months).unwrap();
		}

		let total_seconds = self.nanos / 1_000_000_000;
		let remaining_nanos = self.nanos % 1_000_000_000;

		let extra_days = total_seconds / 86400;
		let remaining_seconds = total_seconds % 86400;

		let display_days = self.days + extra_days as i32;
		let hours = remaining_seconds / 3600;
		let minutes = (remaining_seconds % 3600) / 60;
		let seconds = remaining_seconds % 60;

		if display_days != 0 {
			write!(result, "{}D", display_days).unwrap();
		}

		if hours != 0 || minutes != 0 || seconds != 0 || remaining_nanos != 0 {
			result.push('T');

			if hours != 0 {
				write!(result, "{}H", hours).unwrap();
			}
			if minutes != 0 {
				write!(result, "{}M", minutes).unwrap();
			}
			if seconds != 0 || remaining_nanos != 0 {
				if remaining_nanos != 0 {
					let fractional = remaining_nanos as f64 / 1_000_000_000.0;
					let total_seconds_f = seconds as f64 + fractional;
					let formatted_str = format!("{:.9}", total_seconds_f);
					let formatted = formatted_str.trim_end_matches('0').trim_end_matches('.');
					write!(result, "{}S", formatted).unwrap();
				} else {
					write!(result, "{}S", seconds).unwrap();
				}
			}
		}

		result
	}
}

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

impl Display for Duration {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		if self.months == 0 && self.days == 0 && self.nanos == 0 {
			return write!(f, "0s");
		}

		let years = self.months / 12;
		let months = self.months % 12;

		let total_seconds = self.nanos / 1_000_000_000;
		let remaining_nanos = self.nanos % 1_000_000_000;

		let extra_days = total_seconds / 86400;
		let remaining_seconds = total_seconds % 86400;

		let display_days = self.days + extra_days as i32;
		let hours = remaining_seconds / 3600;
		let minutes = (remaining_seconds % 3600) / 60;
		let seconds = remaining_seconds % 60;

		let abs_remaining = remaining_nanos.abs();
		let ms = abs_remaining / 1_000_000;
		let us = (abs_remaining % 1_000_000) / 1_000;
		let ns = abs_remaining % 1_000;

		if years != 0 {
			write!(f, "{}y", years)?;
		}
		if months != 0 {
			write!(f, "{}mo", months)?;
		}
		if display_days != 0 {
			write!(f, "{}d", display_days)?;
		}
		if hours != 0 {
			write!(f, "{}h", hours)?;
		}
		if minutes != 0 {
			write!(f, "{}m", minutes)?;
		}
		if seconds != 0 {
			write!(f, "{}s", seconds)?;
		}

		if ms != 0 || us != 0 || ns != 0 {
			if remaining_nanos < 0
				&& seconds == 0 && hours == 0
				&& minutes == 0 && display_days == 0
				&& years == 0 && months == 0
			{
				write!(f, "-")?;
			}
			if ms != 0 {
				write!(f, "{}ms", ms)?;
			}
			if us != 0 {
				write!(f, "{}us", us)?;
			}
			if ns != 0 {
				write!(f, "{}ns", ns)?;
			}
		}

		Ok(())
	}
}

impl Duration {
	pub fn is_zero(&self) -> bool {
		self.months == 0 && self.days == 0 && self.nanos == 0
	}

	pub fn to_std(&self) -> StdDuration {
		let years = (self.months / 12) as i128;
		let rem_months = (self.months % 12) as i128;
		let total = years * SECONDS_PER_YEAR as i128 * 1_000_000_000
			+ rem_months * DAYS_PER_MONTH as i128 * NANOS_PER_DAY as i128
			+ self.days as i128 * NANOS_PER_DAY as i128
			+ self.nanos as i128;
		StdDuration::from_nanos(u64::try_from(total.max(0)).unwrap_or(u64::MAX))
	}

	pub fn from_std(duration: StdDuration) -> Self {
		let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
		Self::from_nanos_infallible(nanos)
	}
}

impl From<Duration> for StdDuration {
	fn from(duration: Duration) -> Self {
		duration.to_std()
	}
}

impl From<StdDuration> for Duration {
	fn from(duration: StdDuration) -> Self {
		Self::from_std(duration)
	}
}

impl FromStr for Duration {
	type Err = ValueError;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		parse_duration(Fragment::internal(s.trim()))
	}
}

#[cfg(test)]
mod tests;
