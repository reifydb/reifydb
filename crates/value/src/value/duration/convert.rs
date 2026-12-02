// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, time::Duration as StdDuration};

use crate::{
	error::ValueError,
	fragment::Fragment,
	value::{
		duration::{DAYS_PER_MONTH, Duration, NANOS_PER_DAY, SECONDS_PER_YEAR},
		temporal::parse::duration::parse_duration,
	},
};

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
