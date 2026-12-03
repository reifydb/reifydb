// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MonthDays(u32);

impl MonthDays {
	pub const fn new(days: u32) -> Self {
		Self(days)
	}

	pub const fn days(self) -> u32 {
		self.0
	}
}
