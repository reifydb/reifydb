// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimersPerScan(usize);

impl TimersPerScan {
	pub const MAX: Self = Self(1_024);

	pub const fn new(timers: usize) -> Self {
		Self(timers)
	}

	pub const fn timers(self) -> usize {
		self.0
	}
}
