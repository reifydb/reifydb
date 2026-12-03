// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimersPerDispatch(usize);

impl TimersPerDispatch {
	pub const MAX: Self = Self(8_192);

	pub const fn timers(self) -> usize {
		self.0
	}
}
