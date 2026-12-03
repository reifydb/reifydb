// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimerRounds(u32);

impl TimerRounds {
	pub const MAX: Self = Self(4_096);

	pub const fn rounds(self) -> u32 {
		self.0
	}
}
