// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct NanosInDay(u64);

impl NanosInDay {
	pub const MAX: Self = Self(86_399_999_999_999);

	pub const fn new(nanos: u64) -> Self {
		Self(nanos)
	}

	pub const fn nanos(self) -> u64 {
		self.0
	}
}
