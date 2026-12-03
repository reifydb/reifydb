// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Requests(u64);

impl Requests {
	pub const DEFAULT: Self = Self(100_000);

	pub const fn requests(self) -> u64 {
		self.0
	}
}
