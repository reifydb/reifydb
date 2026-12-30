// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BatchEntries(u64);

impl BatchEntries {
	pub const MAX: Self = Self(1_000_000);

	pub const fn new(entries: u64) -> Self {
		Self(entries)
	}

	pub const fn entries(self) -> u64 {
		self.0
	}
}
