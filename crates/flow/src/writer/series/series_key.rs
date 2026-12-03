// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeriesKey(u64);

impl SeriesKey {
	pub const fn new(key: u64) -> Self {
		Self(key)
	}

	pub const fn key(self) -> u64 {
		self.0
	}
}
