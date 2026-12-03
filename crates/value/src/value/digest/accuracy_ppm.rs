// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AccuracyPpm(u32);

impl AccuracyPpm {
	pub const MIN: Self = Self(1_000);
	pub const MAX: Self = Self(100_000);

	pub const fn new(ppm: u32) -> Self {
		Self(ppm)
	}

	pub const fn ppm(self) -> u32 {
		self.0
	}
}
