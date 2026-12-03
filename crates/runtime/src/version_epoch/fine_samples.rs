// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FineSamples(usize);

impl FineSamples {
	pub const DEFAULT: Self = Self(3_600);

	pub const fn new(samples: usize) -> Self {
		Self(samples)
	}

	pub const fn samples(self) -> usize {
		self.0
	}
}
