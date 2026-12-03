// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Samples(usize);

impl Samples {
	pub const DEFAULT: Self = Self(100_000);

	pub const fn new(samples: usize) -> Self {
		Self(samples)
	}

	pub const fn samples(self) -> usize {
		self.0
	}
}
