// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Lanes(u64);

impl Lanes {
	pub const MAX: Self = Self(256);

	pub const fn new(lanes: u64) -> Self {
		Self(lanes)
	}

	pub const fn lanes(self) -> u64 {
		self.0
	}
}
