// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RngBound(u64);

impl RngBound {
	pub const fn new(bound: u64) -> Self {
		Self(bound)
	}

	pub const fn bound(self) -> u64 {
		self.0
	}
}
