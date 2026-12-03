// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ClaimCount(u32);

impl ClaimCount {
	pub const DEFAULT: Self = Self(1);

	pub const fn new(count: u32) -> Self {
		Self(count)
	}

	pub const fn count(self) -> u32 {
		self.0
	}
}
