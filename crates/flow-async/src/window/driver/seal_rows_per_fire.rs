// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SealRowsPerFire(usize);

impl SealRowsPerFire {
	pub const MAX: Self = Self(8);

	pub const fn rows(self) -> usize {
		self.0
	}
}
