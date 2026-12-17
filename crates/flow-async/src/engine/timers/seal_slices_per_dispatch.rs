// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SealSlicesPerDispatch(usize);

impl SealSlicesPerDispatch {
	pub const MAX: Self = Self(8);

	pub const fn slices(self) -> usize {
		self.0
	}
}
