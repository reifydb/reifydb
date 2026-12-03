// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DivisionScale(u8);

impl DivisionScale {
	pub const MIN: Self = Self(6);

	pub const fn scale(self) -> u8 {
		self.0
	}
}
