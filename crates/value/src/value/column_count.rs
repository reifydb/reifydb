// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ColumnCount(usize);

impl ColumnCount {
	pub const MAX: Self = Self(u16::MAX as usize);

	pub const fn columns(self) -> usize {
		self.0
	}
}
