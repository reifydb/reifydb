// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RecordLength(u32);

impl RecordLength {
	pub const MIN: Self = Self(44);

	pub const fn new(bytes: u32) -> Self {
		Self(bytes)
	}

	pub const fn bytes(self) -> u32 {
		self.0
	}
}
