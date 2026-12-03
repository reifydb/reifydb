// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StackSize(usize);

impl StackSize {
	pub const fn new(bytes: usize) -> Self {
		Self(bytes)
	}

	pub const fn bytes(self) -> usize {
		self.0
	}
}
