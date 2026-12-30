// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoreCapacity(usize);

impl StoreCapacity {
	pub const fn new(capacity: usize) -> Self {
		Self(capacity)
	}

	pub const fn capacity(self) -> usize {
		self.0
	}
}
