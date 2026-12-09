// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Batches(usize);

impl Batches {
	pub const fn new(batches: usize) -> Self {
		Self(batches)
	}

	pub const fn batches(self) -> usize {
		self.0
	}
}
