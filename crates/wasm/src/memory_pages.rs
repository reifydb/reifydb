// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MemoryPages(u32);

impl MemoryPages {
	pub const fn new(pages: u32) -> Self {
		Self(pages)
	}

	pub const fn pages(self) -> u32 {
		self.0
	}
}
