// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::byte_size::ByteSize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CompileCapacity(usize);

impl CompileCapacity {
	pub const DEFAULT: Self = Self(1024 * 8);

	pub const BYTES: ByteSize = ByteSize::from_mib(256);

	pub const TEMPLATE_LITERALS_MAX: u32 = 1024;

	pub const fn new(entries: usize) -> Self {
		Self(entries)
	}

	pub const fn entries(self) -> usize {
		self.0
	}
}
