// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CopiedBytes(usize);

impl CopiedBytes {
	pub const MAX: Self = Self(256 * 1024);
	pub const ZERO: Self = Self(0);

	pub const fn plus(self, bytes: usize) -> Self {
		Self(self.0 + bytes)
	}
}
