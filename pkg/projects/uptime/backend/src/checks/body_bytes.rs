// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BodyBytes(usize);

impl BodyBytes {
	pub const MAX: Self = Self(512 * 1024);

	pub const fn bytes(self) -> usize {
		self.0
	}
}
