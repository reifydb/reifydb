// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct InlineAdvance(usize);

impl InlineAdvance {
	pub const MAX: Self = Self(64);

	pub const fn new(versions: usize) -> Self {
		Self(versions)
	}

	pub const fn versions(self) -> usize {
		self.0
	}
}
