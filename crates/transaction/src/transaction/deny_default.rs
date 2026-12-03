// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DenyDefault(bool);

impl DenyDefault {
	pub const fn new(deny: bool) -> Self {
		Self(deny)
	}

	pub const fn denies(self) -> bool {
		self.0
	}
}
