// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ParseDepth(usize);

impl ParseDepth {
	pub const MAX: Self = Self(128);

	pub const TREE_MAX: Self = Self(512);

	pub const fn depth(self) -> usize {
		self.0
	}
}
