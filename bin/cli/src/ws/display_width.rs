// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DisplayWidth(usize);

impl DisplayWidth {
	pub const fn new(width: usize) -> Self {
		Self(width)
	}

	pub const fn width(self) -> usize {
		self.0
	}
}
