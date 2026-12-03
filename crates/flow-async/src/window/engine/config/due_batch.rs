// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DueBatch(usize);

impl DueBatch {
	pub const DEFAULT: Self = Self(256);

	pub const fn new(windows: usize) -> Self {
		Self(windows)
	}

	pub const fn windows(self) -> usize {
		self.0
	}
}
