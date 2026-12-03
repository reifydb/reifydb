// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SpriteSize(usize);

impl SpriteSize {
	pub const MAX: Self = Self(128);

	pub const fn pixels(self) -> usize {
		self.0
	}
}
