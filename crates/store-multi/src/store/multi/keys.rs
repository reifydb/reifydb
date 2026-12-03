// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Keys(usize);

impl Keys {
	pub const fn new(keys: usize) -> Self {
		Self(keys)
	}

	pub const fn keys(self) -> usize {
		self.0
	}
}
