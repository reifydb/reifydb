// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SizeKeys(u64);

impl SizeKeys {
	pub const fn new(keys: u64) -> Self {
		Self(keys)
	}

	pub const fn keys(self) -> u64 {
		self.0
	}
}
