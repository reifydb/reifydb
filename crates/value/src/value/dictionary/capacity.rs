// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DictionaryCapacity(u128);

impl DictionaryCapacity {
	pub const fn new(ids: u128) -> Self {
		Self(ids)
	}

	pub const fn ids(self) -> u128 {
		self.0
	}
}
