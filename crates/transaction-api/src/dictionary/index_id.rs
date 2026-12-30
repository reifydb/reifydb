// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct IndexId(u128);

impl IndexId {
	pub const fn new(id: u128) -> Self {
		Self(id)
	}

	pub const fn id(self) -> u128 {
		self.0
	}
}
