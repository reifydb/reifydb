// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ParkedClaims(usize);

impl ParkedClaims {
	pub const MAX: Self = Self(16);

	pub const fn claims(self) -> usize {
		self.0
	}
}
