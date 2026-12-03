// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LoadConnections(usize);

impl LoadConnections {
	pub const DEFAULT: Self = Self(50);

	pub const fn connections(self) -> usize {
		self.0
	}
}
