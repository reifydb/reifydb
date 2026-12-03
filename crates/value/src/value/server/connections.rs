// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Connections(usize);

impl Connections {
	pub const fn new(connections: usize) -> Self {
		Self(connections)
	}

	pub const fn connections(self) -> usize {
		self.0
	}
}
