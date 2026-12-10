// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DurableConsumers(usize);

impl DurableConsumers {
	pub const MAX: Self = Self(16);

	pub const fn consumers(self) -> usize {
		self.0
	}
}
