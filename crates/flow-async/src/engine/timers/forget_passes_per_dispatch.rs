// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ForgetPassesPerDispatch(usize);

impl ForgetPassesPerDispatch {
	pub const MAX: Self = Self(64);

	pub const EVENT: Self = Self(8);

	pub const fn passes(self) -> usize {
		self.0
	}
}
