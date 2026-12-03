// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub struct Price(f64);

impl Price {
	pub const MAX: Self = Self(1e17);

	pub const fn price(self) -> f64 {
		self.0
	}
}
