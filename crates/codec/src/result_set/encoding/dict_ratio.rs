// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub struct DictRatio(f64);

impl DictRatio {
	pub const fn new(ratio: f64) -> Self {
		Self(ratio)
	}

	pub const fn ratio(self) -> f64 {
		self.0
	}
}
