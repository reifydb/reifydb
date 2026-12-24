// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Debug, Clone)]
pub struct Chain<C> {
	pub high_water: Option<u64>,
	pub immutable_up_to: Option<u64>,
	pub immutable_carry: Option<C>,
	pub starts: Vec<u64>,
}

impl<C> Default for Chain<C> {
	fn default() -> Self {
		Self {
			high_water: None,
			immutable_up_to: None,
			immutable_carry: None,
			starts: Vec::new(),
		}
	}
}
