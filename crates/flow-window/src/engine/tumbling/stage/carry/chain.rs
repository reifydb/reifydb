// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::state::seal::coord::Coord;

#[derive(Debug, Clone)]
pub struct Chain<C> {
	pub high_water: Option<u64>,
	pub immutable_up_to: Option<u64>,
	pub immutable_carry: Option<C>,
	pub starts: Vec<u64>,
}

impl<C> Chain<C> {
	pub(crate) fn settled<S: Coord>(&self, immutable: S::Span) -> usize {
		let Some(high_water) = self.high_water.map(S::from_order) else {
			return 0;
		};
		self.starts.iter().take_while(|start| high_water.span_since(S::from_order(**start)) > immutable).count()
	}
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
