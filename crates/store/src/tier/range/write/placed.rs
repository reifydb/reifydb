// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::key::typed::Edge;

#[cfg(test)]
use crate::tier::range::write::tests;
use crate::tier::range::{RangeDomain, RangeTier, head::in_head_band};

const INVALIDATE_HOLD_KEYS: usize = 16;

impl<D: RangeDomain> RangeTier<D> {
	pub fn place_invalidations(
		&self,
		dimension: D::Dimension,
		keys: impl Iterator<Item = D::Key>,
	) -> Vec<(usize, D::Partition, D::Key)> {
		let mut placed: Vec<(usize, D::Partition, D::Key)> = keys
			.filter_map(|key| {
				let partition = self.cacheable(dimension, None, &key)?;
				Some((self.shard_index(&partition), partition, key))
			})
			.collect();
		placed.sort_by_key(|(index, ..)| *index);
		placed
	}

	pub fn invalidate_placed(&self, dimension: D::Dimension, placed: &[(usize, D::Partition, D::Key)]) {
		if placed.is_empty() {
			return;
		}
		self.withdraw_placed(dimension, placed);
		#[cfg(test)]
		tests::write_interlock();
		let mut run = placed.iter().peekable();
		while let Some((index, partition, key)) = run.next() {
			let mut shard = self.shard(*index).lock();
			Self::discard_locked(&mut shard, partition, key);
			let mut held = 1;
			while let Some((_, partition, key)) = run.next_if(|(next, ..)| next == index) {
				if held == INVALIDATE_HOLD_KEYS {
					shard.bump();
					held = 0;
				}
				held += 1;
				Self::discard_locked(&mut shard, partition, key);
			}
		}
		self.withdraw_placed(dimension, placed);
	}

	fn withdraw_placed(&self, dimension: D::Dimension, placed: &[(usize, D::Partition, D::Key)]) {
		let mut coverage = self.coverage().write();
		for (_, _, key) in placed {
			coverage.shrink_range(dimension, &Edge::Key(key.clone()), &D::just_past(key));
			if in_head_band::<D>(dimension, key) {
				if coverage.head(dimension).is_some_and(|current| current.covers(key)) {
					coverage.set_head(dimension, Edge::Key(key.clone()));
				}
				self.record_head_change();
			}
			self.record_retraction();
		}
	}
}
