// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

impl<D: PointDomain> PointTier<D> {
	pub(crate) fn tallied_bytes(&self) -> ByteSize {
		let total = self
			.all_shards()
			.map(|shard| {
				shard.lock()
					.entries
					.iter()
					.map(|entry| entry_footprint::<D>(&entry.key, &entry.row) as u64)
					.sum::<u64>()
			})
			.sum();
		ByteSize::from_bytes(total)
	}

	pub(crate) fn occupied_shards(&self) -> usize {
		self.all_shards().filter(|shard| !shard.lock().entries.is_empty()).count()
	}

	pub(crate) fn index_is_consistent(&self) -> bool {
		self.all_shards().all(|shard| {
			let shard = shard.lock();
			let Shard {
				index,
				entries,
				..
			} = &*shard;
			index.len() == entries.len()
				&& entries.iter().enumerate().all(|(slot, entry)| {
					index.find(entry_hash::<D>(entry), |resident| {
						let other = &entries[*resident as usize];
						other.key.dimension == entry.key.dimension
							&& other.key.key == entry.key.key
					})
					.copied() == Some(slot as u32)
				})
		})
	}
}
