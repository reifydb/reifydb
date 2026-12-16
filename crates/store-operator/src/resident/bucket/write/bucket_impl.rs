// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	mem::{self},
	ops::Bound,
};

use reifydb_core::{
	key::{
		operator::{
			keyspace::columns_width,
			state::{GroupStateKey, OperatorStateKey, group::GroupId},
			traits::Keyspace,
		},
		typed::{
			BoundedKey,
			layout::{KeyColumn, KeyLayout},
		},
	},
	state::typed::{SuffixBytes, pad_suffix},
};
use reifydb_value::byte_size::ByteSize;

#[cfg(test)]
use crate::resident::bucket::write::Staged;
use crate::{
	resident::bucket::{
		Bucket, FrozenRows, GroupIds,
		write::{StandardBucket, WriteEntry},
	},
	types::Scan,
};

impl<K: Keyspace> Bucket for StandardBucket<K> {
	fn footprint(&self) -> ByteSize {
		self.bytes
	}

	fn len(&self) -> usize {
		StandardBucket::len(self)
	}

	fn tombstone_len(&self) -> usize {
		StandardBucket::tombstone_len(self)
	}

	fn dirty_len(&self) -> usize {
		StandardBucket::dirty_len(self)
	}

	fn dirty_footprint(&self) -> ByteSize {
		StandardBucket::dirty_footprint(self)
	}

	fn freeze(&mut self) -> Option<(Box<dyn FrozenRows>, usize, ByteSize)> {
		StandardBucket::freeze(self)
	}

	fn forget_group(&mut self, group: GroupId) -> (usize, usize, ByteSize) {
		StandardBucket::forget_group(self, group)
	}

	#[cfg(test)]
	fn flushing_len(&self) -> usize {
		self.entries().filter(|(_, _, entry)| matches!(self.staged_of(entry), Staged::Flushing)).count()
	}

	fn evict_clean(&mut self, bytes: &mut ByteSize, tombstones: &mut usize) -> (usize, ByteSize) {
		StandardBucket::evict_clean(self, bytes, tombstones)
	}

	fn take_evicted(&mut self) -> Vec<WriteEntry> {
		mem::take(&mut self.evicted)
	}

	fn settle_flushing(&mut self) {
		StandardBucket::settle_flushing(self)
	}

	fn for_each(&self, visit: &mut dyn FnMut(GroupId, &[u8], &WriteEntry)) {
		for (group, suffix, entry) in self.entries() {
			visit(group, &suffix.to_suffix_bytes(), entry);
		}
	}

	fn groups_in_range(&self, lower: &Bound<GroupId>, upper: &Bound<GroupId>) -> GroupIds {
		self.partitions.range((*lower, *upper)).map(|(group, _)| *group).collect()
	}

	fn encoded_range_in(
		&self,
		group: GroupId,
		start: &Bound<Vec<u8>>,
		end: &Bound<Vec<u8>>,
		scan: Scan,
		limit: usize,
		tombstones: bool,
	) -> Vec<(GroupStateKey, WriteEntry)> {
		let bounds = (suffix_bound::<K>(start, 0x00), suffix_bound::<K>(end, 0xFF));
		let encode = |suffix: &K::Suffix, entry: &WriteEntry| {
			if entry.post.is_some() {
				entry.touch();
			}
			(OperatorStateKey::inner_encoded(group, K::ID, suffix.to_suffix_bytes()), entry.clone())
		};
		if tombstones {
			let Some(partition) = self.partitions.get(&group) else {
				return Vec::new();
			};
			return partition
				.merged_range(bounds, scan, limit)
				.into_iter()
				.map(|(suffix, entry)| encode(suffix, entry))
				.collect();
		}
		match scan {
			Scan::Forward => self
				.range(group, bounds)
				.take(limit)
				.map(|(suffix, entry)| encode(suffix, entry))
				.collect(),
			Scan::Backward => {
				let mut out: Vec<(GroupStateKey, WriteEntry)> = self
					.range(group, bounds)
					.rev()
					.take(limit)
					.map(|(suffix, entry)| encode(suffix, entry))
					.collect();
				out.reverse();
				out
			}
		}
	}

	fn as_any(&self) -> &dyn Any {
		self
	}

	fn as_any_mut(&mut self) -> &mut dyn Any {
		self
	}
}

fn suffix_bound<K: Keyspace>(bound: &Bound<Vec<u8>>, fill: u8) -> Bound<K::Suffix> {
	match bound {
		Bound::Unbounded => Bound::Unbounded,
		Bound::Included(bytes) => Bound::Included(padded::<K>(bytes, fill)),
		Bound::Excluded(bytes) => Bound::Excluded(padded::<K>(bytes, fill)),
	}
}

fn padded<K: Keyspace>(bytes: &[u8], fill: u8) -> K::Suffix {
	let columns = <K::Suffix as KeyLayout>::COLUMNS;
	let out = match KeyColumn::is_variable_layout(columns) {
		true => match fill {
			0x00 => pad_suffix(bytes, &<K::Suffix as BoundedKey>::low()),
			_ => pad_suffix(bytes, &<K::Suffix as KeyLayout>::high()),
		},
		false => {
			let mut out = bytes.to_vec();
			out.resize(columns_width(columns), fill);
			out
		}
	};
	K::Suffix::from_suffix_bytes(&out).expect("a padded suffix must decode as its own key type")
}
