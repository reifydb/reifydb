// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use indexmap::{IndexMap, IndexSet};
use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::{interface::catalog::ringbuffer::RingBufferMetadata, return_internal_error};

pub trait RingRead {
	fn metadata(&mut self, partitions: &[Option<Partition>])
	-> Result<Vec<Option<RingBufferMetadata>>, ValueError>;

	fn rows(&mut self, rows: &[(Option<Partition>, RowNumber)]) -> Result<Vec<Option<EncodedBytes>>, ValueError>;

	fn oldest(
		&mut self,
		partition: Option<Partition>,
		after: Option<RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError>;
}

pub trait RingStore: RingRead {
	fn reserve(&mut self, count: u64) -> Result<u64, ValueError>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct Evicted {
	pub row: RowNumber,
	pub bytes: EncodedBytes,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Placement {
	pub row: RowNumber,
	pub evicted: Option<Evicted>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataWrite {
	Save(Option<Partition>, RingBufferMetadata),
	Remove(Option<Partition>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingChange {
	pub seen: RingBufferMetadata,
	pub written: RingBufferMetadata,
	pub peak: u64,
	pub lowest_added: Option<RowNumber>,
	pub pushed_out: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingMerged {
	Save(RingBufferMetadata),
	Remove,
	Conflict,
}

impl RingChange {
	pub fn apply(&self, capacity: u64, partitioned: bool, newest: Option<RingBufferMetadata>) -> RingMerged {
		let newest = match newest {
			Some(newest) => newest,
			None if partitioned => RingBufferMetadata {
				count: 0,
				head: self.lowest_added.map_or(self.written.head, |row| row.0),
			},
			None => return RingMerged::Conflict,
		};
		if self.pushed_out && newest.count != self.seen.count {
			return RingMerged::Conflict;
		}
		if newest.count + self.peak > capacity {
			return RingMerged::Conflict;
		}
		let Some(count) = (newest.count + self.written.count).checked_sub(self.seen.count) else {
			return RingMerged::Conflict;
		};
		if partitioned && (count == 0 || self.written.is_empty()) {
			return match count == 0 && self.written.is_empty() {
				true => RingMerged::Remove,
				false => RingMerged::Conflict,
			};
		}
		RingMerged::Save(RingBufferMetadata {
			count,
			head: self.merged_head(capacity, newest.head),
		})
	}

	fn merged_head(&self, capacity: u64, newest: u64) -> u64 {
		let Some(lowest) = self.lowest_added else {
			return newest;
		};
		if capacity == 1 && !self.written.is_empty() {
			return self.written.head;
		}
		match self.pushed_out {
			true => newest.max(self.written.head).min(lowest.0),
			false => newest.min(lowest.0),
		}
	}
}

struct Tracked {
	loaded: Option<RingBufferMetadata>,
	current: Option<RingBufferMetadata>,
	most: u64,
	lowest_added: Option<RowNumber>,
	pushed_out: bool,
}

pub struct Ring {
	capacity: u64,
	tracked: IndexMap<Option<Partition>, Tracked>,
}

impl Ring {
	pub fn new(capacity: u64) -> Self {
		assert!(capacity > 0, "a ring buffer must hold at least one row");
		Self {
			capacity,
			tracked: IndexMap::new(),
		}
	}

	pub fn preload(
		&mut self,
		store: &mut impl RingStore,
		partitions: &[Option<Partition>],
	) -> Result<(), ValueError> {
		let missing: Vec<Option<Partition>> = partitions
			.iter()
			.filter(|partition| !self.tracked.contains_key(*partition))
			.cloned()
			.collect::<IndexSet<_>>()
			.into_iter()
			.collect();
		if missing.is_empty() {
			return Ok(());
		}
		let loaded = store.metadata(&missing)?;
		for (partition, loaded) in missing.into_iter().zip(loaded) {
			self.tracked.insert(
				partition,
				Tracked {
					loaded,
					current: loaded,
					most: 0,
					lowest_added: None,
					pushed_out: false,
				},
			);
		}
		Ok(())
	}

	pub fn metadata(
		&mut self,
		store: &mut impl RingStore,
		partition: Option<Partition>,
	) -> Result<Option<RingBufferMetadata>, ValueError> {
		self.preload(store, &[partition.clone()])?;
		Ok(self.tracked[&partition].current)
	}

	fn set(&mut self, partition: &Option<Partition>, metadata: RingBufferMetadata) -> &mut Tracked {
		let tracked = self.tracked.get_mut(partition).expect("metadata is loaded before it is changed");
		tracked.current = Some(metadata);
		tracked.most = tracked.most.max(metadata.count);
		tracked
	}

	fn oldest_live(
		&self,
		store: &mut impl RingStore,
		partition: Option<Partition>,
		metadata: &RingBufferMetadata,
		after: Option<RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		if self.capacity > 1 {
			return store.oldest(partition, after, limit);
		}
		let head = RowNumber(metadata.head);
		if limit == 0 || after.is_some_and(|after| after.0 >= head.0) {
			return Ok(Vec::new());
		}
		Ok(store.rows(&[(partition, head)])?.pop().flatten().map(|bytes| (head, bytes)).into_iter().collect())
	}

	pub fn place(
		&mut self,
		store: &mut impl RingStore,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Placement>>, ValueError> {
		let partitions: Vec<Option<Partition>> =
			requests.iter().map(|(partition, _)| partition.clone()).collect();
		assert!(
			distinct(&partitions),
			"one placement call must name each partition once, or a later request would evict a row the earlier one already evicted"
		);
		self.preload(store, &partitions)?;
		requests.iter().map(|(partition, rows)| self.place_partition(store, partition.clone(), rows)).collect()
	}

	fn place_partition(
		&mut self,
		store: &mut impl RingStore,
		partition: Option<Partition>,
		rows: &[RowNumber],
	) -> Result<Vec<Placement>, ValueError> {
		let count = rows.len();
		assert!(
			count as u64 <= self.capacity,
			"one placement call must not lap the ring, or it would evict a row it just placed"
		);
		if count == 0 {
			return Ok(Vec::new());
		}
		let first = rows[0].0;
		let mut metadata = match self.metadata(store, partition.clone())? {
			Some(metadata) => metadata,
			None => RingBufferMetadata {
				head: first,
				..RingBufferMetadata::default()
			},
		};
		let room = self.capacity - metadata.count;
		let evictions = (count as u64).saturating_sub(room) as usize;
		let victims = if evictions == 0 {
			Vec::new()
		} else {
			self.oldest_live(store, partition.clone(), &metadata, head_cursor(&metadata), evictions)?
		};
		if victims.len() != evictions {
			return_internal_error!(
				"Ring buffer partition {:?} must evict {} rows but holds only {} live rows. This indicates corrupt ring metadata.",
				partition,
				evictions,
				victims.len()
			)
		}
		if let Some(&(newest_victim, _)) = victims.last() {
			metadata.head = newest_victim.0 + 1;
		}
		if self.capacity == 1 {
			metadata.head = first;
		}
		let mut victims = victims.into_iter();
		let fresh = count - evictions;
		let mut placements = Vec::with_capacity(count);
		for (offset, &row) in rows.iter().enumerate() {
			let evicted = if offset < fresh {
				metadata.count += 1;
				None
			} else {
				let (victim, bytes) = victims.next().expect("victims cover every eviction");
				Some(Evicted {
					row: victim,
					bytes,
				})
			};
			placements.push(Placement {
				row,
				evicted,
			});
		}
		let tracked = self.set(&partition, metadata);
		let kept = tracked.lowest_added.map(|row| row.max(RowNumber(metadata.head)));
		tracked.lowest_added = kept.into_iter().chain(rows.iter().copied()).min();
		tracked.pushed_out |= evictions > 0;
		Ok(placements)
	}

	pub fn remove(
		&mut self,
		store: &mut impl RingStore,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Option<EncodedBytes>>>, ValueError> {
		let partitions: Vec<Option<Partition>> =
			requests.iter().map(|(partition, _)| partition.clone()).collect();
		assert!(
			distinct(&partitions),
			"one removal call must name each partition once, or a row would be read and released twice"
		);
		self.preload(store, &partitions)?;
		let held: Vec<(Option<Partition>, RowNumber)> = requests
			.iter()
			.filter(|(partition, _)| self.tracked[partition].current.is_some())
			.flat_map(|(partition, rows)| rows.iter().map(move |&row| (partition.clone(), row)))
			.collect();
		let mut stored = store.rows(&held)?.into_iter();
		let mut removals = Vec::with_capacity(requests.len());
		for (partition, rows) in requests {
			let Some(mut metadata) = self.tracked[partition].current else {
				removals.push(vec![None; rows.len()]);
				continue;
			};
			let removed: Vec<Option<EncodedBytes>> = stored.by_ref().take(rows.len()).collect();
			metadata.count -= removed.iter().flatten().count() as u64;
			self.set(partition, metadata);
			removals.push(removed);
		}
		Ok(removals)
	}

	pub fn changes(&self) -> Vec<(Option<Partition>, RingChange)> {
		let mut changes = Vec::new();
		for (partition, tracked) in &self.tracked {
			let Some(written) = tracked.current else {
				continue;
			};
			let untouched = tracked.lowest_added.is_none() && tracked.loaded == Some(written);
			let never_stored = partition.is_some() && tracked.loaded.is_none() && written.is_empty();
			if untouched || never_stored {
				continue;
			}
			let seen = tracked.loaded.unwrap_or_default();
			changes.push((
				partition.clone(),
				RingChange {
					seen,
					written,
					peak: tracked.most.saturating_sub(seen.count),
					lowest_added: tracked.lowest_added,
					pushed_out: tracked.pushed_out,
				},
			));
		}
		changes
	}

	pub fn writes(&self) -> Vec<MetadataWrite> {
		let mut writes = Vec::new();
		for (partition, tracked) in &self.tracked {
			let Some(current) = tracked.current.filter(|current| tracked.loaded != Some(*current)) else {
				continue;
			};
			let dropped = partition.is_some() && current.is_empty();
			match (dropped, tracked.loaded) {
				(true, None) => {}
				(true, Some(_)) => writes.push(MetadataWrite::Remove(partition.clone())),
				(false, _) => writes.push(MetadataWrite::Save(partition.clone(), current)),
			}
		}
		writes
	}
}

fn distinct(partitions: &[Option<Partition>]) -> bool {
	partitions.iter().collect::<IndexSet<_>>().len() == partitions.len()
}

fn head_cursor(metadata: &RingBufferMetadata) -> Option<RowNumber> {
	metadata.head.checked_sub(1).map(RowNumber)
}

#[cfg(test)]
mod tests;
