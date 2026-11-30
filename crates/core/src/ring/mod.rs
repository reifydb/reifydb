// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use indexmap::{IndexMap, IndexSet};
use reifydb_codec::row::{bytes::EncodedBytes, ringbuffer::EncodedRingBufferRow};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{interface::catalog::ringbuffer::RingBufferMetadata, return_internal_error};

const ROW_PAGE: usize = 64;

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

struct Tracked {
	loaded: Option<RingBufferMetadata>,
	current: Option<RingBufferMetadata>,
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
			.copied()
			.filter(|partition| !self.tracked.contains_key(partition))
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
		self.preload(store, &[partition])?;
		Ok(self.tracked[&partition].current)
	}

	fn set(&mut self, partition: Option<Partition>, metadata: RingBufferMetadata) {
		self.tracked.get_mut(&partition).expect("metadata is loaded before it is changed").current =
			Some(metadata);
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
		let partitions: Vec<Option<Partition>> = requests.iter().map(|(partition, _)| *partition).collect();
		assert!(
			distinct(&partitions),
			"one placement call must name each partition once, or a later request would evict a row the earlier one already evicted"
		);
		self.preload(store, &partitions)?;
		requests.iter().map(|(partition, rows)| self.place_partition(store, *partition, rows)).collect()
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
		let mut metadata = match self.metadata(store, partition)? {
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
			self.oldest_live(store, partition, &metadata, head_cursor(&metadata), evictions)?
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
		self.set(partition, metadata);
		Ok(placements)
	}

	pub fn remove(
		&mut self,
		store: &mut impl RingStore,
		requests: &[(Option<Partition>, Vec<RowNumber>)],
	) -> Result<Vec<Vec<Option<EncodedBytes>>>, ValueError> {
		let partitions: Vec<Option<Partition>> = requests.iter().map(|(partition, _)| *partition).collect();
		assert!(
			distinct(&partitions),
			"one removal call must name each partition once, or a row would be read and released twice"
		);
		self.preload(store, &partitions)?;
		let held: Vec<(Option<Partition>, RowNumber)> = requests
			.iter()
			.filter(|(partition, _)| self.tracked[partition].current.is_some())
			.flat_map(|(partition, rows)| rows.iter().map(move |&row| (*partition, row)))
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
			self.set(*partition, metadata);
			removals.push(removed);
		}
		Ok(removals)
	}

	pub fn expire(
		&mut self,
		store: &mut impl RingStore,
		partition: Option<Partition>,
		cutoff: DateTime,
		batch: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let Some(mut metadata) = self.metadata(store, partition)?.filter(|metadata| !metadata.is_empty())
		else {
			return Ok(Vec::new());
		};
		let window = batch.max(1);
		let mut expired: Vec<(RowNumber, EncodedBytes)> = Vec::new();
		let mut after = head_cursor(&metadata);
		'walk: loop {
			let rows = self.oldest_live(store, partition, &metadata, after, window)?;
			let exhausted = rows.len() < window;
			for (row, bytes) in rows {
				if !EncodedRingBufferRow::view(&bytes).time().is_some_and(|time| time < cutoff) {
					break 'walk;
				}
				after = Some(row);
				expired.push((row, bytes));
			}
			if exhausted {
				break;
			}
		}
		if let Some(&(newest_expired, _)) = expired.last() {
			metadata.head = newest_expired.0 + 1;
		}
		metadata.count -= expired.len() as u64;
		self.set(partition, metadata);
		Ok(expired)
	}

	pub fn writes(&self) -> Vec<MetadataWrite> {
		let mut writes = Vec::new();
		for (&partition, tracked) in &self.tracked {
			let Some(current) = tracked.current.filter(|current| tracked.loaded != Some(*current)) else {
				continue;
			};
			let dropped = partition.is_some() && current.is_empty();
			match (dropped, tracked.loaded) {
				(true, None) => {}
				(true, Some(_)) => writes.push(MetadataWrite::Remove(partition)),
				(false, _) => writes.push(MetadataWrite::Save(partition, current)),
			}
		}
		writes
	}
}

pub fn oldest(
	store: &mut impl RingRead,
	partitions: &[Option<Partition>],
) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
	let metadata = store.metadata(partitions)?;
	let mut oldest = Vec::with_capacity(partitions.len());
	for (&partition, metadata) in partitions.iter().zip(metadata) {
		oldest.push(match metadata {
			Some(metadata) => store.oldest(partition, head_cursor(&metadata), 1)?.pop(),
			None => None,
		});
	}
	Ok(oldest)
}

pub fn oldest_first(store: &mut impl RingRead, partition: Option<Partition>) -> Result<Vec<RowNumber>, ValueError> {
	let Some(metadata) = store.metadata(&[partition])?.pop().flatten() else {
		return Ok(Vec::new());
	};
	let mut rows = Vec::new();
	let mut after = head_cursor(&metadata);
	loop {
		let page = store.oldest(partition, after, ROW_PAGE)?;
		let exhausted = page.len() < ROW_PAGE;
		after = page.last().map(|&(row, _)| row).or(after);
		rows.extend(page.into_iter().map(|(row, _)| row));
		if exhausted {
			return Ok(rows);
		}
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
