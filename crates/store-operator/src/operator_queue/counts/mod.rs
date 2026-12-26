// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use imbl::OrdMap;
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::state::row_ttl::block::Block;
use reifydb_value::value::partition::Partition;

const ID_BYTES: usize = 4;

const ID_MEMORY: usize = 2 * mem::size_of::<(u32, u32)>();

const OTHER_MEMORY: usize = 2 * mem::size_of::<(Partition, u32)>();

#[derive(Clone, Debug, Default)]
pub struct PartitionCounts {
	front: Vec<u8>,
	ids: OrdMap<u32, u32>,
	other: OrdMap<Partition, u32>,
}

impl PartitionCounts {
	pub fn replace(&mut self, old: Option<&EncodedPodRow>, new: Option<&EncodedPodRow>) {
		let mut old = old.map(Block::partitions_in).unwrap_or_default().into_iter().peekable();
		for (partition, added) in new.map(Block::partitions_in).unwrap_or_default() {
			while let Some((gone, rows)) = old.next_if(|(held, _)| *held < partition) {
				self.change(gone, 0, rows);
			}
			let removed = old.next_if(|(held, _)| *held == partition).map_or(0, |(_, rows)| rows);
			self.change(partition, added, removed);
		}
		for (gone, rows) in old {
			self.change(gone, 0, rows);
		}
	}

	pub fn rows(&self, partition: &Partition) -> u32 {
		match self.id_of(partition) {
			Some(id) => self.ids.get(&id),
			None => self.other.get(partition),
		}
		.copied()
		.unwrap_or(0)
	}

	pub fn len(&self) -> usize {
		self.ids.len() + self.other.len()
	}

	pub fn memory(&self) -> usize {
		self.ids.len() * ID_MEMORY + self.other.len() * OTHER_MEMORY
	}

	fn change(&mut self, partition: Partition, added: u32, removed: u32) {
		if added == removed {
			return;
		}
		if self.ids.is_empty()
			&& let Some(front) = partition.as_bytes().len().checked_sub(ID_BYTES)
			&& self.other.is_empty()
		{
			self.front = partition.as_bytes()[..front].to_vec();
		}
		let rows = (self.rows(&partition) + added)
			.checked_sub(removed)
			.unwrap_or_else(|| panic!("{partition:?} lost more rows than the row ttl queue held"));
		match (self.id_of(&partition), rows) {
			(Some(id), 0) => {
				self.ids.remove(&id);
			}
			(Some(id), rows) => {
				self.ids.insert(id, rows);
			}
			(None, 0) => {
				self.other.remove(&partition);
			}
			(None, rows) => {
				self.other.insert(partition, rows);
			}
		}
	}

	fn id_of(&self, partition: &Partition) -> Option<u32> {
		let id = partition.as_bytes().strip_prefix(self.front.as_slice())?;
		Some(u32::from_be_bytes(id.try_into().ok()?))
	}
}

#[cfg(test)]
mod tests;
