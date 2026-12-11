// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::interface::catalog::{id::object::TableId, storage::StorageId};
use reifydb_value::error::ValueError;

use super::{ROW_BLOCK, RowSequenceBlocks, RowSequenceStorage};

#[derive(Default)]
struct Recorded {
	stored: BTreeMap<StorageId, u64>,
	durable: BTreeMap<StorageId, u64>,
	loads: usize,
	durable_writes: usize,
}

impl RowSequenceStorage for Recorded {
	fn load(&mut self, storage: StorageId) -> Result<Option<u64>, ValueError> {
		self.loads += 1;
		Ok(self.stored.get(&storage).copied())
	}

	fn persist_durable(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		self.durable_writes += 1;
		self.stored.insert(storage, value);
		self.durable.insert(storage, value);
		Ok(())
	}

	fn persist(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		self.stored.insert(storage, value);
		Ok(())
	}

	fn remove(&mut self, storage: StorageId) -> Result<(), ValueError> {
		self.stored.remove(&storage);
		self.durable.remove(&storage);
		Ok(())
	}
}

fn table(id: u64) -> StorageId {
	StorageId::Table(TableId(id))
}

#[test]
fn a_fresh_object_starts_at_one_and_stays_contiguous() {
	let blocks = RowSequenceBlocks::new();
	let mut store = Recorded::default();
	assert_eq!(blocks.reserve(&mut store, table(1), 3).unwrap(), 1);
	assert_eq!(blocks.reserve(&mut store, table(1), 2).unwrap(), 4);
	assert_eq!(blocks.reserve(&mut store, table(2), 1).unwrap(), 1);
}

#[test]
fn every_handed_out_number_is_covered_by_a_durable_end() {
	let blocks = RowSequenceBlocks::new();
	let mut store = Recorded::default();
	let mut last = 0;
	for count in [1, 7, ROW_BLOCK, 3, ROW_BLOCK * 2 + 5, 1] {
		let first = blocks.reserve(&mut store, table(1), count).unwrap();
		assert_eq!(first, last + 1);
		last = first + count - 1;
		assert!(store.durable[&table(1)] >= last, "number {last} above durable end {:?}", store.durable);
	}
}

#[test]
fn reservations_inside_a_block_write_nothing() {
	let blocks = RowSequenceBlocks::new();
	let mut store = Recorded::default();
	for _ in 0..1_000 {
		blocks.reserve(&mut store, table(1), 10).unwrap();
	}
	assert_eq!(store.durable_writes, 1);
	assert_eq!(store.loads, 1);
}

#[test]
fn a_restart_resumes_after_the_persisted_value() {
	let mut store = Recorded::default();
	store.stored.insert(table(1), 41);
	let blocks = RowSequenceBlocks::new();
	assert_eq!(blocks.reserve(&mut store, table(1), 1).unwrap(), 42);
}

#[test]
fn write_back_persists_the_exact_next_and_seals_the_block() {
	let blocks = RowSequenceBlocks::new();
	let mut store = Recorded::default();
	blocks.reserve(&mut store, table(1), 5).unwrap();
	blocks.write_back(&mut store).unwrap();
	assert_eq!(store.stored[&table(1)], 5);

	let writes = store.durable_writes;
	assert_eq!(blocks.reserve(&mut store, table(1), 1).unwrap(), 6);
	assert_eq!(store.durable_writes, writes + 1);
	assert!(store.durable[&table(1)] >= 6);

	let reopened = RowSequenceBlocks::new();
	blocks.write_back(&mut store).unwrap();
	assert_eq!(reopened.reserve(&mut store, table(1), 1).unwrap(), 7);
}

#[test]
fn a_reservation_past_u64_max_errors_instead_of_wrapping() {
	let mut store = Recorded::default();
	store.stored.insert(table(1), u64::MAX - 2);
	let blocks = RowSequenceBlocks::new();
	assert!(blocks.reserve(&mut store, table(1), 3).is_err());
	assert_eq!(blocks.reserve(&mut store, table(1), 2).unwrap(), u64::MAX - 1);
	assert!(blocks.reserve(&mut store, table(1), 1).is_err());
}

#[test]
fn forget_drops_memory_and_the_stored_value() {
	let blocks = RowSequenceBlocks::new();
	let mut store = Recorded::default();
	blocks.reserve(&mut store, table(1), 5).unwrap();
	blocks.forget(Some(&mut store), table(1)).unwrap();
	assert!(store.stored.is_empty());
	assert!(blocks.snapshot().is_empty());

	blocks.reserve(&mut store, table(2), 1).unwrap();
	blocks.forget::<Recorded>(None, table(2)).unwrap();
	assert!(blocks.snapshot().is_empty());
	assert!(store.stored.contains_key(&table(2)));
}

#[test]
fn zero_count_reports_the_next_number_and_changes_nothing() {
	let blocks = RowSequenceBlocks::new();
	let mut store = Recorded::default();
	assert_eq!(blocks.reserve(&mut store, table(1), 0).unwrap(), 1);
	assert_eq!(store.durable_writes, 0);
	assert_eq!(blocks.reserve(&mut store, table(1), 1).unwrap(), 1);
}
