// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	sync::{Arc, Mutex, mpsc::channel},
	thread::{sleep, spawn},
	time::Duration,
};

use reifydb_model::interface::catalog::{id::object::TableId, storage::StorageId};
use reifydb_transaction_api::error::TransactionError;
use reifydb_value::error::ValueError;

use super::{ROW_BLOCK, Refill, RowSequenceBlocks, RowSequenceStorage};

const PAST_HALF: u64 = ROW_BLOCK / 2 + 1;
const SETTLE: Duration = Duration::from_millis(100);
const ANSWER: Duration = Duration::from_secs(5);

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
	StorageId::Table(TableId::persistent(id))
}

#[derive(Default)]
struct Ledger {
	stored: BTreeMap<StorageId, u64>,
	durable: BTreeMap<StorageId, u64>,
	inline_durable_writes: usize,
	refills: BTreeMap<StorageId, usize>,
}

#[derive(Clone, Default)]
struct Refilling {
	ledger: Arc<Mutex<Ledger>>,
	gate: Arc<Mutex<()>>,
}

impl Refilling {
	fn stored(&self, storage: StorageId) -> Option<u64> {
		self.ledger.lock().unwrap().stored.get(&storage).copied()
	}

	fn durable(&self, storage: StorageId) -> u64 {
		self.ledger.lock().unwrap().durable[&storage]
	}

	fn inline_durable_writes(&self) -> usize {
		self.ledger.lock().unwrap().inline_durable_writes
	}

	fn refills(&self, storage: StorageId) -> usize {
		self.ledger.lock().unwrap().refills.get(&storage).copied().unwrap_or(0)
	}
}

impl RowSequenceStorage for Refilling {
	fn load(&mut self, storage: StorageId) -> Result<Option<u64>, ValueError> {
		Ok(self.ledger.lock().unwrap().stored.get(&storage).copied())
	}

	fn persist_durable(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		let mut ledger = self.ledger.lock().unwrap();
		ledger.inline_durable_writes += 1;
		ledger.stored.insert(storage, value);
		ledger.durable.insert(storage, value);
		Ok(())
	}

	fn persist(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError> {
		self.ledger.lock().unwrap().stored.insert(storage, value);
		Ok(())
	}

	fn remove(&mut self, storage: StorageId) -> Result<(), ValueError> {
		let mut ledger = self.ledger.lock().unwrap();
		ledger.stored.remove(&storage);
		ledger.durable.remove(&storage);
		Ok(())
	}

	fn refiller(&mut self) -> Option<Refill> {
		let ledger = self.ledger.clone();
		let gate = self.gate.clone();
		Some(Box::new(move |storage, value| {
			let _open = gate.lock().unwrap();
			let mut ledger = ledger.lock().unwrap();
			*ledger.refills.entry(storage).or_default() += 1;
			ledger.stored.insert(storage, value);
			ledger.durable.insert(storage, value);
			Ok(())
		}))
	}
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

#[test]
fn crossing_half_a_block_persists_the_next_block_off_the_reserving_thread() {
	// Without the refill ahead the reservation that crosses the block end pays the durable write itself.
	let blocks = RowSequenceBlocks::new();
	let mut store = Refilling::default();
	assert_eq!(blocks.reserve(&mut store, table(1), 1).unwrap(), 1);
	assert_eq!(blocks.reserve(&mut store, table(1), PAST_HALF).unwrap(), 2);
	let first = blocks.reserve(&mut store, table(1), ROW_BLOCK - 1).unwrap();
	assert_eq!(first, PAST_HALF + 2, "numbers must stay contiguous across the refilled block end");
	assert_eq!(store.inline_durable_writes(), 1, "only the first reservation may write durably on the caller");
	assert_eq!(store.refills(table(1)), 1);
	assert!(store.durable(table(1)) >= first + ROW_BLOCK - 2);
}

#[test]
fn no_refill_starts_while_half_the_block_is_still_free() {
	// Without the half block threshold every reservation would start a durable write.
	let blocks = RowSequenceBlocks::new();
	let mut store = Refilling::default();
	blocks.reserve(&mut store, table(1), 1).unwrap();
	blocks.reserve(&mut store, table(1), ROW_BLOCK / 2).unwrap();
	blocks.reserve(&mut store, table(2), 1).unwrap();
	blocks.reserve(&mut store, table(2), ROW_BLOCK / 2 + 1).unwrap();
	blocks.write_back(&mut store).unwrap();
	assert_eq!(store.refills(table(1)), 0, "exactly half a block free must not refill yet");
	assert_eq!(store.refills(table(2)), 1, "one number past half must refill");
}

#[test]
fn only_one_refill_runs_at_a_time_however_many_reservations_follow() {
	// Without the in flight mark each reservation past half would start another durable write.
	let blocks = RowSequenceBlocks::new();
	let mut store = Refilling::default();
	let gate = store.gate.clone();
	let closed = gate.lock().unwrap();
	blocks.reserve(&mut store, table(1), 1).unwrap();
	blocks.reserve(&mut store, table(1), PAST_HALF).unwrap();
	for _ in 0..100 {
		blocks.reserve(&mut store, table(1), 1).unwrap();
	}
	drop(closed);
	blocks.write_back(&mut store).unwrap();
	assert_eq!(store.refills(table(1)), 1);
}

#[test]
fn a_reservation_past_the_block_end_waits_for_the_refill_in_flight() {
	// Without the wait the reservation would write its own block end while the refill writes another.
	let blocks = Arc::new(RowSequenceBlocks::new());
	let mut store = Refilling::default();
	let gate = store.gate.clone();
	let closed = gate.lock().unwrap();
	blocks.reserve(&mut store, table(1), 1).unwrap();
	blocks.reserve(&mut store, table(1), PAST_HALF).unwrap();
	let reserving = spawn({
		let blocks = blocks.clone();
		let mut store = store.clone();
		move || blocks.reserve(&mut store, table(1), ROW_BLOCK).unwrap()
	});
	sleep(SETTLE);
	assert!(!reserving.is_finished(), "a reservation past the durable end must not return before the refill");
	assert_eq!(store.inline_durable_writes(), 1);
	drop(closed);
	let first = reserving.join().unwrap();
	assert_eq!(first, PAST_HALF + 2);
	assert_eq!(store.inline_durable_writes(), 1);
	assert!(store.durable(table(1)) >= first + ROW_BLOCK - 1);
}

#[test]
fn a_reservation_inside_the_block_never_waits_for_the_refill() {
	// Without this the insert path would stall on the durable write the refill was meant to take off it.
	let blocks = RowSequenceBlocks::new();
	let mut store = Refilling::default();
	let gate = store.gate.clone();
	let closed = gate.lock().unwrap();
	blocks.reserve(&mut store, table(1), 1).unwrap();
	blocks.reserve(&mut store, table(1), PAST_HALF).unwrap();
	assert_eq!(blocks.reserve(&mut store, table(1), 10).unwrap(), PAST_HALF + 2);
	assert_eq!(store.refills(table(1)), 0, "precondition: the refill is still held");
	drop(closed);
}

#[test]
fn every_handed_out_number_is_covered_by_a_durable_end_while_refills_run() {
	// Without raising the block end only after the durable write a crash could hand a number out twice.
	let blocks = RowSequenceBlocks::new();
	let mut store = Refilling::default();
	let mut last = 0;
	for round in 0..400u64 {
		let count = 1 + (round * 7_919) % (ROW_BLOCK / 3);
		let first = blocks.reserve(&mut store, table(1), count).unwrap();
		assert_eq!(first, last + 1);
		last = first + count - 1;
		let durable = store.durable(table(1));
		assert!(durable >= last, "number {last} above durable end {durable}");
	}
	assert!(store.refills(table(1)) > 0, "precondition: the run must cross refills");
}

#[test]
fn write_back_waits_for_the_refill_and_then_stores_the_exact_next() {
	// Without the wait the refill lands after the write back and the restart skips a whole block.
	let blocks = Arc::new(RowSequenceBlocks::new());
	let mut store = Refilling::default();
	let gate = store.gate.clone();
	let closed = gate.lock().unwrap();
	blocks.reserve(&mut store, table(1), 1).unwrap();
	blocks.reserve(&mut store, table(1), PAST_HALF).unwrap();
	let writing = spawn({
		let blocks = blocks.clone();
		let mut store = store.clone();
		move || blocks.write_back(&mut store).unwrap()
	});
	sleep(SETTLE);
	assert!(!writing.is_finished(), "write back must not seal a block whose refill is in flight");
	drop(closed);
	writing.join().unwrap();
	assert_eq!(store.stored(table(1)), Some(PAST_HALF + 1));
	let reopened = RowSequenceBlocks::new();
	assert_eq!(reopened.reserve(&mut store, table(1), 1).unwrap(), PAST_HALF + 2);
}

#[test]
fn forget_waits_for_the_refill_so_the_stored_value_stays_removed() {
	// Without the wait the refill writes the sequence key back after the object is dropped.
	let blocks = Arc::new(RowSequenceBlocks::new());
	let mut store = Refilling::default();
	let gate = store.gate.clone();
	let closed = gate.lock().unwrap();
	blocks.reserve(&mut store, table(1), 1).unwrap();
	blocks.reserve(&mut store, table(1), PAST_HALF).unwrap();
	let forgetting = spawn({
		let blocks = blocks.clone();
		let mut store = store.clone();
		move || blocks.forget(Some(&mut store), table(1)).unwrap()
	});
	sleep(SETTLE);
	assert!(!forgetting.is_finished(), "forget must not remove a sequence whose refill is in flight");
	drop(closed);
	forgetting.join().unwrap();
	assert_eq!(store.stored(table(1)), None);
	assert!(blocks.snapshot().is_empty());
}

#[derive(Clone, Default)]
struct Stopped {
	refusing: Arc<Mutex<bool>>,
}

impl Stopped {
	fn answer(&self) -> Result<(), ValueError> {
		match *self.refusing.lock().unwrap() {
			true => Err(TransactionError::ShuttingDown.into()),
			false => Ok(()),
		}
	}
}

impl RowSequenceStorage for Stopped {
	fn load(&mut self, _storage: StorageId) -> Result<Option<u64>, ValueError> {
		Ok(None)
	}

	fn persist_durable(&mut self, _storage: StorageId, _value: u64) -> Result<(), ValueError> {
		self.answer()
	}

	fn persist(&mut self, _storage: StorageId, _value: u64) -> Result<(), ValueError> {
		self.answer()
	}

	fn remove(&mut self, _storage: StorageId) -> Result<(), ValueError> {
		self.answer()
	}

	fn refiller(&mut self) -> Option<Refill> {
		let store = self.clone();
		Some(Box::new(move |_, _| store.answer()))
	}
}

#[test]
fn a_refill_refused_by_a_stop_hands_out_no_number_of_its_block_and_leaves_nobody_waiting() {
	// A refused refill must never count as stored, and must free its waiters, otherwise a late writer hangs.
	let blocks = Arc::new(RowSequenceBlocks::new());
	let mut store = Stopped::default();
	blocks.reserve(&mut store, table(1), 1).unwrap();
	*store.refusing.lock().unwrap() = true;
	blocks.reserve(&mut store, table(1), PAST_HALF).unwrap();
	let (answered, answer) = channel();
	spawn({
		let blocks = blocks.clone();
		move || answered.send(blocks.reserve(&mut store, table(1), ROW_BLOCK)).unwrap()
	});

	let refused = answer
		.recv_timeout(ANSWER)
		.expect("a writer waits forever for the refused refill")
		.expect_err("a number past the stored end was handed out");

	assert!(TransactionError::is_shutting_down(&refused), "expected TXN_014, got {refused:?}");
}
