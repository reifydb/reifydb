// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::store::SingleVersionRange;
use reifydb_model::{
	interface::catalog::{
		id::{
			buffer::{RingBufferId, SeriesId},
			object::{TableId, ViewId},
		},
		object::ObjectId,
	},
	key::{event_time_watermark::EventTimeWatermarkKey, output_watermark::OutputWatermarkKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::{
	error::TransactionError,
	single::SingleTransaction,
	watermark::{HydrateRule, WatermarkKey, WatermarkValue, map::WatermarkMap, store::*},
};
use reifydb_transaction_impl::single::testing_single_transaction;
use reifydb_value::error::ValueError;

const OBJECT: ObjectId = ObjectId::View(ViewId(42));

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp(u64);

impl WatermarkValue for Stamp {
	fn merge(current: Self, provisional: bool, next: Self) -> Option<Self> {
		(provisional || next.0 > current.0).then_some(next)
	}

	fn encode(&self) -> Vec<u8> {
		self.0.to_be_bytes().to_vec()
	}

	fn decode(bytes: &[u8]) -> Result<Self, ValueError> {
		let width: [u8; 8] = bytes.try_into().map_err(|_| TransactionError::WatermarkValueWidth {
			expected: 8,
			actual: bytes.len(),
		})?;
		Ok(Stamp(u64::from_be_bytes(width)))
	}
}

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn saved(single: &SingleTransaction) -> Vec<(ObjectId, Stamp)> {
	let mut read = hydrate::<OutputWatermarkKey, Stamp>(&system_ctx(), &single.read_store()).unwrap();
	read.sort_by_key(|(_, stamp)| stamp.0);
	read
}

fn objects_on_disk(single: &SingleTransaction) -> Vec<ObjectId> {
	// Reads the raw keys, otherwise a watermark that hydrate skips would look like one never saved.
	SingleVersionRange::range_batch(
		&single.read_store(),
		&system_ctx(),
		EventTimeWatermarkKey::range(),
		HYDRATE_BATCH,
	)
	.unwrap()
	.items
	.iter()
	.map(|row| EventTimeWatermarkKey::object(&row.key).unwrap())
	.collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Wide(u64);

impl WatermarkValue for Wide {
	fn merge(current: Self, _provisional: bool, next: Self) -> Option<Self> {
		(next.0 > current.0).then_some(next)
	}

	fn encode(&self) -> Vec<u8> {
		// Twice the width Stamp reads, so a hydrate as Stamp meets a value it must refuse.
		[self.0.to_be_bytes(), self.0.to_be_bytes()].concat()
	}

	fn decode(_bytes: &[u8]) -> Result<Self, ValueError> {
		unreachable!("only ever written, never read back")
	}
}

#[test]
fn a_persisted_watermark_scans_back_out_of_a_real_store() {
	let single = testing_single_transaction();
	let written = vec![(OBJECT, Stamp(9_000)), (ObjectId::table(TableId::persistent(7)), Stamp(4_000))];

	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &written).unwrap();

	assert_eq!(
		saved(&single),
		vec![(ObjectId::table(TableId::persistent(7)), Stamp(4_000)), (OBJECT, Stamp(9_000))]
	);
}

#[test]
fn a_rewritten_watermark_replaces_its_predecessor_rather_than_accumulating() {
	let single = testing_single_transaction();

	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &[(OBJECT, Stamp(4_000))]).unwrap();
	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &[(OBJECT, Stamp(9_000))]).unwrap();

	assert_eq!(saved(&single), vec![(OBJECT, Stamp(9_000))], "the object must hold exactly one row");
}

#[test]
fn hydrating_an_empty_store_yields_nothing_rather_than_a_spurious_epoch_entry() {
	let single = testing_single_transaction();

	assert!(saved(&single).is_empty());
}

#[test]
fn persisting_nothing_touches_no_transaction_at_all() {
	let single = testing_single_transaction();

	persist::<OutputWatermarkKey, Stamp>(&system_ctx(), &single, &[]).unwrap();

	assert!(saved(&single).is_empty());
}

#[test]
fn a_value_of_the_wrong_width_fails_the_hydrate_rather_than_being_skipped() {
	// A skipped row restarts its object with no watermark, which silently stalls a flow or a ttl floor.
	let single = testing_single_transaction();
	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &[(OBJECT, Wide(9))]).unwrap();

	let error = hydrate::<OutputWatermarkKey, Stamp>(&system_ctx(), &single.read_store()).unwrap_err();

	assert_eq!(error.0.code, "TXN_028");
}

#[test]
fn a_sweep_persists_every_advanced_watermark() {
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(9_000));
	map.advance(ObjectId::table(TableId::persistent(7)), Stamp(4_000));

	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert_eq!(
		saved(&single),
		vec![(ObjectId::table(TableId::persistent(7)), Stamp(4_000)), (OBJECT, Stamp(9_000))]
	);
}

#[test]
fn a_quiet_interval_opens_no_commit_at_all() {
	// A row overwritten behind the sweep's back must survive, proving the quiet sweep wrote nothing.
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(9_000));
	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &[(OBJECT, Stamp(1))]).unwrap();
	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert_eq!(saved(&single), vec![(OBJECT, Stamp(1))], "the second sweep rewrote a row nothing had advanced");
}

#[test]
fn an_advance_racing_the_persist_is_swept_on_the_next_pass() {
	// Marking the older generation persisted must not swallow an advance that landed after the read.
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(4_000));

	let (generation, entries, _) = map.unpersisted().unwrap();
	map.advance(OBJECT, Stamp(9_000));
	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &entries).unwrap();
	map.mark_persisted(generation, &[]);

	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert_eq!(saved(&single), vec![(OBJECT, Stamp(9_000))]);
}

#[test]
fn a_hydrated_watermark_is_never_swept_back_to_the_store_it_came_from() {
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	map.hydrate(vec![(OBJECT, Stamp(9_000))], HydrateRule::Provisional);

	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert!(saved(&single).is_empty());
}

#[test]
fn a_sweep_persists_a_readvance_that_lands_after_the_previous_one() {
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(4_000));
	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	map.advance(OBJECT, Stamp(9_000));
	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert_eq!(saved(&single), vec![(OBJECT, Stamp(9_000))]);
}

#[test]
fn an_output_watermark_row_never_hydrates_as_an_event_time_watermark() {
	// The lifecycle hydrates its own range only, so a flow row read there would cut rows by a view's progress.
	let single = testing_single_transaction();
	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &[(OBJECT, Stamp(9_000))]).unwrap();

	let event = hydrate::<EventTimeWatermarkKey, Stamp>(&system_ctx(), &single.read_store()).unwrap();

	assert!(event.is_empty());
	assert_eq!(saved(&single), vec![(OBJECT, Stamp(9_000))]);
}

#[test]
fn a_watermark_removed_while_a_sweep_is_in_flight_is_deleted_by_the_next_one() {
	// A save that read the entries before the remove writes the key back, so the next sweep must still delete it.
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(4_000));
	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	map.advance(OBJECT, Stamp(9_000));
	let (generation, entries, removed) = map.unpersisted().unwrap();
	map.remove(OBJECT);
	persist::<OutputWatermarkKey, _>(&system_ctx(), &single, &entries).unwrap();
	map.mark_persisted(generation, &removed);

	sweep::<OutputWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert!(saved(&single).is_empty(), "the removed watermark came back: {:?}", saved(&single));
	assert_eq!(map.get(OBJECT), None);
}

#[test]
fn a_sweep_never_saves_the_watermark_of_a_volatile_object() {
	// A saved watermark outlives the rows of a volatile object, and a restart then expires new rows against it.
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	let persistent = ObjectId::table(TableId::persistent(7));
	map.advance(ObjectId::Table(TableId::volatile(1)), Stamp(9_000));
	map.advance(ObjectId::Series(SeriesId::volatile(2)), Stamp(9_000));
	map.advance(ObjectId::RingBuffer(RingBufferId::volatile(3)), Stamp(9_000));
	map.advance(persistent, Stamp(9_000));

	sweep::<EventTimeWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert_eq!(objects_on_disk(&single), vec![persistent]);
}

#[test]
fn a_dropped_volatile_object_takes_a_watermark_an_older_version_saved_with_it() {
	// A sweep that skips volatile objects on removal too would leave the dead id on disk forever.
	let single = testing_single_transaction();
	let map = WatermarkMap::<Stamp>::default();
	let volatile = ObjectId::Table(TableId::volatile(1));
	persist::<EventTimeWatermarkKey, _>(&system_ctx(), &single, &[(volatile, Stamp(9_000))]).unwrap();
	assert_eq!(objects_on_disk(&single), vec![volatile], "precondition: the older version saved it");

	map.remove(volatile);
	sweep::<EventTimeWatermarkKey, _>(&system_ctx(), &single, &map).unwrap();

	assert!(objects_on_disk(&single).is_empty());
}
