// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::Cell, thread::scope};

use reifydb_core::interface::catalog::series::SeriesPartitionMetadata;
use reifydb_test_harness::{assert::column_values, engine::TestEngine};
use reifydb_transaction::error::TransactionError;
use reifydb_value::params;

use super::*;

fn stored_metadata(engine: &StandardEngine) -> SeriesPartitionMetadata {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let mut tx = Transaction::Command(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").unwrap().unwrap();
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), "s").unwrap().unwrap();
	let metadata = catalog
		.find_series_metadata(&mut tx, series.id, &[Partition::default()])
		.unwrap()
		.pop()
		.flatten()
		.unwrap();
	txn.rollback().unwrap();
	metadata
}

fn race_unchecked_bulks(mark: impl Fn(&SeriesMaterializationActor, &StandardEngine, &Series)) {
	let test = TestEngine::new();
	test.admin("CREATE NAMESPACE test");
	test.admin("CREATE SERIES test::s { k: int64, v: int32 } WITH { key: k }");
	test.command("INSERT test::s [{ k: 0, v: 0 }]");
	let engine = test.inner().clone();
	let store = ColumnStore::memory().unwrap();
	let compressor = Compressor::new(store.session().clone());
	let actor = SeriesMaterializationActor::new(
		engine.clone(),
		store,
		compressor,
		BlockEncodings::empty(),
		Duration::from_milliseconds(50).unwrap(),
		1_000,
		Duration::from_milliseconds(0).unwrap(),
		1,
		Duration::from_seconds(60).unwrap(),
	);
	let series = {
		let catalog = engine.catalog();
		let mut txn = engine.begin_command(IdentityId::system()).unwrap();
		let mut tx = Transaction::Command(&mut txn);
		let namespace = catalog.find_namespace_by_name(&mut tx, "test").unwrap().unwrap();
		let series = catalog.find_series_by_name(&mut tx, namespace.id(), "s").unwrap().unwrap();
		txn.rollback().unwrap();
		series
	};

	scope(|scope| {
		let bulk = scope.spawn(|| {
			for k in 1..=20_000i64 {
				let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
				builder.series("test::s").rows([params! { k: k, v: 1 }]).done();
				builder.execute().expect("the unchecked bulk commits");
			}
		});
		while !bulk.is_finished() {
			mark(&actor, &engine, &series);
		}
		bulk.join().expect("the bulk writer never fails");
	});

	let counted = test.query("FROM test::s | aggregate { n: math::count(k) }");
	let stored = match column_values(&counted[0], "n").as_slice() {
		[Value::Int64(n)] => *n as u64,
		other => panic!("the count must be one int64, got {other:?}"),
	};
	let metadata = stored_metadata(&engine);
	assert_eq!(metadata.row_count, stored, "row_count must count every committed row");
	assert_eq!(metadata.sequence_counter, stored, "the counter must never rewind below the rows it numbered");
}

#[test]
fn a_dirty_mark_reset_never_rewinds_what_an_unchecked_bulk_committed() {
	race_unchecked_bulks(|actor, _, series| {
		actor.reset_dirty_mark(series, Partition::default()).expect("the reset commits");
	});
}

#[test]
fn a_dirty_mark_clear_never_rewinds_what_an_unchecked_bulk_committed() {
	let cleared = Cell::new(0u64);
	race_unchecked_bulks(|actor, engine, series| {
		let observed = stored_metadata(engine);
		actor.clear_dirty_mark(series, Partition::default(), &observed).expect("the clear commits");
		let after = stored_metadata(engine);
		if observed.dirty_from_key < observed.dirty_to_key
			&& after.dirty_from_key == u64::MAX
			&& after.dirty_to_key == 0
		{
			cleared.set(cleared.get() + 1);
		}
	});
	assert!(cleared.get() > 0, "no clear wrote during the race, so nothing was tested");
}

#[test]
fn a_conflicting_seal_is_skipped_until_the_next_tick() {
	assert!(skip_on_conflict(Err(TransactionError::Conflict.into())).is_ok());
}

#[test]
fn any_other_seal_error_still_reaches_the_panic() {
	let err = skip_on_conflict(Err(TransactionError::RolledBack.into())).unwrap_err();
	assert_eq!(err.code, "TXN_002");
}

fn scanned() -> SeriesPartitionMetadata {
	SeriesPartitionMetadata {
		row_count: 35,
		oldest_key: 4,
		newest_key: 88,
		dirty_from_key: 4,
		dirty_to_key: 89,
		..SeriesPartitionMetadata::new()
	}
}

#[test]
fn a_delete_inside_the_dirty_range_after_the_scan_keeps_the_dirty_mark() {
	let mut current = scanned();
	current.row_count -= 1;
	assert!(!unchanged_since_scan(&current, &scanned()));
}

#[test]
fn a_partition_untouched_since_the_scan_clears_its_dirty_mark() {
	assert!(unchanged_since_scan(&scanned(), &scanned()));
}
