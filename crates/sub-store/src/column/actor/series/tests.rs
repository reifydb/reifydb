// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::Cell, thread::scope};

use reifydb_core::{interface::catalog::series::SeriesPartitionMetadata, partition::partition_of_exact_values};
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

fn partitioned_series() -> (TestEngine, SeriesMaterializationActor, Series) {
	let test = TestEngine::new();
	test.admin("CREATE NAMESPACE test");
	test.admin(
		"CREATE SERIES test::p { k: int64, region: utf8, v: int32 } WITH { key: k, partition: { by: { region } } }",
	);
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
		let series = catalog.find_series_by_name(&mut tx, namespace.id(), "p").unwrap().unwrap();
		txn.rollback().unwrap();
		series
	};
	(test, actor, series)
}

fn region(name: &str) -> Partition {
	partition_of_exact_values(&[Value::Utf8(name.to_string())]).unwrap()
}

fn region_registered(engine: &StandardEngine, series: &Series, name: &str) -> bool {
	let key = PartitionKey::new(ObjectId::Series(series.id), region(name));
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let registered = Transaction::Command(&mut txn).get(&[key.into()]).unwrap().pop().flatten().is_some();
	txn.rollback().unwrap();
	registered
}

fn region_metadata(engine: &StandardEngine, series: &Series, name: &str) -> Option<SeriesPartitionMetadata> {
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let found = engine
		.catalog()
		.find_series_metadata(&mut Transaction::Command(&mut txn), series.id, &[region(name)])
		.unwrap()
		.pop()
		.flatten();
	txn.rollback().unwrap();
	found
}

#[test]
fn an_emptied_series_partition_loses_its_registry_row_and_keeps_its_row_counter() {
	let (test, actor, series) = partitioned_series();
	let engine = test.inner().clone();
	test.command(
		"INSERT test::p [{ k: 1, region: \"us\", v: 1 }, { k: 2, region: \"us\", v: 2 }, { k: 1, region: \"eu\", v: 10 }]",
	);
	assert!(region_registered(&engine, &series, "us"), "a written partition must be registered");
	test.command("DELETE test::p FILTER { region == \"us\" }");

	actor.drop_partition_blocks(&series, region("us")).unwrap();

	assert!(!region_registered(&engine, &series, "us"), "an emptied partition must lose its registry row");
	let kept = region_metadata(&engine, &series, "us").expect("the metadata row must stay");
	assert_eq!(kept.sequence_counter, 2, "the row counter must survive, otherwise a later row reuses a row number");

	test.command("INSERT test::p [{ k: 3, region: \"us\", v: 3 }]");
	assert!(region_registered(&engine, &series, "us"), "the next write must register the partition again");
	let after = region_metadata(&engine, &series, "us").unwrap();
	assert_eq!(after.sequence_counter, 3, "the new row must be numbered after every earlier row");
}

#[test]
fn a_series_partition_that_still_holds_a_row_keeps_its_registry_row() {
	let (test, actor, series) = partitioned_series();
	let engine = test.inner().clone();
	test.command("INSERT test::p [{ k: 1, region: \"us\", v: 1 }, { k: 2, region: \"us\", v: 2 }]");
	test.command("DELETE test::p FILTER { k == 1 }");

	actor.forget_empty_partition(&series, region("us")).unwrap();

	assert!(region_registered(&engine, &series, "us"), "a partition with a live row must stay registered");
}

#[test]
fn a_staged_registry_removal_conflicts_with_an_unchecked_bulk_into_the_same_series_partition() {
	let (test, actor, series) = partitioned_series();
	let engine = test.inner().clone();
	test.command("INSERT test::p [{ k: 1, region: \"us\", v: 1 }]");
	test.command("DELETE test::p FILTER { region == \"us\" }");

	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	let staged = actor.stage_partition_removal(&mut admin, &series, region("us")).unwrap();
	assert!(staged, "precondition: an empty partition must have its removal staged");
	let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
	builder.series("test::p").rows([params! { k: 9i64, region: "us", v: 9 }]).done();
	builder.execute().expect("the unchecked bulk commits");

	let error = admin.commit().expect_err("a removal that read the partition empty must not land over the bulk");

	assert!(is_conflict(&error), "the removal must fail as a conflict so the tick skips it, got {error:?}");
	assert!(region_registered(&engine, &series, "us"), "the partition the bulk wrote into must stay registered");
}

#[test]
fn a_registry_removal_commits_beside_an_unchecked_bulk_into_another_series_partition() {
	let (test, _actor, series) = partitioned_series();
	let engine = test.inner().clone();
	test.command("INSERT test::p [{ k: 1, region: \"us\", v: 1 }]");
	test.command("DELETE test::p FILTER { region == \"us\" }");

	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	admin.mark_partition_read(StorageId::Series(series.id), region("us")).unwrap();
	let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
	builder.series("test::p").rows([params! { k: 9i64, region: "eu", v: 9 }]).done();
	builder.execute().expect("the unchecked bulk commits");
	Transaction::Admin(&mut admin)
		.remove(vec![(PartitionKey::new(ObjectId::Series(series.id), region("us")).into(), None)])
		.unwrap();

	admin.commit().expect("a write into another partition must not block the removal");
}
