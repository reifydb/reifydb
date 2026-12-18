// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		atomic::{AtomicBool, Ordering},
		mpsc,
	},
	thread::scope,
};

use reifydb_catalog::{
	cache::{CatalogCache, load::CatalogCacheLoader},
	store::column_block::create::ColumnBlockToCreate,
};
use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	actors::flow::FlowActorMessage,
	common::CommitVersion,
	delta::{Delta, RemoveVisibility},
	interface::{
		catalog::{
			column_block::ColumnBlockSource,
			flow::FlowId,
			id::{buffer::RingBufferId, object::ViewId},
			object::ObjectId,
			ringbuffer::{PartitionedMetadata, RingBuffer, RingBufferMetadata, encode_ringbuffer_metadata},
			series::SeriesPartitionMetadata,
			view::View,
		},
		store::MultiVersionRow,
	},
	key::{
		partition::PartitionKey,
		ringbuffer::RingBufferMetadataKey,
		row::{RowKey, partitioned::PartitionedRowKey},
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
	lifecycle::metrics::LifecycleMetrics,
	partition::partition_of_exact_values,
};
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::ActorRef,
		system::ActorConfig,
		traits::{Actor, Directive},
	},
	version_epoch::EpochSpan,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::{error::TransactionError, multi::RangeScope};
use reifydb_value::{
	params,
	value::{Value, duration::Duration as ValueDuration, partition::Partition, row_number::RowNumber},
};

use super::*;

const HOUR: EpochSpan = EpochSpan::new(3_600);

const FOUR_HOURS: EpochSpan = EpochSpan::new(4 * 3_600);

const HOUR_NANOS: i64 = 3_600 * 1_000_000_000;

fn evictor(engine: StandardEngine) -> Evictor {
	let plane = LifecyclePlane::for_engine(&engine, LifecycleMetrics::new());
	Evictor::with_plane(engine, plane, EventTimeWatermarks::default())
}

fn age_past_ttl(test: &TestEngine) {
	test.mock_clock().advance_secs(HOUR.seconds() + 1);
}

fn tick_now(test: &TestEngine, state: &mut EvictorState, class: LifecycleClass) -> Progress {
	evictor(test.inner().clone()).run_tick(state, class, test.mock_clock().now())
}

fn row_count(test: &TestEngine, rql: &str) -> usize {
	TestEngine::row_count(&test.query(rql))
}

fn ringbuffer_partitions(engine: &StandardEngine, name: &str) -> Vec<PartitionedMetadata> {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let ringbuffer = catalog
		.find_ringbuffer_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name)
		.unwrap()
		.unwrap();
	let partitions =
		catalog.list_ringbuffer_partitions(&mut Transaction::Command(&mut txn), ringbuffer.id.into()).unwrap();
	txn.rollback().unwrap();
	partitions
}

fn series_metadata(engine: &StandardEngine, name: &str) -> SeriesPartitionMetadata {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let series = catalog
		.find_series_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name)
		.unwrap()
		.unwrap();
	let metadata = catalog
		.find_series_metadata(&mut Transaction::Command(&mut txn), series.id, &[Partition::default()])
		.unwrap()
		.pop()
		.flatten()
		.unwrap();
	txn.rollback().unwrap();
	metadata
}

fn ringbuffer_by_name(engine: &StandardEngine, name: &str) -> RingBuffer {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let ringbuffer = catalog
		.find_ringbuffer_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name)
		.unwrap()
		.unwrap();
	txn.rollback().unwrap();
	ringbuffer
}

fn view_by_name(engine: &StandardEngine, name: &str) -> View {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let view =
		catalog.find_view_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name).unwrap().unwrap();
	txn.rollback().unwrap();
	view
}

fn table_storage_by_name(engine: &StandardEngine, name: &str) -> StorageId {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let table =
		catalog.find_table_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name).unwrap().unwrap();
	txn.rollback().unwrap();
	StorageId::Table(table.id)
}

fn put_row(engine: &StandardEngine, storage: StorageId, row_number: RowNumber, bytes: EncodedBytes) {
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	txn.set(vec![(RowKey::new(storage, row_number).into(), bytes)]).unwrap();
	txn.commit().unwrap();
}

fn seed_partition(engine: &StandardEngine, storage: StorageId, values: Vec<Value>) {
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let metadata = RingBufferMetadata {
		count: 1,
		head: 0,
	};
	txn.set(vec![(
		RingBufferMetadataKey::of(storage, Some(partition_of_exact_values(&values).unwrap())).into(),
		encode_ringbuffer_metadata(&metadata).into_bytes(),
	)])
	.unwrap();
	txn.commit().unwrap();
}

fn partition_metadata_values(engine: &StandardEngine, storage: StorageId) -> Vec<Option<Partition>> {
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let values: Vec<Option<Partition>> = txn
		.range(RingBufferMetadataKey::full_scan_for_storage(storage), RangeScope::All, 1024)
		.unwrap()
		.map(|row| match row.unwrap().key {
			TaggedKey::RingBufferMetadata(key) => key.partition(),
			other => panic!("metadata scan yielded {other:?}"),
		})
		.collect();
	txn.rollback().unwrap();
	values
}

fn storage_rows(engine: &StandardEngine, storage: StorageId, partitioned: bool) -> Vec<MultiVersionRow<TaggedKey>> {
	let keyspace = if partitioned {
		PartitionedRowKey::full_scan(storage)
	} else {
		RowKey::full_scan(storage)
	};
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let rows: Vec<MultiVersionRow<TaggedKey>> =
		txn.range(keyspace, RangeScope::All, 1024).unwrap().map(|row| row.unwrap()).collect();
	txn.rollback().unwrap();
	rows
}

fn put_partitioned_row(
	engine: &StandardEngine,
	storage: StorageId,
	partition_values: &[Value],
	row_number: RowNumber,
	bytes: EncodedBytes,
) {
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	txn.set(vec![(
		PartitionedRowKey::new(storage, partition_of_exact_values(partition_values).unwrap(), row_number)
			.into(),
		bytes,
	)])
	.unwrap();
	txn.commit().unwrap();
}

#[test]
fn two_rows_a_millisecond_apart_expire_independently() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");

	test.command("INSERT test::t [{ v: 1 }]");
	let first_write = test.mock_clock().now();
	test.mock_clock().advance_millis(1);
	test.command("INSERT test::t [{ v: 2 }]");

	let mut state = EvictorState::default();
	evictor((*test).clone()).run_tick(
		&mut state,
		LifecycleClass::RowTtl,
		first_write.checked_add(HOUR.to_duration()).unwrap(),
	);

	assert_eq!(
		row_count(&test, "from test::t"),
		1,
		"the ttl boundary falls between the two writes, so exactly one row may survive"
	);
	assert_eq!(
		row_count(&test, "from test::t filter v == 2"),
		1,
		"and it must be the younger one; evicting v=2 would mean the cutoff was rounded up"
	);
}

#[test]
fn a_row_one_nanosecond_inside_its_ttl_survives_the_boundary_tick() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");

	test.command("INSERT test::t [{ v: 1 }]");
	let first_write = test.mock_clock().now();
	test.mock_clock().advance_nanos(1);
	test.command("INSERT test::t [{ v: 2 }]");

	let mut state = EvictorState::default();
	evictor((*test).clone()).run_tick(
		&mut state,
		LifecycleClass::RowTtl,
		first_write.checked_add(HOUR.to_duration()).unwrap(),
	);

	assert_eq!(
		row_count(&test, "from test::t filter v == 1"),
		0,
		"a row exactly one ttl old must be removed at the boundary tick"
	);
	assert_eq!(
		row_count(&test, "from test::t filter v == 2"),
		1,
		"a row one nanosecond inside its ttl must survive the same tick"
	);
}

#[test]
fn an_expired_primary_key_row_frees_its_key_for_a_new_insert() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { id: int32, v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.admin("CREATE PRIMARY KEY ON test::t { id }");
	test.command("INSERT test::t [{ id: 1, v: 1 }]");
	age_past_ttl(&test);

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(row_count(&test, "from test::t"), 0, "the expired row must be gone before the key is reused");

	test.command("INSERT test::t [{ id: 1, v: 2 }]");
	assert_eq!(row_count(&test, "from test::t filter v == 2"), 1, "the reused key must hold the new row");
}

#[test]
fn an_expired_primary_key_row_frees_its_key_without_a_commit_entry() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { id: int32, v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.admin("CREATE PRIMARY KEY ON test::t { id }");
	test.command("INSERT test::t [{ id: 1, v: 1 }]");
	age_past_ttl(&test);

	let before = test.current_version().unwrap();
	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	let after = test.current_version().unwrap();

	assert_eq!(row_count(&test, "from test::t"), 0);
	assert!(after > before, "silent eviction must still be a real commit");

	let leaked: Vec<CommitVersion> = test
		.commit_entries()
		.iter()
		.map(|entry| entry.version.commit)
		.filter(|version| *version > before && *version <= after)
		.collect();
	assert!(leaked.is_empty(), "silent eviction of a keyed table must reach no reader: {leaked:?}");
}

fn series_storage_by_name(engine: &StandardEngine, name: &str) -> StorageId {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let series = catalog
		.find_series_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name)
		.unwrap()
		.unwrap();
	txn.rollback().unwrap();
	StorageId::Series(series.id)
}

fn stored_rows(engine: &StandardEngine, keyspaces: &[TaggedKeyBoundRange]) -> Vec<(TaggedKey, EncodedBytes)> {
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let mut rows = Vec::new();
	for keyspace in keyspaces {
		for row in txn.range(keyspace.clone(), RangeScope::All, 1024).unwrap() {
			let row = row.unwrap();
			rows.push((row.key.clone(), row.bytes.clone()));
		}
	}
	txn.rollback().unwrap();
	rows
}

struct ExpiryFeed {
	stored: Vec<(TaggedKey, EncodedBytes)>,
	deletes: Vec<(TaggedKey, Option<EncodedBytes>, bool)>,
}

fn expire_and_read_feed(test: &TestEngine, keyspaces: &[TaggedKeyBoundRange]) -> ExpiryFeed {
	age_past_ttl(test);
	let stored = stored_rows(test, keyspaces);
	assert!(!stored.is_empty(), "precondition: rows must exist before they can expire");
	let before = test.current_version().unwrap();
	let mut state = EvictorState::default();
	tick_now(test, &mut state, LifecycleClass::RowTtl);
	let after = test.current_version().unwrap();
	assert!(after > before, "the eviction must be a real commit");
	assert!(stored_rows(test, keyspaces).is_empty(), "every expired row must be gone");

	let mut deletes = Vec::new();
	for entry in test.commit_entries() {
		if entry.version.commit <= before || entry.version.commit > after {
			continue;
		}
		for delta in &entry.deltas {
			if let Delta::Remove {
				key,
				announce,
			} = delta && announce.announces()
			{
				deletes.push((key.clone(), announce.pre().cloned(), announce.visible()));
			}
		}
	}
	ExpiryFeed {
		stored,
		deletes,
	}
}

fn assert_announced_with_old_rows(feed: &ExpiryFeed) {
	for (key, bytes) in &feed.stored {
		let announced = feed.deletes.iter().find(|(deleted, _, _)| deleted == key);
		let Some((_, pre, visible)) = announced else {
			panic!("a visible expiry must announce the removal of {key:?}");
		};
		assert!(*visible, "a visible expiry must reach the change feed as a visible delete");
		assert_eq!(pre.as_ref(), Some(bytes), "the announced delete must carry the expired row");
	}
}

fn assert_silent(feed: &ExpiryFeed) {
	for (key, _) in &feed.stored {
		assert!(
			!feed.deletes.iter().any(|(deleted, _, _)| deleted == key),
			"a silent expiry must not reach the change feed for {key:?}: {:?}",
			feed.deletes
		);
	}
}

fn table_keyspaces(storage: StorageId) -> Vec<TaggedKeyBoundRange> {
	vec![RowKey::full_scan(storage), PartitionedRowKey::full_scan(storage)]
}

fn series_keyspaces(storage: StorageId) -> Vec<TaggedKeyBoundRange> {
	vec![SeriesRowKeyRange::full_scan(storage, None), PartitionedSeriesRowKeyRange::full_scan(storage)]
}

fn table_with_eviction(eviction: &str) -> TestEngine {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(&format!(
		"create table test::t {{ v: int32 }} with {{ time: processing, row: {{ ttl: 1h }}{eviction} }}"
	));
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }]");
	test
}

#[test]
fn ttl_visible_table_expiry_announces_each_old_row() {
	let test = table_with_eviction(", eviction: { ttl: visible }");
	let storage = table_storage_by_name(&test, "t");
	let feed = expire_and_read_feed(&test, &table_keyspaces(storage));
	assert_eq!(feed.stored.len(), 2);
	assert_announced_with_old_rows(&feed);
}

#[test]
fn ttl_silent_table_expiry_is_identical_to_the_default() {
	for eviction in ["", ", eviction: { ttl: silent }", ", eviction: {}"] {
		let test = table_with_eviction(eviction);
		let storage = table_storage_by_name(&test, "t");
		assert_silent(&expire_and_read_feed(&test, &table_keyspaces(storage)));
	}
}

#[test]
fn ttl_visible_primary_key_removal_is_announced_like_a_delete() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"create table test::t { id: int32, v: int32 } with { time: processing, row: { ttl: 1h }, eviction: { ttl: visible } }",
	);
	test.admin("CREATE PRIMARY KEY ON test::t { id }");
	test.command("INSERT test::t [{ id: 1, v: 1 }]");
	let storage = table_storage_by_name(&test, "t");
	let feed = expire_and_read_feed(&test, &table_keyspaces(storage));
	assert_announced_with_old_rows(&feed);
	assert!(
		feed.deletes
			.iter()
			.any(|(key, pre, visible)| matches!(key, TaggedKey::IndexEntry(_))
				&& pre.is_some() && *visible),
		"the primary key entry removal must be announced the way DELETE announces it: {:?}",
		feed.deletes
	);

	test.command("INSERT test::t [{ id: 1, v: 2 }]");
	assert_eq!(row_count(&test, "from test::t filter v == 2"), 1, "the reused key must hold the new row");
}

#[test]
fn a_table_backed_view_expiry_with_no_running_flow_is_left_in_place() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::src { n: int32 } with { time: processing }");
	test.admin("create table test::stamped { n: int32 } with { time: processing, row: { ttl: 1h } }");
	test.admin(
		"create deferred view test::v { n: int32 } with { row: { ttl: 1h }, eviction: { ttl: visible } } as { from test::src }",
	);
	test.admin("create deferred view test::d { n: int32 } with { row: { ttl: 1h } } as { from test::src }");
	test.command("INSERT test::stamped [{ n: 1 }]");
	let seeded = storage_rows(&test, table_storage_by_name(&test, "stamped"), false);
	assert_eq!(seeded.len(), 1, "precondition: one stamped row");

	let visible = StorageId::View(view_by_name(&test, "v").id());
	let default = StorageId::View(view_by_name(&test, "d").id());
	put_row(&test, visible, RowNumber(1), seeded[0].bytes.clone());
	put_row(&test, default, RowNumber(1), seeded[0].bytes.clone());
	age_past_ttl(&test);
	let before = test.current_version().unwrap();
	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(stored_rows(&test, &table_keyspaces(visible)).len(), 1);
	assert_eq!(stored_rows(&test, &table_keyspaces(default)).len(), 1);
	for entry in test.commit_entries() {
		if entry.version.commit <= before {
			continue;
		}
		for delta in &entry.deltas {
			if let Delta::Remove {
				key,
				..
			} = delta
			{
				let storage = match key {
					TaggedKey::Row(key) => Some(key.storage),
					TaggedKey::PartitionedRow(key) => Some(key.storage),
					_ => None,
				};
				assert!(
					storage != Some(visible) && storage != Some(default),
					"the evictor must not remove a deferred view's row in a commit of its own"
				);
			}
		}
	}
}

#[test]
fn ttl_visible_ringbuffer_expiry_announces_each_old_row() {
	for (eviction, visible) in [(", eviction: { ttl: visible }", true), ("", false)] {
		let test = TestEngine::new();
		test.admin("create namespace test;");
		test.admin(&format!(
			"CREATE RINGBUFFER test::rb {{ v: int32 }} WITH {{ time: processing, capacity: 100, row: {{ ttl: 1h }}{eviction} }}"
		));
		test.command("INSERT test::rb [{ v: 1 }, { v: 2 }]");
		let storage = StorageId::RingBuffer(ringbuffer_by_name(&test, "rb").id);
		let feed = expire_and_read_feed(&test, &table_keyspaces(storage));
		match visible {
			true => assert_announced_with_old_rows(&feed),
			false => assert_silent(&feed),
		}
		let partitions = ringbuffer_partitions(&test, "rb");
		assert_eq!(partitions.len(), 1, "an unpartitioned ring keeps its one metadata row");
		assert_eq!(partitions[0].metadata.count, 0, "the count must drain either way");
		assert_eq!(partitions[0].metadata.head, 0, "the evictor deletes, and a delete never moves the head");
	}
}

#[test]
fn ttl_visible_series_expiry_announces_each_old_row_and_keeps_the_count() {
	for (eviction, visible) in [(", eviction: { ttl: visible }", true), ("", false)] {
		let test = TestEngine::new();
		test.admin("create namespace test;");
		test.admin(&format!(
			"create series test::s {{ ts: datetime, v: int32 }} WITH {{ time: processing, key: ts, row: {{ ttl: 1h }}{eviction} }}"
		));
		test.command(
			"INSERT test::s [{ ts: datetime::from_epoch_millis(1000), v: 1 }, { ts: datetime::from_epoch_millis(2000), v: 2 }]",
		);
		let storage = series_storage_by_name(&test, "s");
		let feed = expire_and_read_feed(&test, &series_keyspaces(storage));
		match visible {
			true => assert_announced_with_old_rows(&feed),
			false => assert_silent(&feed),
		}
		assert_eq!(series_metadata(&test, "s").row_count, 0);
	}
}

#[test]
fn table_drop_mode_evicts_rows_silently_without_a_commit_entry() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }]");
	age_past_ttl(&test);

	let before = test.current_version().unwrap();
	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	let after = test.current_version().unwrap();

	assert_eq!(row_count(&test, "from test::t"), 0);
	assert!(after > before, "silent eviction must still be a real commit");

	let leaked: Vec<CommitVersion> = test
		.commit_entries()
		.iter()
		.map(|entry| entry.version.commit)
		.filter(|version| *version > before && *version <= after)
		.collect();
	assert!(leaked.is_empty(), "silent eviction of a plain table must reach no reader: {leaked:?}");
}

#[test]
fn partitioned_ringbuffer_delete_mode_maintains_partition_metadata() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"CREATE RINGBUFFER test::rb { a: utf8, v: int32 } WITH { time: processing, capacity: 100, row: { ttl: 1h }, partition: { by: { a } } }",
	);
	test.command("INSERT test::rb [{ a: \"us\", v: 1 }, { a: \"us\", v: 2 }, { a: \"us\", v: 3 }]");
	test.command("INSERT test::rb [{ a: \"eu\", v: 10 }, { a: \"eu\", v: 20 }]");
	age_past_ttl(&test);
	test.command("INSERT test::rb [{ a: \"eu\", v: 30 }]");

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(row_count(&test, "from test::rb"), 1, "only the eu row inserted after the epoch survives");

	let partitions = ringbuffer_partitions(&test, "rb");
	assert_eq!(
		partitions.len(),
		1,
		"the fully expired us partition must lose its metadata key, not keep a zero-count entry"
	);
	let eu = &partitions[0];
	assert_eq!(eu.metadata.count, 1, "the count must drop to the single surviving row in the same commit");
	assert_eq!(eu.metadata.head, 4, "the evictor deletes, and a delete never moves the head");
}

#[test]
fn plain_ringbuffer_delete_mode_evicts_and_keeps_its_drained_metadata() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"CREATE RINGBUFFER test::rb { v: int32 } WITH { time: processing, capacity: 100, row: { ttl: 1h } }",
	);
	test.command("INSERT test::rb [{ v: 1 }, { v: 2 }]");
	age_past_ttl(&test);
	test.command("INSERT test::rb [{ v: 3 }]");

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(row_count(&test, "from test::rb"), 1);
	let partitions = ringbuffer_partitions(&test, "rb");
	assert_eq!(partitions.len(), 1);
	assert_eq!(partitions[0].metadata.count, 1);

	age_past_ttl(&test);
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(row_count(&test, "from test::rb"), 0);
	let partitions = ringbuffer_partitions(&test, "rb");
	assert_eq!(partitions.len(), 1, "an unpartitioned ring keeps its one metadata row");
	assert_eq!(partitions[0].metadata.count, 0);
	assert_eq!(partitions[0].metadata.head, 0, "the evictor deletes, and a delete never moves the head");
}

#[test]
fn plain_ringbuffer_drop_mode_evicts_and_maintains_metadata() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"CREATE RINGBUFFER test::rb { v: int32 } WITH { time: processing, capacity: 100, row: { ttl: 1h } }",
	);
	test.command("INSERT test::rb [{ v: 1 }, { v: 2 }]");
	age_past_ttl(&test);
	test.command("INSERT test::rb [{ v: 3 }]");

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(row_count(&test, "from test::rb"), 1);
	let partitions = ringbuffer_partitions(&test, "rb");
	assert_eq!(partitions.len(), 1);
	assert_eq!(partitions[0].metadata.count, 1);
	assert_eq!(partitions[0].metadata.head, 0, "the evictor deletes, and a delete never moves the head");
}

#[test]
fn budget_bounds_the_tick_and_cursor_resumes_on_the_next() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(2));
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }, { v: 5 }]");
	age_past_ttl(&test);

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(
		row_count(&test, "from test::t"),
		1,
		"tick one is capped at 2 batches x 2 rows; one expired row must be left over"
	);

	tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(row_count(&test, "from test::t"), 0, "the cursor must resume and drain the leftover");
}

fn conflict() -> ValueError {
	TransactionError::Conflict.into()
}

fn unexpected() -> ValueError {
	TransactionError::TooLarge.into()
}

fn storage() -> StorageId {
	StorageId::RingBuffer(RingBufferId(1))
}

fn fail(state: &mut EvictorState, error: ValueError) -> (u64, ClassTally) {
	let mut budget = 8;
	let mut tally = ClassTally::default();
	state.record_failure(storage(), &error, &mut budget, &mut tally);
	(budget, tally)
}

#[test]
fn conflicts_never_reach_the_failure_limit() {
	let mut state = EvictorState::default();
	for _ in 0..EVICT_CONSECUTIVE_FAILURE_LIMIT * 2 {
		fail(&mut state, conflict());
	}
	assert!(state.failures.is_empty(), "a conflict must not count toward the panic");
}

#[test]
#[should_panic(expected = "expire failed 5 consecutive times")]
fn any_other_repeated_error_still_panics_at_the_limit() {
	let mut state = EvictorState::default();
	for _ in 0..EVICT_CONSECUTIVE_FAILURE_LIMIT {
		fail(&mut state, unexpected());
	}
}

#[test]
fn a_conflict_neither_raises_nor_clears_the_count_of_other_errors() {
	let mut state = EvictorState::default();
	for _ in 0..EVICT_CONSECUTIVE_FAILURE_LIMIT - 1 {
		fail(&mut state, unexpected());
	}
	fail(&mut state, conflict());
	assert_eq!(state.failures[&storage()], EVICT_CONSECUTIVE_FAILURE_LIMIT - 1);
}

#[test]
fn a_conflict_reports_backlog_spends_budget_and_clears_cursors() {
	let mut state = EvictorState::default();
	let cursor_key = (storage(), EncodedKey::new([1u8]));
	state.expiry_cursors.insert(cursor_key.clone(), (DateTime::default(), EncodedKey::new([1u8])));

	let (budget, tally) = fail(&mut state, conflict());

	assert_eq!(tally.backlog, 1);
	assert_eq!(budget, 7);
	assert!(!state.expiry_cursors.contains_key(&cursor_key));
}

#[test]
fn a_row_expiry_floor_the_clock_cannot_place_evicts_nothing() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }]");

	let now = DateTime::MIN.checked_add(ValueDuration::from_milliseconds(1).unwrap()).unwrap();
	assert!(
		now.checked_sub(HOUR.to_duration()).is_none(),
		"precondition: the cutoff must be unresolvable, or this asserts nothing"
	);

	let mut state = EvictorState::default();
	evictor((*test).clone()).run_tick(&mut state, LifecycleClass::RowTtl, now);

	assert_eq!(row_count(&test, "from test::t"), 2, "nothing may be evicted on a guess about age");
}

#[test]
fn series_eviction_never_loses_the_count_of_an_unchecked_bulk_landing_mid_batch() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create series test::s { k: int64, v: int32 } WITH { time: processing, key: k, row: { ttl: 1h } }");
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(50));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(1_000));
	let expired: Vec<String> = (0..4_000).map(|k| format!("{{ k: {k}, v: 1 }}")).collect();
	test.command(&format!("INSERT test::s [{}]", expired.join(", ")));
	age_past_ttl(&test);

	let engine = test.inner().clone();
	let done = AtomicBool::new(false);
	scope(|scope| {
		scope.spawn(|| {
			let mut k = 1_000_000i64;
			while !done.load(Ordering::Acquire) && k < 1_002_000 {
				let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
				builder.series("test::s").rows([params! { k: k, v: 2 }]).done();
				builder.execute().expect("the unchecked bulk commits");
				k += 1;
			}
		});
		let mut state = EvictorState::default();
		tick_now(&test, &mut state, LifecycleClass::RowTtl);
		done.store(true, Ordering::Release);
	});

	let stored = row_count(&test, "from test::s");
	assert!(stored > 0, "the racing bulk must have landed rows for the race to be checked");
	assert_eq!(
		series_metadata(&test, "s").row_count as usize,
		stored,
		"row_count must match the stored rows after eviction raced unchecked bulks"
	);
}

#[test]
fn series_delete_mode_evicts_rows_and_decrements_row_count() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"create series test::s { ts: datetime, v: int32 } WITH { time: processing, key: ts, row: { ttl: 1h } }",
	);
	test.command(
		"INSERT test::s [{ ts: datetime::from_epoch_millis(1000), v: 1 }, { ts: datetime::from_epoch_millis(2000), v: 2 }]",
	);
	age_past_ttl(&test);
	test.command("INSERT test::s [{ ts: datetime::from_epoch_millis(3000), v: 3 }]");
	assert_eq!(series_metadata(&test, "s").row_count, 3);

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(row_count(&test, "from test::s"), 1);
	assert_eq!(
		series_metadata(&test, "s").row_count,
		1,
		"row_count must be decremented in the same commit as the row removals"
	);
}

#[test]
fn dml_delete_and_evictor_produce_identical_ringbuffer_metadata() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"CREATE RINGBUFFER test::dml { a: utf8, v: int32 } WITH { capacity: 100, partition: { by: { a } } }",
	);
	test.admin(
		"CREATE RINGBUFFER test::evicted { a: utf8, v: int32 } WITH { time: processing, capacity: 100, row: { ttl: 1h }, partition: { by: { a } } }",
	);
	for rql in [
		"INSERT test::dml [{ a: \"us\", v: 0 }, { a: \"us\", v: 1 }, { a: \"us\", v: 2 }]",
		"INSERT test::evicted [{ a: \"us\", v: 0 }, { a: \"us\", v: 1 }, { a: \"us\", v: 2 }]",
	] {
		test.command(rql);
	}
	age_past_ttl(&test);
	for rql in [
		"INSERT test::dml [{ a: \"us\", v: 3 }, { a: \"us\", v: 4 }]",
		"INSERT test::evicted [{ a: \"us\", v: 3 }, { a: \"us\", v: 4 }]",
	] {
		test.command(rql);
	}

	test.command("DELETE test::dml FILTER v < 3");
	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(row_count(&test, "from test::dml"), 2);
	assert_eq!(row_count(&test, "from test::evicted"), 2);

	let dml = ringbuffer_partitions(&test, "dml");
	let evicted = ringbuffer_partitions(&test, "evicted");
	assert_eq!(dml.len(), 1);
	assert_eq!(evicted.len(), 1);
	assert_eq!(
		dml[0].metadata, evicted[0].metadata,
		"DML DELETE and the evictor must produce identical partition metadata from the same state"
	);
}

#[test]
fn ring_buffer_backed_views_are_skipped_they_are_owned_by_the_sink_operator() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::src { base: utf8, n: int32 }");

	test.admin(
		"create deferred ringbuffer view test::rb { base: utf8, n: int32 } WITH { capacity: 100, row: { ttl: 1h }, partition: { by: { base } } } as { from test::src }",
	);
	test.admin(
		"CREATE RINGBUFFER test::standalone { base: utf8, n: int32 } WITH { time: processing, capacity: 100, row: { ttl: 1h }, partition: { by: { base } } }",
	);
	test.command("INSERT test::standalone [{ base: \"us\", n: 1 }]");

	let view = StorageId::View(view_by_name(&test, "rb").id());
	let standalone = StorageId::RingBuffer(ringbuffer_by_name(&test, "standalone").id);
	let us = vec![Value::Utf8("us".to_string())];

	let seeded = storage_rows(&test, standalone, true);
	assert_eq!(seeded.len(), 1, "precondition: the standalone insert must have produced exactly one row");
	put_partitioned_row(&test, view, &us, RowNumber(1), seeded[0].bytes.clone());
	seed_partition(&test, view, us.clone());

	assert_eq!(
		partition_metadata_values(&test, view),
		vec![Some(partition_of_exact_values(&us).unwrap())],
		"the view must hold the seeded partition metadata (guards against a vacuous skip test)"
	);

	age_past_ttl(&test);
	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert!(
		storage_rows(&test, standalone, true).is_empty(),
		"a standalone ring buffer must remain owned by the expire task"
	);
	assert_eq!(storage_rows(&test, view, true).len(), 1, "the expire task must skip ring-buffer-backed views");
	assert_eq!(
		partition_metadata_values(&test, view),
		vec![Some(partition_of_exact_values(&us).unwrap())],
		"skipping must leave the view's partition metadata untouched"
	);
}

#[test]
fn table_backed_view_rows_with_no_running_flow_are_left_in_place() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::src { n: int32 } with { time: processing }");
	test.admin("create table test::stamped { n: int32 } with { time: processing, row: { ttl: 1h } }");
	test.admin("create deferred view test::v { n: int32 } with { row: { ttl: 1h } } as { from test::src }");
	test.command("INSERT test::stamped [{ n: 1 }]");

	let view = StorageId::View(view_by_name(&test, "v").id());
	let stamped = table_storage_by_name(&test, "stamped");

	let seeded = storage_rows(&test, stamped, false);
	assert_eq!(seeded.len(), 1, "precondition: the insert must have produced exactly one stamped row");
	put_row(&test, view, RowNumber(1), seeded[0].bytes.clone());
	assert_eq!(storage_rows(&test, view, false).len(), 1, "guards against a vacuous eviction assertion");

	age_past_ttl(&test);
	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(
		storage_rows(&test, view, false).len(),
		1,
		"with no running flow the evictor must leave a deferred view's row in place"
	);
	assert!(state.failures.is_empty(), "a skipped view must never count as a failure");
}

#[test]
fn budget_exhausted_with_a_live_cursor_yields_for_catchup() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(2));
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }, { v: 5 }, { v: 6 }]");
	age_past_ttl(&test);

	let mut state = EvictorState::default();
	let progress = tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(
		progress,
		Progress::Yielded,
		"budget exhausted with a live cursor must yield so the catch-up tick drains the backlog"
	);
	assert_eq!(row_count(&test, "from test::t"), 2, "the tick is capped at 2 batches x 2 rows");

	let drained = tick_now(&test, &mut state, LifecycleClass::RowTtl);
	assert_eq!(drained, Progress::Exhausted, "once the backlog is gone the same slice must report Exhausted");
	assert_eq!(row_count(&test, "from test::t"), 0);
}

#[test]
fn budget_exhausted_at_an_object_boundary_yields_on_unvisited_work() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t1 { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.admin("create table test::t2 { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(1));
	test.command("INSERT test::t1 [{ v: 1 }, { v: 2 }]");
	test.command("INSERT test::t2 [{ v: 1 }, { v: 2 }]");
	age_past_ttl(&test);

	let mut state = EvictorState::default();
	let progress = tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(
		progress,
		Progress::Yielded,
		"a budget spent exactly at an object boundary must still yield for the unvisited table"
	);
	assert_eq!(
		row_count(&test, "from test::t1") + row_count(&test, "from test::t2"),
		2,
		"exactly one table's two rows were evicted this tick; the other is untouched backlog"
	);
}

#[test]
fn a_pass_over_objects_with_nothing_to_evict_reports_exhausted() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	for name in ["t1", "t2", "t3", "t4"] {
		test.admin(&format!(
			"create table test::{name} {{ v: int32 }} with {{ time: processing, row: {{ ttl: 1h }} }}"
		));
	}
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(2));
	age_past_ttl(&test);
	for name in ["t1", "t2", "t3", "t4"] {
		test.command(&format!("INSERT test::{name} [{{ v: 1 }}, {{ v: 2 }}]"));
	}

	let mut state = EvictorState::default();
	let progress = tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(
		progress,
		Progress::Exhausted,
		"a full pass that found nothing to evict must report Exhausted so the lane sleeps for \
		 the eviction interval instead of respinning every 5ms"
	);
	for name in ["t1", "t2", "t3", "t4"] {
		assert_eq!(
			row_count(&test, &format!("from test::{name}")),
			2,
			"{name} holds only rows committed above the cutoff; none may be evicted"
		);
	}
}

#[test]
fn every_object_is_visited_across_ticks_when_backlog_exceeds_the_budget() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	for name in ["t1", "t2", "t3", "t4"] {
		test.admin(&format!(
			"create table test::{name} {{ v: int32 }} with {{ time: processing, row: {{ ttl: 1h }} }}"
		));
		test.command(&format!(
			"INSERT test::{name} [{{ v: 1 }}, {{ v: 2 }}, {{ v: 3 }}, {{ v: 4 }}, {{ v: 5 }}, {{ v: 6 }}]"
		));
	}
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(2));
	age_past_ttl(&test);

	let mut state = EvictorState::default();
	for _ in 0..4 {
		tick_now(&test, &mut state, LifecycleClass::RowTtl);
	}

	for name in ["t1", "t2", "t3", "t4"] {
		let remaining = row_count(&test, &format!("from test::{name}"));
		assert!(
			remaining < 6,
			"{name} still holds all 6 expired rows after four ticks; the evictor never \
			 advanced past the head of the object list"
		);
	}
}

#[test]
fn the_reported_floor_spans_every_eligible_object_not_only_the_visited_ones() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::short { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.admin("create table test::long { v: int32 } with { time: processing, row: { ttl: 4h } }");
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(1));

	test.mock_clock().advance_secs(FOUR_HOURS.seconds() + HOUR.seconds());
	test.command("INSERT test::short [{ v: 1 }, { v: 2 }, { v: 3 }, { v: 4 }]");
	test.command("INSERT test::long [{ v: 1 }, { v: 2 }]");
	age_past_ttl(&test);

	let evictor = evictor(test.inner().clone());
	let now = test.mock_clock().now();
	let mut state = EvictorState::default();
	let progress = evictor.run_tick(&mut state, LifecycleClass::RowTtl, now);

	assert_eq!(
		progress,
		Progress::Yielded,
		"precondition: the budget must run out before the tick ever reaches test::long"
	);
	assert_eq!(
		evictor.plane().snapshot(LifecycleClass::RowTtl).floor_version,
		now.checked_sub(FOUR_HOURS.to_duration())
			.unwrap()
			.checked_add(ValueDuration::from_nanoseconds_const(1))
			.unwrap()
			.to_order(),
		"the floor must come from the 4h object this tick never visited, because that is the \
		 oldest floor the class is still bound by"
	);
}

#[test]
fn the_reported_floor_does_not_regress_when_the_rotation_reaches_a_longer_ttl() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::short { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.admin("create table test::long { v: int32 } with { time: processing, row: { ttl: 4h } }");
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(2));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(1));

	test.mock_clock().advance_secs(FOUR_HOURS.seconds() + HOUR.seconds());
	test.command("INSERT test::short [{ v: 1 }, { v: 2 }]");
	test.command("INSERT test::long [{ v: 1 }, { v: 2 }]");
	age_past_ttl(&test);

	let evictor = evictor(test.inner().clone());
	let mut state = EvictorState::default();
	evictor.run_tick(&mut state, LifecycleClass::RowTtl, test.mock_clock().now());

	assert_eq!(
		row_count(&test, "from test::short"),
		0,
		"precondition: the first tick must spend its whole budget on the 1h object"
	);
	let first = evictor.plane().snapshot(LifecycleClass::RowTtl).floor_version;

	test.mock_clock().advance_secs(600);
	let second = test.mock_clock().now();
	evictor.run_tick(&mut state, LifecycleClass::RowTtl, second);

	let snapshot = evictor.plane().snapshot(LifecycleClass::RowTtl);

	assert_eq!(
		snapshot.floor_version,
		second.checked_sub(FOUR_HOURS.to_duration())
			.unwrap()
			.checked_add(ValueDuration::from_nanoseconds_const(1))
			.unwrap()
			.to_order(),
		"the second tick starts at the 4h object, and the class floor must still be measured from \
		 the longest declared ttl rather than from whatever the rotation happened to reach"
	);
	assert!(
		snapshot.floor_version > first,
		"a floor derived from the clock and a fixed set of ttls can only move forwards"
	);
	assert_eq!(
		snapshot.stuck_slices, 0,
		"a class whose floor advances on every tick must never be accounted as stuck"
	);
}

#[test]
fn unresolvable_floor_returns_exhausted_not_yielded() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }]");

	let now = DateTime::MIN.checked_add(ValueDuration::from_milliseconds(1).unwrap()).unwrap();
	assert!(
		now.checked_sub(HOUR.to_duration()).is_none(),
		"precondition: the cutoff must be unresolvable, or this asserts nothing"
	);

	let mut state = EvictorState::default();
	let progress = evictor((*test).clone()).run_tick(&mut state, LifecycleClass::RowTtl, now);

	assert_eq!(progress, Progress::Exhausted, "an unresolvable floor must not spin the lane");
	assert_eq!(row_count(&test, "from test::t"), 2, "and nothing may be evicted on a guess about age");
}

fn registered_row_ttls(engine: &StandardEngine) -> Vec<(i64, bool)> {
	engine.catalog()
		.list_row_settings()
		.into_iter()
		.filter_map(|(_, settings)| {
			let ttl = settings.ttl?;
			Some((ttl.duration.as_nanos().ok()?, settings.persistent))
		})
		.collect()
}

fn object_with_row_ttl(engine: &StandardEngine, nanos: i64) -> StorageId {
	engine.catalog()
		.list_row_settings()
		.into_iter()
		.find(|(_, settings)| settings.ttl.as_ref().and_then(|ttl| ttl.duration.as_nanos().ok()) == Some(nanos))
		.map(|(object, _)| object)
		.expect("the declared row ttl must be registered before it can be rehydrated")
}

#[test]
fn a_deferred_view_registers_its_row_ttl_whether_or_not_it_declares_persistence() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::src { base: utf8, n: int32 } with { time: processing }");
	test.admin(
		"create deferred view test::implicit { base: utf8, n: int32 } with { row: { ttl: 1h } } as { from test::src }",
	);
	test.admin(
		"create deferred view test::explicit { base: utf8, n: int32 } with { row: { ttl: 2h, persistent: false } } as { from test::src }",
	);

	let registered = registered_row_ttls(&test);

	assert!(
		registered.contains(&(HOUR_NANOS, true)),
		"the view declaring only `row: {{ ttl }}` must register a persistent row ttl, got {registered:?}"
	);
	assert!(
		registered.contains(&(2 * HOUR_NANOS, false)),
		"the view declaring `persistent: false` must register too, got {registered:?}"
	);
}

#[test]
fn a_view_group_member_registers_its_own_persistent_flag() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::events { id: int32, ts: datetime } with { time: event(ts) }");
	test.admin(
		"create deferred windowed view group test::g { c: int64 } with { members: [ { view: test::g1, duration: 1s, row: { ttl: 1h, persistent: false } }, { view: test::g2, duration: 1m, row: { ttl: 2h } } ] } as { from test::events window tumbling { c: math::count(id) } }",
	);

	let registered = registered_row_ttls(&test);

	assert!(
		registered.contains(&(HOUR_NANOS, false)),
		"the member declaring `persistent: false` must register as non-persistent, got {registered:?}"
	);
	assert!(
		registered.contains(&(2 * HOUR_NANOS, true)),
		"the member declaring only `row: {{ ttl }}` must stay persistent, got {registered:?}"
	);
}

#[test]
fn a_cold_catalog_cache_recovers_a_declared_row_ttl_from_storage() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::src { base: utf8, n: int32 } with { time: processing }");
	test.admin(
		"create deferred view test::implicit { base: utf8, n: int32 } with { row: { ttl: 1h } } as { from test::src }",
	);

	let object = object_with_row_ttl(&test, HOUR_NANOS);

	let cold = CatalogCache::new();
	let mut txn = test.begin_command(IdentityId::system()).unwrap();
	CatalogCacheLoader::load_all(&mut Transaction::Command(&mut txn), &cold).unwrap();
	txn.rollback().unwrap();

	let recovered = cold
		.find_row_settings(object)
		.expect("hydration dropped the row settings, so the object is perpetual after a restart");

	assert_eq!(
		recovered.ttl.and_then(|ttl| ttl.duration.as_nanos().ok()),
		Some(HOUR_NANOS),
		"the rehydrated ttl must match the declared one, or expiry silently changes across a restart"
	);
	assert!(recovered.persistent, "a view that declares no persistence flag rehydrates as persistent");
}

struct HandoffRecorder {
	received: mpsc::Sender<(Vec<EncodedKey>, RemoveVisibility)>,
}

impl Actor for HandoffRecorder {
	type State = ();
	type Message = FlowActorMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		if let FlowActorMessage::RemoveExpired {
			keys,
			visibility,
		} = msg
		{
			self.received.send((keys, visibility)).expect("the test still listens for hand-offs");
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn handoff_recorder(
	engine: &StandardEngine,
	received: mpsc::Sender<(Vec<EncodedKey>, RemoveVisibility)>,
) -> ActorRef<FlowActorMessage> {
	engine.spawner()
		.spawn_ephemeral(
			"handoff-recorder",
			HandoffRecorder {
				received,
			},
		)
		.actor_ref()
		.clone()
}

type Handoffs = mpsc::Receiver<(Vec<EncodedKey>, RemoveVisibility)>;

fn record_handoffs(test: &TestEngine, view: ViewId) -> Handoffs {
	let (sender, received) = mpsc::channel();
	test.inner().flow_writers().register(view, FlowId(1), handoff_recorder(test.inner(), sender));
	received
}

fn no_handoff(received: &Handoffs) -> bool {
	received.recv_timeout(Duration::from_milliseconds(200).unwrap().to_std()).is_err()
}

fn stamped_bytes(test: &TestEngine) -> EncodedBytes {
	test.admin("create table test::stamped { n: int32 } with { time: processing }");
	test.command("INSERT test::stamped [{ n: 1 }]");
	let seeded = storage_rows(test, table_storage_by_name(test, "stamped"), false);
	assert_eq!(seeded.len(), 1, "precondition: the insert must have produced exactly one stamped row");
	seeded[0].bytes.clone()
}

fn ttl_view(test: &TestEngine, name: &str, with: &str, rows: u64, bytes: &EncodedBytes) -> ViewId {
	test.admin(&format!(
		"create deferred view test::{name} {{ n: int32 }} with {{ row: {{ ttl: 1h }}{with} }} as {{ from test::src }}"
	));
	let view = view_by_name(test, name).id();
	for row in 1..=rows {
		put_row(test, StorageId::View(view), RowNumber(row), bytes.clone());
	}
	view
}

fn view_test() -> (TestEngine, EncodedBytes) {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create table test::src { n: int32 } with { time: processing }");
	let bytes = stamped_bytes(&test);
	(test, bytes)
}

#[test]
fn the_evictor_never_touches_an_expired_view() {
	let (test, bytes) = view_test();
	let view = ttl_view(&test, "v", ", eviction: { ttl: visible }", 2, &bytes);
	let received = record_handoffs(&test, view);
	age_past_ttl(&test);
	let before = test.current_version().unwrap();

	let evictor = evictor(test.inner().clone());
	let mut state = EvictorState::default();
	let progress = evictor.run_tick(&mut state, LifecycleClass::RowTtl, test.mock_clock().now());

	assert!(no_handoff(&received), "an expired view row must never be handed to its flow");
	assert_eq!(test.current_version().unwrap(), before, "the evictor must commit nothing for a view");
	assert_eq!(storage_rows(&test, StorageId::View(view), false).len(), 2, "a view must keep its rows");
	let snapshot = evictor.plane().snapshot(LifecycleClass::RowTtl);
	assert_eq!(snapshot.work_done, 0, "a view row must never count as expired work");
	assert_eq!(snapshot.backlog_hint, 0, "a view must never be reported as evictor backlog");
	assert_eq!(progress, Progress::Exhausted, "a view must never make the evictor yield");
	drop(test);
}

#[test]
fn a_view_with_no_flow_and_no_expired_rows_reports_no_backlog() {
	let (test, bytes) = view_test();
	ttl_view(&test, "v", "", 1, &bytes);

	let evictor = evictor(test.inner().clone());
	let mut state = EvictorState::default();
	evictor.run_tick(&mut state, LifecycleClass::RowTtl, test.mock_clock().now());

	assert_eq!(
		evictor.plane().snapshot(LifecycleClass::RowTtl).backlog_hint,
		0,
		"a view with no expired rows must report no backlog"
	);
}

#[test]
fn a_table_backlog_still_yields_next_to_handed_off_views() {
	let (test, bytes) = view_test();
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(1));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(2));
	test.admin("create table test::t { v: int32 } with { time: processing, row: { ttl: 1h } }");
	test.command("INSERT test::t [{ v: 1 }, { v: 2 }, { v: 3 }]");
	let view = ttl_view(&test, "v", "", 3, &bytes);
	let _received = record_handoffs(&test, view);
	age_past_ttl(&test);

	let mut state = EvictorState::default();
	let progress = tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(progress, Progress::Yielded, "a table over budget must still yield for catch-up");
	drop(test);
}

fn ringbuffer_partition_registered(engine: &StandardEngine, name: &str, value: &str) -> bool {
	let ringbuffer = ringbuffer_by_name(engine, name);
	let key = PartitionKey::new(
		ObjectId::ringbuffer(ringbuffer.id),
		partition_of_exact_values(&[Value::Utf8(value.to_string())]).unwrap(),
	);
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let registered = Transaction::Command(&mut txn).get(&[key.into()]).unwrap().pop().flatten().is_some();
	txn.rollback().unwrap();
	registered
}

#[test]
fn a_fully_expired_ringbuffer_partition_loses_its_registry_row_until_it_is_written_again() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"CREATE RINGBUFFER test::rb { a: utf8, v: int32 } WITH { time: processing, capacity: 100, row: { ttl: 1h }, partition: { by: { a } } }",
	);
	test.command("INSERT test::rb [{ a: \"us\", v: 1 }, { a: \"us\", v: 2 }]");
	test.command("INSERT test::rb [{ a: \"eu\", v: 10 }]");
	assert!(ringbuffer_partition_registered(&test, "rb", "us"), "a written partition must be registered");
	age_past_ttl(&test);
	test.command("INSERT test::rb [{ a: \"eu\", v: 20 }]");

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert!(
		!ringbuffer_partition_registered(&test, "rb", "us"),
		"the fully expired partition must lose its registry row"
	);
	assert!(
		ringbuffer_partition_registered(&test, "rb", "eu"),
		"a partition that still holds a row must stay registered"
	);

	test.command("INSERT test::rb [{ a: \"us\", v: 3 }]");
	assert!(ringbuffer_partition_registered(&test, "rb", "us"), "the next write must register the partition again");
}

fn table_partition_registered(engine: &StandardEngine, name: &str, value: &str) -> bool {
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let table =
		catalog.find_table_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name).unwrap().unwrap();
	let key = PartitionKey::new(
		ObjectId::Table(table.id),
		partition_of_exact_values(&[Value::Utf8(value.to_string())]).unwrap(),
	);
	let registered = Transaction::Command(&mut txn).get(&[key.into()]).unwrap().pop().flatten().is_some();
	txn.rollback().unwrap();
	registered
}

#[test]
fn a_fully_expired_table_partition_loses_its_registry_row_until_it_is_written_again() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"create table test::pt { a: utf8, v: int32 } with { time: processing, row: { ttl: 1h }, partition: { by: { a } } }",
	);
	test.command("INSERT test::pt [{ a: \"us\", v: 1 }, { a: \"us\", v: 2 }]");
	test.command("INSERT test::pt [{ a: \"eu\", v: 10 }]");
	assert!(table_partition_registered(&test, "pt", "us"), "a written partition must be registered");
	age_past_ttl(&test);
	test.command("INSERT test::pt [{ a: \"eu\", v: 20 }]");

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(TestEngine::row_count(&test.query("FROM test::pt")), 1, "precondition: only the fresh row survives");
	assert!(
		!table_partition_registered(&test, "pt", "us"),
		"the fully expired partition must lose its registry row"
	);
	assert!(
		table_partition_registered(&test, "pt", "eu"),
		"a partition that still holds a row must stay registered"
	);

	test.command("INSERT test::pt [{ a: \"us\", v: 3 }]");
	assert!(table_partition_registered(&test, "pt", "us"), "the next write must register the partition again");
}

#[test]
fn expiring_rows_never_conflicts_with_an_unchecked_bulk_into_the_same_partition() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin(
		"create table test::pt { a: utf8, v: int32 } with { time: processing, row: { ttl: 1h }, partition: { by: { a } } }",
	);
	test.command("INSERT test::pt [{ a: \"us\", v: 1 }, { a: \"us\", v: 2 }]");
	let engine = test.inner().clone();
	let storage = {
		let catalog = engine.catalog();
		let mut txn = engine.begin_command(IdentityId::system()).unwrap();
		let namespace =
			catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
		let table = catalog
			.find_table_by_name(&mut Transaction::Command(&mut txn), namespace.id(), "pt")
			.unwrap()
			.unwrap();
		txn.rollback().unwrap();
		StorageId::Table(table.id)
	};
	let partition = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	let expired: Vec<TaggedKey> = {
		let mut txn = engine.begin_command(IdentityId::system()).unwrap();
		let keys = Transaction::Command(&mut txn)
			.range(PartitionedRowKey::partition_range(storage, partition), RangeScope::All, 1024)
			.unwrap()
			.map(|entry| entry.unwrap().key)
			.collect();
		txn.rollback().unwrap();
		keys
	};
	assert_eq!(expired.len(), 2, "precondition: both rows of the partition are found");

	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	remove_expired(&mut txn, &expired, EvictionVisibility::Visible).unwrap();
	let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
	builder.table("test::pt").row(params! { a: "us", v: 9i32 }).done();
	builder.execute().expect("the unchecked bulk commits");

	txn.commit().expect("row expiry must not lose its deletes to ingest into the same partition");

	assert_eq!(row_count(&test, "FROM test::pt"), 1, "only the row the bulk wrote may be left");
}

fn seal_block(test: &TestEngine, name: &str, start: u64, newest_time: DateTime) {
	let engine = test.inner();
	let catalog = engine.catalog();
	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Admin(&mut admin), "test").unwrap().unwrap();
	let series = catalog
		.find_series_by_name(&mut Transaction::Admin(&mut admin), namespace.id(), name)
		.unwrap()
		.unwrap();
	catalog.create_column_block(
		&mut admin,
		ColumnBlockToCreate {
			namespace: series.namespace,
			source: ColumnBlockSource::Series {
				series_id: series.id,
				partition: None,
				start,
				end: start + 5,
			},
			row_count: 0,
			partition_values: Vec::new(),
			newest_time,
			stats: Vec::new(),
		},
	)
	.unwrap();
	admin.commit().unwrap();
}

fn block_times(test: &TestEngine, name: &str) -> Vec<DateTime> {
	let engine = test.inner();
	let catalog = engine.catalog();
	let mut txn = engine.begin_command(IdentityId::system()).unwrap();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Command(&mut txn), "test").unwrap().unwrap();
	let series = catalog
		.find_series_by_name(&mut Transaction::Command(&mut txn), namespace.id(), name)
		.unwrap()
		.unwrap();
	let times = catalog
		.list_column_blocks_for_series(&mut Transaction::Command(&mut txn), series.id)
		.unwrap()
		.into_iter()
		.map(|block| block.newest_time)
		.collect();
	txn.rollback().unwrap();
	times
}

#[test]
fn a_sealed_block_older_than_the_floor_is_dropped_and_a_newer_one_stays() {
	// The sweep must judge each block by its own newest time, otherwise one old block takes its neighbours with it.
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create series test::s { k: int64, v: int32 } WITH { time: processing, key: k, row: { ttl: 1h } }");
	seal_block(&test, "s", 0, test.mock_clock().now());
	age_past_ttl(&test);
	let now = test.mock_clock().now();
	seal_block(&test, "s", 5, now);

	let mut state = EvictorState::default();
	tick_now(&test, &mut state, LifecycleClass::RowTtl);

	assert_eq!(block_times(&test, "s"), vec![now]);
}
