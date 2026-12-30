// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(all(feature = "column", reifydb_target = "host"))]

mod os_threads;

use std::{
	collections::BTreeSet,
	path::{Path, PathBuf},
	sync::Arc,
};

use reifydb::SqliteConfig;
use reifydb_model::{execution::ExecutionResult, interface::catalog::column_block::ColumnBlock};
use reifydb_runtime::io::fs::{
	Len, Open, ReadDir, Unlink,
	memory::{MemoryFs, SECTOR_BYTES},
	testing::NoFaults as FsNoFaults,
};
use reifydb_store_column::{device::BlockFileKey, store::ColumnStore, testing::NoFaults};
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_testing::{
	db::TestDb,
	fixture::column::{
		CorruptReads, FsEvent, LyingSync, MEMORY_ROOT, SyncDirLog, TornWrites, block_path, memory_store,
	},
	prelude::*,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	params::Params,
	value::{duration::Duration, identity::IdentityId},
};

fn ticking() -> StorageConfig {
	StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_seal_delay: Duration::from_milliseconds(0).unwrap(),
		materialize: true,
		..StorageConfig::default()
	}
}

fn idle() -> StorageConfig {
	StorageConfig {
		series_tick_interval: Duration::from_seconds(3600).unwrap(),
		series_seal_delay: Duration::from_milliseconds(0).unwrap(),
		materialize: true,
		..StorageConfig::default()
	}
}

fn memory_db(store: ColumnStore) -> TestDb {
	TestDb::builder().running_clock().with_storage_config(ticking()).with_column_store(store).memory()
}

fn sqlite_db(path: &Path, config: StorageConfig, store: Option<ColumnStore>) -> TestDb {
	let builder = TestDb::builder().running_clock().with_storage_config(config);
	let builder = match store {
		Some(store) => builder.with_column_store(store),
		None => builder,
	};
	builder.sqlite(SqliteConfig::new(path))
}

fn create_series(db: &TestDb) {
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE SERIES test::s { k: uint64, id: int32, name: utf8 } WITH { key: k }");
}

fn insert_rows(db: &TestDb, ids: impl IntoIterator<Item = u64>) {
	let rows: Vec<String> = ids
		.into_iter()
		.map(|i| {
			format!(
				"{{k: {}, id: {}, name: \"{:x}\"}}",
				i,
				(i * 7919) % 100_003,
				i.wrapping_mul(2_654_435_761) % (1 << 32)
			)
		})
		.collect();
	db.command(&format!("INSERT test::s [{}]", rows.join(", ")));
}

fn series_blocks(db: &TestDb) -> Vec<ColumnBlock> {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), "s").expect("find series").expect("series");
	catalog.list_column_blocks_for_series(&mut tx, series.id).expect("list series blocks")
}

fn series_id(db: &TestDb) -> u64 {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	catalog.find_series_by_name(&mut tx, namespace.id(), "s").expect("find series").expect("series").id.number()
}

fn await_block(db: &TestDb, rows: u64) -> ColumnBlock {
	db.poll_until_advancing(
		|| series_blocks(db).into_iter().find(|block| block.row_count == rows),
		Duration::from_seconds(5).unwrap().to_std(),
	)
	.unwrap_or_else(|| panic!("no {rows}-row series block was committed within 5 seconds"))
}

fn column_query(db: &TestDb) -> ExecutionResult {
	db.engine().query_as(IdentityId::root(), "from test::s", Params::None)
}

fn row_count(result: &ExecutionResult) -> usize {
	result.result_sets.iter().map(|result_set| result_set.row_count()).sum()
}

fn assert_scan_fails_with_column_error(result: &ExecutionResult, what: &str) {
	let err = result.error.as_ref().unwrap_or_else(|| {
		panic!("{what} must fail the column scan, it returned {} rows instead", row_count(result))
	});
	assert!(
		err.code.starts_with("COL_"),
		"{what} must surface the column store error, got {}: {}",
		err.code,
		err.message
	);
	assert!(result.result_sets.is_empty(), "no partial result sets may accompany the error");
}

fn file_names(memory: &MemoryFs, dir: &Path) -> BTreeSet<u64> {
	memory.read_dir(dir)
		.expect("list the object folder")
		.into_iter()
		.map(|path| {
			let stem = path.file_stem().expect("block file has a name").to_string_lossy().to_string();
			stem.parse()
				.unwrap_or_else(|_| panic!("unexpected file in the object folder: {}", path.display()))
		})
		.collect()
}

#[test]
fn a_torn_block_write_fails_the_column_scan_instead_of_returning_rows() {
	// Otherwise the first sector of a block reads as the whole block after a power cut mid-write.
	let memory = MemoryFs::new();
	let db = memory_db(memory_store(memory.clone(), Arc::new(TornWrites), Arc::new(NoFaults)).expect("store"));
	create_series(&db);
	insert_rows(&db, 0..2000);
	let block = await_block(&db, 2000);
	let path = block_path(Path::new(MEMORY_ROOT), &BlockFileKey::of(&block));
	let len = memory.open(&path).expect("open block file").len().expect("block file length");
	assert!(len > SECTOR_BYTES as u64, "the block must span more than one sector, or the torn write loses nothing");

	assert_scan_fails_with_column_error(&column_query(&db), "a torn block");
}

#[test]
fn a_corrupt_block_read_fails_the_column_scan_instead_of_returning_rows() {
	// Otherwise flipped bits on a read decode as a block and the scan returns wrong rows.
	let db = memory_db(memory_store(MemoryFs::new(), Arc::new(CorruptReads), Arc::new(NoFaults)).expect("store"));
	create_series(&db);
	insert_rows(&db, 0..3);
	await_block(&db, 3);

	assert_scan_fails_with_column_error(&column_query(&db), "a corrupt read");
}

#[test]
fn a_cataloged_block_whose_file_is_gone_fails_the_scan_instead_of_reading_empty() {
	// Otherwise a lost file looks like an empty series.
	let memory = MemoryFs::new();
	let db = memory_db(memory_store(memory.clone(), Arc::new(FsNoFaults), Arc::new(NoFaults)).expect("store"));
	create_series(&db);
	insert_rows(&db, 0..3);
	let block = await_block(&db, 3);
	memory.unlink(&block_path(Path::new(MEMORY_ROOT), &BlockFileKey::of(&block))).expect("unlink block file");

	let result = column_query(&db);

	let err = result.error.as_ref().unwrap_or_else(|| {
		panic!("a missing block file must fail the scan, it returned {} rows instead", row_count(&result))
	});
	assert!(
		err.message.contains("is missing from the column store"),
		"unexpected error {}: {}",
		err.code,
		err.message
	);
	assert!(result.result_sets.is_empty(), "no partial result sets may accompany the error");
}

#[test]
fn an_honest_sync_keeps_a_committed_block_through_a_crash() {
	// Otherwise a missing file or folder fsync drops committed column data on power loss.
	let dir = tempfile::tempdir().expect("create test dir");
	let db_path = dir.path().join("db");
	let memory = MemoryFs::new();
	{
		let store = memory_store(memory.clone(), Arc::new(FsNoFaults), Arc::new(NoFaults)).expect("store");
		let mut db = sqlite_db(&db_path, ticking(), Some(store));
		create_series(&db);
		insert_rows(&db, 0..3);
		await_block(&db, 3);
		db.stop();
	}

	memory.crash();

	let store = memory_store(memory, Arc::new(FsNoFaults), Arc::new(NoFaults)).expect("store");
	let db = sqlite_db(&db_path, idle(), Some(store));
	let result = column_query(&db);
	assert!(result.error.is_none(), "a synced block must read after the crash: {:?}", result.error);
	assert_eq!(row_count(&result), 3, "every committed row must survive the crash");
}

#[test]
fn a_lying_sync_loses_the_block_and_the_scan_fails_instead_of_reading_empty() {
	// Otherwise the honest-sync test could pass because the crash dropped nothing.
	let dir = tempfile::tempdir().expect("create test dir");
	let db_path = dir.path().join("db");
	let memory = MemoryFs::new();
	{
		let store = memory_store(memory.clone(), Arc::new(LyingSync), Arc::new(NoFaults)).expect("store");
		let mut db = sqlite_db(&db_path, ticking(), Some(store));
		create_series(&db);
		insert_rows(&db, 0..3);
		await_block(&db, 3);
		db.stop();
	}

	memory.crash();

	let store = memory_store(memory, Arc::new(FsNoFaults), Arc::new(NoFaults)).expect("store");
	let db = sqlite_db(&db_path, idle(), Some(store));
	assert_scan_fails_with_column_error(&column_query(&db), "a block whose sync lied");
}

#[test]
fn the_root_is_synced_once_per_new_object_folder_and_the_object_folder_once_per_block() {
	// Otherwise a new folder entry is never made durable and a crash drops it with its files.
	let log = Arc::new(SyncDirLog::default());
	let store = memory_store(MemoryFs::new(), log.clone(), Arc::new(NoFaults)).expect("store");
	assert_eq!(log.paths(), vec![PathBuf::from("/")], "creating the root must sync its parent");

	let db = memory_db(store);
	create_series(&db);
	let object = PathBuf::from(MEMORY_ROOT).join(series_id(&db).to_string());
	insert_rows(&db, 0..1);
	await_block(&db, 1);
	assert_folder_syncs(&db, &log, &object);

	insert_rows(&db, 1..2);
	await_block(&db, 2);
	assert_folder_syncs(&db, &log, &object);
}

fn assert_folder_syncs(db: &TestDb, log: &SyncDirLog, object: &Path) {
	// The actor writes on its own thread, so a one-shot read can land between a create and its folder sync.
	let events = db
		.poll_until_advancing(
			|| {
				let events = log.events();
				settled(&events).then_some(events)
			},
			Duration::from_seconds(5).unwrap().to_std(),
		)
		.unwrap_or_else(|| {
			panic!(
				"every created block must have its folder synced and the root once per new folder: {:?}",
				log.events()
			)
		});
	let root = Path::new(MEMORY_ROOT);
	let folders = first_creates(&events);
	assert!(
		folders.iter().any(|(folder, _)| folder == object),
		"the series object folder must get a block: {events:?}"
	);
	let root_syncs: Vec<usize> = sync_indexes(&events, root);
	assert_eq!(
		root_syncs.len(),
		folders.len(),
		"the root must be synced exactly once per new object folder: {events:?}"
	);
	for (k, (folder, first)) in folders.iter().enumerate() {
		assert!(
			root_syncs[k] < *first,
			"the root must be synced before the first block of {folder:?}: {events:?}"
		);
		assert_eq!(
			sync_indexes(&events, folder).len(),
			creates_in(&events, folder),
			"the object folder must be synced once per block: {events:?}"
		);
	}
}

fn settled(events: &[FsEvent]) -> bool {
	let every_create_synced = events.iter().enumerate().all(|(i, event)| match event {
		FsEvent::Create(path) => events[i + 1..]
			.iter()
			.any(|later| *later == FsEvent::SyncDir(path.parent().unwrap().to_path_buf())),
		FsEvent::SyncDir(_) => true,
	});
	every_create_synced && sync_indexes(events, Path::new(MEMORY_ROOT)).len() == first_creates(events).len()
}

fn first_creates(events: &[FsEvent]) -> Vec<(PathBuf, usize)> {
	let mut folders: Vec<(PathBuf, usize)> = Vec::new();
	for (i, event) in events.iter().enumerate() {
		if let FsEvent::Create(path) = event {
			let folder = path.parent().unwrap().to_path_buf();
			if !folders.iter().any(|(seen, _)| *seen == folder) {
				folders.push((folder, i));
			}
		}
	}
	folders
}

fn sync_indexes(events: &[FsEvent], dir: &Path) -> Vec<usize> {
	events.iter()
		.enumerate()
		.filter(|(_, event)| matches!(event, FsEvent::SyncDir(path) if path == dir))
		.map(|(i, _)| i)
		.collect()
}

fn creates_in(events: &[FsEvent], dir: &Path) -> usize {
	events.iter().filter(|event| matches!(event, FsEvent::Create(path) if path.parent() == Some(dir))).count()
}
