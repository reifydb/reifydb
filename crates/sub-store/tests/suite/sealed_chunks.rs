// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(all(feature = "column", reifydb_target = "host"))]

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::take,
	ops::Range,
	sync::Arc,
};

use reifydb::testing::db::{TestDb, poll_until};
use reifydb_core::interface::catalog::{column_block::ColumnBlock, config::ConfigKey};
use reifydb_runtime::{
	io::fs::{
		memory::MemoryFs,
		testing::{FileId, ReadOutcome, TestingHooks},
	},
	sync::mutex::Mutex,
};
use reifydb_store_column::{device::BlockFileKey, store::ColumnStore, testing::NoFaults};
use reifydb_sub_store::subsystem::StorageConfig;
use reifydb_test_harness::{
	block_encoding::{DELTA, DeltaEncoding},
	fixture::column::memory_store,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{Value, duration::Duration, identity::IdentityId};

const SEALED: u64 = 20_000;
const BATCH: u64 = 2_000;
const QUERY_BYTES: u64 = 64 << 20;
const CHUNK_START: u64 = SEALED - 1 - 8_192;

type Row = (u64, i64);

#[derive(Default)]
struct ReadLog(Mutex<Vec<(u64, u64)>>);

impl ReadLog {
	fn take(&self) -> Vec<(u64, u64)> {
		take(&mut *self.0.lock())
	}
}

impl TestingHooks for ReadLog {
	fn on_pread(&self, _file: FileId, offset: u64, len: usize) -> ReadOutcome {
		self.0.lock().push((offset, len as u64));
		ReadOutcome::Clean
	}
}

struct Sealed {
	db: TestDb,
	store: ColumnStore,
	log: Arc<ReadLog>,
	block: ColumnBlock,
}

fn value_of(k: u64) -> i64 {
	((k * 7_919) % 1_009) as i64 - 504
}

fn sealed(with: &str) -> Sealed {
	// The clock must stay frozen, otherwise the open bucket's row seals too.
	let log = Arc::new(ReadLog::default());
	let store = memory_store(MemoryFs::new(), log.clone(), Arc::new(NoFaults)).expect("store");
	let config = StorageConfig {
		series_tick_interval: Duration::from_milliseconds(50).unwrap(),
		series_bucket_width: SEALED,
		series_seal_delay: Duration::from_milliseconds(500).unwrap(),
		materialize: true,
		..StorageConfig::default()
	};
	let column_store = store.clone();
	let db = TestDb::builder().memory(|builder| {
		builder.with_storage_config(config)
			.with_column_store(column_store)
			.with_block_encodings(|encodings| encodings.register(DELTA, DeltaEncoding::new))
	});
	let engine = db.engine();
	let mut admin = engine.begin_admin(IdentityId::system()).expect("begin admin");
	engine.catalog()
		.set_config(&mut admin, ConfigKey::QueryBytes, Value::Uint64(QUERY_BYTES))
		.expect("query bytes");
	admin.commit().expect("commit config");
	db.admin("CREATE NAMESPACE test");
	db.admin(&format!("CREATE SERIES test::s {{ k: uint64, value: int64 }} WITH {{ {with} }}"));
	for start in (0..=SEALED).step_by(BATCH as usize) {
		let rows: Vec<String> = (start..(start + BATCH).min(SEALED + 1))
			.map(|k| format!("{{ k: {k}, value: {} }}", value_of(k)))
			.collect();
		db.command(&format!("INSERT test::s [{}]", rows.join(", ")));
	}
	let block = poll_until(
		|| {
			db.progress().store().expect("materialization registers a store trigger").run();
			blocks(&db).into_iter().find(|block| block.row_count == SEALED)
		},
		Duration::from_seconds(30).unwrap().to_std(),
	)
	.expect("the closed bucket never sealed");
	Sealed {
		db,
		store,
		log,
		block,
	}
}

fn blocks(db: &TestDb) -> Vec<ColumnBlock> {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut txn = engine.begin_query(IdentityId::system()).expect("begin query");
	let mut tx = Transaction::Query(&mut txn);
	let namespace = catalog.find_namespace_by_name(&mut tx, "test").expect("find namespace").expect("namespace");
	let series = catalog.find_series_by_name(&mut tx, namespace.id(), "s").expect("find series").expect("series");
	catalog.list_column_blocks_for_series(&mut tx, series.id).expect("list series blocks")
}

impl Sealed {
	fn chunks(&self) -> BTreeMap<(u64, u64), (String, usize)> {
		let handle = self.store.open(&BlockFileKey::of(&self.block)).unwrap().expect("sealed block file");
		let schema = handle.read_rows(None, 0..0).unwrap().schema;
		let mut chunks = BTreeMap::new();
		for (name, _, _) in schema.iter() {
			let stats = handle.find_chunk_stats(name).unwrap();
			let edges: Vec<_> = stats.iter().map(|chunk| chunk.rows.clone()).collect();
			assert_eq!(
				edges,
				vec![0..8_192, 8_192..16_384, 16_384..20_000],
				"{name} must seal into aligned chunks"
			);
			for read in handle.plan_rows(Some(&[name.as_str()]), 0..SEALED as usize).unwrap() {
				chunks.insert((read.offset, read.len), (name.clone(), read.chunk));
			}
		}
		chunks
	}

	fn read(&self, rql: &str) -> (Vec<Row>, BTreeSet<(String, usize)>) {
		let chunks = self.chunks();
		self.log.take();
		let rows = self
			.db
			.query(rql)
			.iter()
			.flat_map(|frame| frame.to_rows())
			.map(|row| {
				let find = |name: &str| {
					row.iter().find(|(column, _)| column == name).map(|(_, value)| value.clone())
				};
				match (find("k"), find("value")) {
					(Some(Value::Uint64(k)), Some(Value::Int64(value))) => (k, value),
					other => panic!("unexpected row {other:?}"),
				}
			})
			.collect();
		let touched = self.log.take().into_iter().filter_map(|read| chunks.get(&read).cloned()).collect();
		(rows, touched)
	}
}

fn expected(keys: impl Iterator<Item = u64>) -> Vec<Row> {
	let mut rows: Vec<Row> = keys.map(|k| (k, value_of(k))).collect();
	rows.sort_by(|left, right| right.0.cmp(&left.0));
	rows
}

fn assert_one_middle_chunk(sealed: &Sealed, rql: &str, keys: Range<u64>) {
	let (all, every) = sealed.read("from test::s");
	assert_eq!(all, expected(0..SEALED + 1), "the unpruned scan must return every written row");
	let columns: BTreeSet<&String> = every.iter().map(|(name, _)| name).collect();
	assert!(every.iter().any(|(_, chunk)| *chunk == 2), "the unpruned scan must read the last chunk too");
	let (rows, touched) = sealed.read(rql);
	let mut want: Vec<Row> = all.into_iter().filter(|(k, _)| keys.contains(k)).collect();
	want.sort_by(|left, right| right.0.cmp(&left.0));
	assert_eq!(rows, want, "{rql}");
	let middle: BTreeSet<(String, usize)> = columns.into_iter().map(|name| (name.clone(), 1)).collect();
	assert_eq!(touched, middle, "{rql} must read exactly the middle chunk of every column it reads");
}

#[test]
fn a_filter_keeping_one_chunk_of_a_real_seal_reads_one_chunk_per_column_and_the_unpruned_rows() {
	// A real seal must write several chunks per column, otherwise chunk pruning never fires.
	let sealed = sealed("key: k");
	assert_one_middle_chunk(&sealed, "from test::s filter { k >= 5000 and k < 6000 }", 5_000..6_000);
}

#[test]
fn a_delta_series_decodes_windows_at_just_after_and_across_a_chunk_start_from_that_chunk_alone() {
	// A delta chain must restart at each chunk start, otherwise every later row decodes from the wrong base.
	let sealed = sealed("key: k, column: { encoding: { delta: { column: value } } }");
	assert_one_middle_chunk(&sealed, "from test::s filter { k >= 5000 and k < 6000 }", 5_000..6_000);
	for (low, high) in
		[(CHUNK_START - 2, CHUNK_START), (CHUNK_START - 3, CHUNK_START - 1), (CHUNK_START - 1, CHUNK_START + 2)]
	{
		let rql = format!("from test::s filter {{ k >= {low} and k <= {high} }}");
		let (rows, _) = sealed.read(&rql);
		assert_eq!(rows, expected(low..high + 1), "{rql}");
	}
}
