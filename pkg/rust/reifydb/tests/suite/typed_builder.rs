// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{Database, EmbeddedBuilder, Engine, Params, SqliteConfig, WalMode, embedded};
use reifydb_codec::result_set::ResultSet;
use reifydb_store_operator::store::{OperatorStoreImpl, operator_impl_of};
use reifydb_testing::tempdir::temp_dir;

fn shared<E: Engine>(builder: EmbeddedBuilder<E>) -> EmbeddedBuilder<E> {
	// One helper must configure both chains, otherwise downstream code would fork per engine.
	builder.with_fast_shutdown().with_wal(|wal| wal.mode(WalMode::default()))
}

fn rows(db: &Database) -> usize {
	let result_sets: Vec<ResultSet> = db.query_as_root("FROM app::t", Params::None).expect("read the table");
	result_sets.iter().map(|result_set| result_set.row_count()).sum()
}

fn seed(db: &Database) {
	db.admin_as_root("CREATE NAMESPACE app", Params::None).expect("create namespace");
	db.admin_as_root("CREATE TABLE app::t { id: int32 }", Params::None).expect("create table");
	db.command_as_root("INSERT app::t [{ id: 1 }, { id: 2 }]", Params::None).expect("insert");
}

#[test]
fn the_memory_chain_opens_and_round_trips_a_write() {
	// The memory chain must reach a working store, so a write is readable in the same database.
	let db = shared(embedded::memory()).build().expect("memory database must build");
	seed(&db);
	assert_eq!(rows(&db), 2, "the memory database must return both inserted rows");
}

#[test]
fn the_memory_chain_keeps_operator_state_memory_only_and_the_sqlite_chain_buffers_to_disk() {
	// The engine alone must pick the variant, otherwise a memory database could open an operator tier it never
	// cleans up.
	let memory = shared(embedded::memory()).build().expect("memory database must build");
	assert!(
		matches!(operator_impl_of(&memory.engine().operator_state()), OperatorStoreImpl::MemoryOnly(_)),
		"the memory chain must build a memory only operator store"
	);
	temp_dir(|path| {
		let db = shared(embedded::sqlite(SqliteConfig::new(path.join("db"))))
			.build()
			.expect("sqlite database must build");
		assert!(
			matches!(operator_impl_of(&db.engine().operator_state()), OperatorStoreImpl::BufferedDisk(_)),
			"the sqlite chain must build a buffered disk operator store"
		);
		Ok(())
	})
	.expect("temp dir must succeed");
}

#[test]
fn the_sqlite_chain_opens_sqlite_files_and_keeps_writes_across_a_reopen() {
	// The sqlite chain must open the on-disk stores, otherwise a reopen would lose every row.
	temp_dir(|path| {
		{
			let mut db = shared(embedded::sqlite(SqliteConfig::new(path.join("db"))))
				.build()
				.expect("fresh sqlite database must build");
			seed(&db);
			assert_eq!(rows(&db), 2, "the sqlite database must return both inserted rows");
			db.stop().expect("stop the sqlite database");
		}
		for store in ["multi.db", "single.db", "operator.db"] {
			assert!(path.join("db").join(store).exists(), "the sqlite chain must create {store}");
		}
		let db = shared(embedded::sqlite(SqliteConfig::new(path.join("db"))))
			.build()
			.expect("sqlite database must reopen");
		assert_eq!(rows(&db), 2, "the reopened sqlite database must still hold both rows");
		Ok(())
	})
	.expect("temp dir must succeed");
}
