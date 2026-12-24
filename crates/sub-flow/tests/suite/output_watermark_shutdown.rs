// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! An output watermark published inside the sweep interval reaches disk because graceful shutdown sweeps once
//! in the quiet window between the commit log drain and the single-store flush. The registry itself has no
//! running-flow observable - a hydrated entry resolves as withheld until its producer republishes - so
//! this suite reads the persisted keys directly rather than through the query surface.

use std::{path::Path, sync::Arc};

use reifydb::{
	SqliteConfig,
	core::interface::store::SingleVersionRange,
	model::{common::CommitVersion, key::output_watermark::OutputWatermarkKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(10);
const SCAN_BATCH: u64 = 1024;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn open(path: &Path) -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f).sqlite(SqliteConfig::new(path))
}

fn declare(db: &TestDb) {
	db.admin("CREATE NAMESPACE fsd");
	db.admin("CREATE TABLE fsd::src { id: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE DEFERRED VIEW fsd::out { id: int32, v: int32, ts: datetime } AS { FROM fsd::src }");
}

/// The stamp is the trailing eight big-endian bytes of the output watermark value; only the version is read
/// here because the output watermark instant says nothing about which sweep wrote it.
fn persisted_stamps(db: &TestDb) -> Vec<CommitVersion> {
	let store = db.engine().single().read_store();
	let batch = SingleVersionRange::range_batch(
		&store,
		&system_ctx(),
		OutputWatermarkKey::full_scan().encode(),
		SCAN_BATCH,
	)
	.expect("scan the output watermark keyspace");
	batch.items
		.iter()
		.filter_map(|row| {
			let bytes = row.bytes.as_slice();
			(bytes.len() == 16).then(|| CommitVersion(u64::from_be_bytes(bytes[8..].try_into().unwrap())))
		})
		.collect()
}

#[test]
fn a_output_watermark_published_after_the_last_sweep_survives_a_graceful_shutdown() {
	// Every earlier sweep stamped at or below `before`, so a stamp above it can only have been written on the way
	// out.
	temp_dir(|dir| {
		let path = dir.join("output_watermark_shutdown.reifydb");

		let before;
		{
			let mut db = open(&path);
			declare(&db);

			db.command(r#"INSERT fsd::src [{ id: 1, v: 5, ts: "2026-01-01T00:00:00Z" }]"#);
			db.await_row_count_advancing("FROM fsd::out", 1, TIMEOUT);

			before = db.engine().current_version().expect("read the current commit version");

			db.command(r#"INSERT fsd::src [{ id: 2, v: 7, ts: "2026-01-01T00:00:10Z" }]"#);
			db.await_all_flows_advancing(TIMEOUT);

			db.stop();
		}

		let mut db = open(&path);
		let stamps = persisted_stamps(&db);

		assert!(
			stamps.iter().any(|at| *at > before),
			"an output watermark stamped above {:?} must be on disk after a graceful shutdown; found {:?}",
			before,
			stamps
		);

		db.stop();
		Ok(())
	})
	.unwrap();
}
