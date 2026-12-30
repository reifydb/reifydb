// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use reifydb_engine_api::engine::StandardEngine;
use reifydb_testing::engine::TestAdminTransaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	params::Params,
	value::{Value, identity::IdentityId},
};

use super::{batched, block_on, drive, inline, user_rows, windows};
use crate::{
	engine::EngineInternals,
	session::{AsyncSession, Session},
	vm::volcano::query::tests::pool::readers,
};

const COPY: &str = "INSERT ns::t FROM ns::s";

fn target() -> (StandardEngine, TestAdminTransaction) {
	// Every test copies into a fresh table so a doubled or lost input row shows in the copied rows.
	let (engine, _, seed) = batched();
	let create =
		engine.admin_as(IdentityId::root(), "CREATE TABLE ns::t { k: uint64, value: int64 }", Params::None);
	assert!(create.is_ok(), "create failed: {:?}", create.error);
	(engine, seed)
}

fn copied(engine: &StandardEngine) -> Vec<Vec<Value>> {
	let mut query = engine.begin_query(IdentityId::root()).unwrap();
	let result = engine.executor().rql(&mut Transaction::Query(&mut query), "FROM ns::t", Params::None);
	user_rows(&result)
}

fn series_rows_by_key(engine: &StandardEngine) -> Vec<Vec<Value>> {
	// The series scans newest first while the table keeps insert order, so rows compare by key.
	let mut rows = inline(engine);
	rows.sort_by_key(|row| row[0].clone());
	rows
}

fn tx_rql_copy() -> Vec<Vec<Value>> {
	let (engine, _seed) = target();
	let mut admin = engine.begin_admin(IdentityId::root()).unwrap();
	let result = engine.executor().rql(&mut Transaction::Admin(&mut admin), COPY, Params::None);
	assert!(result.is_ok(), "tx rql copy failed: {:?}", result.error);
	admin.commit().unwrap();
	copied(&engine)
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
#[test]
fn an_async_dml_over_sealed_rows_reads_every_chunk_on_the_pool_and_copies_the_sync_rows() {
	// A DML input read on the polling thread would stall its executor, and a lost or extra read would change rows.
	let (counted, _seed) = target();
	let mut run = counted.begin_command_run(IdentityId::root(), COPY, Params::None);
	let mut requested = 0;
	let (result, _) = drive(&mut run, |run, requests| {
		requested += requests.len();
		run.read_requests();
	});
	assert!(result.is_ok(), "the counted copy failed: {:?}", result.error);
	assert!(requested > 0, "a DML input under a query run must hand its sealed reads to the driver");
	let want = tx_rql_copy();
	let (engine, _seed) = target();
	let (result, _) =
		block_on(AsyncSession::trusted(engine.clone(), IdentityId::root()).command(COPY, Params::None));
	assert!(result.is_ok(), "the async copy failed: {:?}", result.error);
	assert_eq!(copied(&engine), want, "pool reads lost, repeated or reordered DML input rows");
	let readers = readers();
	assert_eq!(readers.len(), requested, "every planned chunk read of the DML input must run on the pool once");
	let poller = thread::current().id();
	assert!(readers.iter().all(|reader| *reader != poller), "a DML input read ran on the polling thread");
}

#[test]
fn a_sync_dml_over_sealed_rows_pauses_once_per_window_and_copies_the_tx_rql_rows() {
	// A DML input that read inline under a run, or paused per chunk, would change the wait count or the rows.
	let want = tx_rql_copy();
	assert_eq!(want, series_rows_by_key(&target().0), "the copy must hold every sealed and live row of the series");
	let (engine, _seed) = target();
	let mut run = engine.begin_command_run(IdentityId::root(), COPY, Params::None);
	let (result, waits) = drive(&mut run, |run, _| run.read_requests());
	assert!(result.is_ok(), "the driven copy failed: {:?}", result.error);
	assert_eq!(waits, windows(), "every block window of the DML input must pause exactly once");
	assert_eq!(copied(&engine), want, "the deferred DML input reads lost, repeated or reordered rows");
	let (engine, _seed) = target();
	let session = Session::trusted(engine.clone(), IdentityId::root()).command(COPY, Params::None);
	assert!(session.is_ok(), "the session copy failed: {:?}", session.error);
	assert_eq!(copied(&engine), want, "the sync session must serve the DML input reads it is handed");
	assert!(readers().is_empty(), "the sync session must never hand DML input reads to the pool");
}

#[test]
fn a_dml_through_tx_rql_over_sealed_rows_reads_inline_and_never_pauses() {
	// Executor rql has no driver, so a deferred DML input read there would fail on the unexpected pause.
	let want = series_rows_by_key(&target().0);
	assert_eq!(tx_rql_copy(), want, "tx rql DML over sealed blocks must read inline and copy every row");
}
