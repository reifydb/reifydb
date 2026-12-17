// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod chunks;
mod dml;
mod pair;
mod pool;
mod prune;

use std::{
	future::Future,
	pin::pin,
	sync::Arc,
	task::{Context, Poll, Waker},
};

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog::{catalog::Catalog, store::column_block::create::ColumnBlockToCreate};
use reifydb_core::{
	execution::ExecutionResult,
	interface::{
		catalog::{column_block::ColumnBlockSource, config::ConfigKey, series::Series},
		resolved::buffer::ResolvedSeries,
	},
	util::ioc::IocContainer,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_extension::block_encoding::registry::BlockEncodings;
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::{
	context::{RuntimeContext, clock::Clock, spawner::Spawner},
	sleep::ClockSleeper,
};
use reifydb_store_column::{
	compress::Compressor,
	device::BlockFileKey,
	native::{ColumnWriter, NativeColumn},
	stats::build_column_stats,
	store::ColumnStore,
};
use reifydb_store_operator::store::OperatorStore;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::{interceptor::factory::InterceptorFactory, transaction::Transaction};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		datetime::DateTime,
		identity::IdentityId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_buffer::ByteBuffer;

use super::TieredSeriesScanNode;
use crate::{
	engine::{
		StandardEngine,
		run::{QueryRun, Step},
	},
	session::{AsyncSession, Session},
	vm::{
		services::EngineConfig,
		volcano::{
			query::{
				Next, QueryContext, QueryNode, WaitId,
				io::{IoRequest, IoSlot},
				query_budget,
				tests::pending::{pause_reads, pauses},
			},
			scan::{column_encode::compress_columns, series::SeriesScanNode},
		},
	},
};

const BATCH: u64 = 3;
const BLOCKS: [(u64, u64); 2] = [(1, 11), (11, 21)];
const LIVE: [u64; 4] = [21, 22, 23, 24];
const SCAN: &str = "FROM ns::s";

fn engine(store: ColumnStore) -> StandardEngine {
	// Every txn must share one store, so the seed txn only lends its store handles.
	let mut seed = create_test_admin_transaction();
	let (multi, single, event_bus) = (seed.multi.clone(), seed.single.clone(), seed.event_bus.clone());
	seed.rollback().unwrap();
	let routines = in_process_procedures_default(in_process_functions_default(Routines::builder())).configure();
	let engine = StandardEngine::new(
		multi,
		single,
		event_bus,
		InterceptorFactory::default(),
		Catalog::testing(),
		EngineConfig {
			runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
			routines,
			block_encodings: BlockEncodings::empty(),
			ioc: IocContainer::new().register(OperatorStore::testing_memory()).register(Arc::new(store)),
			auth_registry: Arc::new(AuthenticationRegistry::default()),
			sleeper: Arc::new(ClockSleeper::new(Clock::Real)),
			#[cfg(not(reifydb_single_threaded))]
			remote_registry: None,
		},
	);
	let setup = engine.admin_as(
		IdentityId::root(),
		"CREATE NAMESPACE ns; CREATE SERIES ns::s { k: uint64, value: int64 } WITH { key: k }",
		Params::None,
	);
	assert!(setup.is_ok(), "setup failed: {:?}", setup.error);
	engine
}

fn resolved(engine: &StandardEngine, tx: &mut Transaction<'_>) -> ResolvedSeries {
	let catalog = engine.catalog();
	let namespace = catalog.find_namespace_by_name(tx, "ns").unwrap().expect("namespace");
	let series = catalog.find_series_by_name(tx, namespace.id(), "s").unwrap().expect("series");
	let namespace = catalog.resolve_namespace(tx, series.namespace).unwrap();
	ResolvedSeries::new(Fragment::internal(series.name.clone()), namespace, series)
}

fn column(name: &str, ty: ValueType, cells: impl Iterator<Item = Value>) -> NativeColumn {
	let field_type = FieldType::from(ty.clone());
	let mut writer = ColumnWriter::new(&field_type);
	for cell in cells {
		writer.append_value(cell).unwrap();
	}
	NativeColumn {
		name: name.to_string(),
		ty,
		field_type,
		array: writer.finish(),
	}
}

fn seal(engine: &StandardEngine, store: &ColumnStore, series: &Series, keys: (u64, u64)) {
	// Rows must be newest first, exactly as a seal writes them, otherwise the merge sees keys out of order.
	let stamp = || (keys.0..keys.1).rev().map(|key| Value::DateTime(DateTime::from_nanos(key as i64 * 1_000)));
	let columns = vec![
		column("k", ValueType::Uint64, (keys.0..keys.1).rev().map(Value::Uint64)),
		column("value", ValueType::Int64, (keys.0..keys.1).rev().map(|key| Value::Int64(key as i64 * 10))),
		column(SystemColumn::RowNumbers.name(), ValueType::Uint64, (keys.0..keys.1).rev().map(Value::Uint64)),
		column(SystemColumn::CreatedAt.name(), ValueType::DateTime, stamp()),
		column(SystemColumn::UpdatedAt.name(), ValueType::DateTime, stamp()),
		column(
			SystemColumn::CommitVersion.name(),
			ValueType::Uint64,
			(keys.0..keys.1).rev().map(|_| Value::Uint64(1)),
		),
	];
	let stats = build_column_stats(&columns, store.session()).unwrap();
	let data = compress_columns(columns, &Compressor::new(store.session().clone())).unwrap();
	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	let block = engine
		.catalog()
		.create_column_block(
			&mut admin,
			ColumnBlockToCreate {
				namespace: series.namespace,
				source: ColumnBlockSource::Series {
					series_id: series.id,
					partition: None,
					start: keys.0,
					end: keys.1,
				},
				row_count: keys.1 - keys.0,
				partition_values: Vec::new(),
				newest_updated_at: DateTime::from_nanos(keys.1 as i64 * 1_000),
				stats,
			},
		)
		.unwrap();
	store.write(&BlockFileKey::of(&block), &data).unwrap();
	admin.commit().unwrap();
}

fn tiered() -> StandardEngine {
	let store = ColumnStore::memory().unwrap();
	let engine = engine(store.clone());
	let mut query = engine.begin_query(IdentityId::root()).unwrap();
	let series = resolved(&engine, &mut Transaction::Query(&mut query)).def().clone();
	for keys in BLOCKS {
		seal(&engine, &store, &series, keys);
	}
	let live: Vec<String> = LIVE.iter().map(|key| format!("{{ k: {key}, value: {} }}", key * 10)).collect();
	let insert =
		engine.command_as(IdentityId::root(), &format!("INSERT ns::s [{}]", live.join(", ")), Params::None);
	assert!(insert.is_ok(), "insert failed: {:?}", insert.error);
	engine
}

fn scan(engine: &StandardEngine, oldest_first: bool) -> (Vec<Vec<Value>>, u64) {
	let mut query = engine.begin_query(IdentityId::root()).unwrap();
	let mut tx = Transaction::Query(&mut query);
	let series = resolved(engine, &mut tx);
	let services = engine.services();
	let context = Arc::new(QueryContext {
		memory: query_budget(&services),
		services,
		source: None,
		batch_size: BATCH,
		params: Params::None,
		symbols: SymbolTable::new(),
		identity: tx.identity(),
		statement: tx.context().statement,
		io: None,
	});
	let mut ctx = (*context).clone();
	let rows = SeriesScanNode::new(series, None, None, None, None, context).unwrap();
	let rows = match oldest_first {
		true => rows.oldest_first(),
		false => rows,
	};
	let mut node = TieredSeriesScanNode::new(rows);
	let mut out = Vec::new();
	let mut pending = 0;
	loop {
		match node.next(&mut tx, &mut ctx).unwrap() {
			Next::Row(row) => {
				out.push(node.layout().columns().iter().map(|column| row.value(column.slot)).collect())
			}
			Next::Pending(_) => pending += 1,
			Next::Done => break,
		}
	}
	(out, pending)
}

fn keys(rows: &[Vec<Value>]) -> Vec<Value> {
	rows.iter().map(|row| row[0].clone()).collect()
}

fn assert_paused_reads_resume(oldest_first: bool) {
	let engine = tiered();
	let (plain, plain_pending) = scan(&engine, oldest_first);
	assert_eq!(plain_pending, 0, "a scan without the seam must never pause");
	let mut want: Vec<Value> = (BLOCKS[0].0..=LIVE[LIVE.len() - 1]).map(Value::Uint64).collect();
	if !oldest_first {
		want.reverse();
	}
	assert_eq!(keys(&plain), want, "the fixture must read every sealed and live row in key order");
	let _pause = pause_reads();
	let (paused, pending) = scan(&engine, oldest_first);
	assert_eq!(pending, pauses(), "every injected read pause must surface as exactly one Pending");
	let windows = BLOCKS.iter().map(|(start, end)| (end - start).div_ceil(BATCH)).sum::<u64>();
	assert!(pending > windows, "only {pending} pauses for {windows} windows, so no window paused mid-fetch");
	assert_eq!(paused, plain, "a resumed block read lost, repeated or reordered rows");
}

#[test]
fn a_newest_first_tiered_scan_paused_at_every_chunk_read_matches_the_unpaused_scan() {
	// A pause that dropped the in-flight window or the popped merge row would change the rows.
	assert_paused_reads_resume(false);
}

#[test]
fn an_oldest_first_tiered_scan_paused_at_every_chunk_read_matches_the_unpaused_scan() {
	// The backward window must also move its remaining range only after the load succeeds.
	assert_paused_reads_resume(true);
}

fn batched() -> (StandardEngine, Arc<ColumnStore>) {
	// A batch of three splits each sealed block into several windows, so per-window pauses are countable.
	let engine = tiered();
	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	engine.catalog().set_config(&mut admin, ConfigKey::QueryRowBatchSize, Value::Uint16(BATCH as u16)).unwrap();
	admin.commit().unwrap();
	let store = engine.services().ioc.try_resolve::<Arc<ColumnStore>>().expect("column store");
	(engine, store)
}

fn windows() -> usize {
	BLOCKS.iter().map(|(start, end)| (end - start).div_ceil(BATCH)).sum::<u64>() as usize
}

fn user_rows(result: &ExecutionResult) -> Vec<Vec<Value>> {
	assert!(result.is_ok(), "scan failed: {:?}", result.error);
	result.frames
		.iter()
		.flat_map(|frame| frame.to_rows())
		.map(|row| {
			row.into_iter()
				.filter(|(name, _)| name == "k" || name == "value")
				.map(|(_, value)| value)
				.collect()
		})
		.collect()
}

fn inline(engine: &StandardEngine) -> Vec<Vec<Value>> {
	let mut query = engine.begin_query(IdentityId::root()).unwrap();
	let result = engine.executor().rql(&mut Transaction::Query(&mut query), SCAN, Params::None);
	let rows = user_rows(&result);
	let want = (BLOCKS[0].0..=LIVE[LIVE.len() - 1]).count();
	assert_eq!(rows.len(), want, "the inline path must read every sealed and live row");
	rows
}

fn next_wait(run: &mut QueryRun) -> Result<Vec<(WaitId, IoRequest)>, ExecutionResult> {
	match run.step() {
		Step::Wait(_) => Ok(run.requests()),
		Step::Done(result) => Err(result),
	}
}

fn drive(run: &mut QueryRun, mut serve: impl FnMut(&QueryRun, Vec<(WaitId, IoRequest)>)) -> (ExecutionResult, usize) {
	let mut waits = 0;
	loop {
		match next_wait(run) {
			Ok(requests) => {
				if !requests.is_empty() {
					waits += 1;
				}
				serve(run, requests);
			}
			Err(result) => return (result, waits),
		}
	}
}

fn host_read(store: &ColumnStore, request: &IoRequest) -> ByteBuffer {
	// Offset by one byte so the slot must realign host bytes before decoding.
	let handle = store.open(&request.block).unwrap().expect("sealed block");
	let bytes = handle.fetch(&request.read).unwrap();
	let mut raw = Vec::with_capacity(bytes.len() + 1);
	raw.push(0u8);
	raw.extend_from_slice(bytes.as_slice());
	ByteBuffer::from(raw).slice(1..)
}

fn block_on<F: Future>(future: F) -> (F::Output, usize) {
	let mut future = pin!(future);
	let mut cx = Context::from_waker(Waker::noop());
	let mut pending = 0;
	loop {
		match future.as_mut().poll(&mut cx) {
			Poll::Ready(output) => return (output, pending),
			Poll::Pending => pending += 1,
		}
	}
}

#[test]
fn a_sealed_scan_through_the_sync_driver_pauses_once_per_window_and_matches_the_inline_rows() {
	// A driver read that lost a window, or a window that paused per chunk or never, would change rows or the count.
	let (engine, _) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, waits) = drive(&mut run, |run, _| run.read_requests());
	assert_eq!(user_rows(&result), want, "the deferred reads lost, repeated or reordered rows");
	assert_eq!(waits, windows(), "every block window must pause exactly once with its chunk reads");
	let session = Session::trusted(engine.clone(), IdentityId::root()).query(SCAN, Params::None);
	assert_eq!(user_rows(&session), want, "the sync session must serve the reads it is handed");
}

#[test]
fn a_sealed_scan_through_the_async_session_serves_every_window_and_matches_the_inline_rows() {
	// An async driver that yielded without serving the requests would spin forever or lose the window.
	let (engine, _) = batched();
	let want = inline(&engine);
	let (result, _) = block_on(AsyncSession::trusted(engine, IdentityId::root()).query(SCAN, Params::None));
	assert_eq!(user_rows(&result), want, "the async session lost, repeated or reordered rows");
}

#[test]
fn an_expert_host_completing_its_own_misaligned_reads_in_reverse_order_gets_the_inline_rows() {
	// Completions keyed by wait id must not depend on order, and host bytes must be realigned before decode.
	let (engine, store) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, waits) = drive(&mut run, |run, requests| {
		for (id, request) in requests.into_iter().rev() {
			run.complete(id, Ok(host_read(&store, &request)));
		}
	});
	assert_eq!(user_rows(&result), want, "host-read bytes produced different rows");
	assert_eq!(waits, windows());
}

#[test]
fn a_read_error_completed_by_the_host_becomes_the_query_error() {
	// A failed chunk read swallowed at resume would return a scan with rows silently missing.
	let (engine, _) = batched();
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, waits) = drive(&mut run, |run, requests| {
		for (index, (id, request)) in requests.into_iter().enumerate() {
			let read = match index {
				0 => Err(ValueError(Box::new(Diagnostic {
					code: "TEST_IO_001".to_string(),
					message: "the device lost the chunk".to_string(),
					..Default::default()
				}))),
				_ => request.read(),
			};
			run.complete(id, read);
		}
	});
	assert_eq!(waits, 1, "the query must end at the first failed window");
	assert_eq!(result.error.expect("the read error must surface").0.code, "TEST_IO_001");
	assert!(result.frames.is_empty(), "a failed scan must not return partial rows");
}

#[test]
fn a_wait_left_incomplete_pauses_again_with_the_same_requests_and_loses_no_rows() {
	// A re-step that dropped, reissued or duplicated an outstanding read would spin or change the rows.
	let (engine, _) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let first = loop {
		let requests = next_wait(&mut run).expect("a sealed scan must pause");
		if !requests.is_empty() {
			break requests;
		}
	};
	let ids: Vec<WaitId> = first.iter().map(|(id, _)| *id).collect();
	assert!(ids.len() > 1, "the window must carry several chunk reads to complete some of them");
	let again = next_wait(&mut run).expect("an incomplete wait must pause again");
	assert_eq!(again.iter().map(|(id, _)| *id).collect::<Vec<_>>(), ids, "the same reads must stay open");
	let (last_id, last) = first.last().unwrap();
	run.complete(*last_id, last.read());
	let rest = next_wait(&mut run).expect("a partly completed wait must pause again");
	assert_eq!(rest.iter().map(|(id, _)| *id).collect::<Vec<_>>(), ids[..ids.len() - 1].to_vec());
	for (id, request) in rest {
		run.complete(id, request.read());
	}
	let (result, _) = drive(&mut run, |run, _| run.read_requests());
	assert_eq!(user_rows(&result), want, "re-stepping an incomplete wait lost or duplicated rows");
}

#[test]
fn a_sealed_scan_outside_a_query_run_reads_inline_and_never_pauses() {
	// Executor rql has no driver, so a deferred read there would panic on the unexpected pause.
	let (engine, _) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, _) = drive(&mut run, |run, _| run.read_requests());
	assert_eq!(want, user_rows(&result), "the inline path and the query run disagree");
	let mut admin = engine.begin_admin(IdentityId::root()).unwrap();
	let nested = engine.executor().rql(&mut Transaction::Admin(&mut admin), SCAN, Params::None);
	assert_eq!(user_rows(&nested), want, "tx rql over sealed blocks must read inline");
}

#[test]
fn a_misaligned_host_completion_is_realigned_to_the_block_alignment_before_decode() {
	// Decoding host bytes at a misaligned address is unsound for typed buffers, so the slot must realign them.
	let (engine, store) = batched();
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (_, request) = loop {
		let requests = next_wait(&mut run).expect("a sealed scan must pause");
		if let Some(first) = requests.into_iter().next() {
			break first;
		}
	};
	let reference = request.read().unwrap();
	assert!(reference.alignment().is_ptr_aligned(reference.as_ptr()));
	let misaligned = host_read(&store, &request);
	assert!(
		!reference.alignment().is_ptr_aligned(misaligned.as_ptr()),
		"the fixture must hand over misaligned bytes"
	);
	let slot = IoSlot::default();
	let id = slot.request(vec![request])[0];
	slot.complete(id, Ok(misaligned));
	let delivered = slot.take(&[id]).expect("a completed wait must be taken").remove(0).unwrap();
	assert!(reference.alignment().is_ptr_aligned(delivered.as_ptr()), "host bytes reached decode misaligned");
	assert_eq!(delivered.as_slice(), reference.as_slice(), "realigning must not change the bytes");
}
