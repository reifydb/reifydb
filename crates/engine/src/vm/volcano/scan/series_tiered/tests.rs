// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog::{catalog::Catalog, store::column_block::create::ColumnBlockToCreate};
use reifydb_core::{
	interface::{
		catalog::{column_block::ColumnBlockSource, series::Series},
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
	store::ColumnStore,
};
use reifydb_store_operator::store::OperatorStore;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::{interceptor::factory::InterceptorFactory, transaction::Transaction};
use reifydb_value::{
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

use super::TieredSeriesScanNode;
use crate::{
	engine::StandardEngine,
	vm::{
		services::EngineConfig,
		volcano::{
			query::{
				Next, QueryContext, QueryNode, query_budget,
				tests::pending::{pause_reads, pauses},
			},
			scan::{column_encode::compress_columns, series::SeriesScanNode},
		},
	},
};

const BATCH: u64 = 3;
const BLOCKS: [(u64, u64); 2] = [(1, 11), (11, 21)];
const LIVE: [u64; 4] = [21, 22, 23, 24];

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
