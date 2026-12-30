// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, ops::Range, sync::Arc};

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog_api::catalog::column_block::ColumnBlockToCreate;
use reifydb_catalog_impl::testing_catalog;
use reifydb_core::util::ioc::IocContainer;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	execution::ExecutionResult,
	interface::catalog::{column_block::ColumnBlockSource, config::ConfigKey, series::Series},
};
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::compiler::Compiler;
use reifydb_runtime::{
	context::{RuntimeContext, clock::Clock, spawner::Spawner},
	sleep::ClockSleeper,
};
use reifydb_store_column::{
	block::BlockData,
	compress::Compressor,
	device::BlockFileKey,
	encode::{compress_columns, encode_series_block},
	native::NativeColumn,
	stats::build_column_stats,
	store::ColumnStore,
};
use reifydb_store_column_api::block_encoding::registry::BlockEncodings;
use reifydb_store_operator::{config::MemoryOnlyConfig, store::memory_only_operator_store};
use reifydb_testing::{
	block_encoding::{DELTA, DeltaEncoding},
	engine::{TestAdminTransaction, create_test_admin_transaction},
};
use reifydb_transaction_api::{interceptor::factory::InterceptorFactory, transaction::Transaction};
use reifydb_value::{
	params::Params,
	value::{Value, datetime::DateTime, identity::IdentityId, system_columns::SystemColumn, value_type::ValueType},
};
use vortex_array::ArrayRef;

use super::{
	column, drive,
	pair::{PAIR, PairEncoding},
};
use crate::{engine::EngineInternals, new_engine, vm::services::EngineConfig};

const BLOCKS: [(u64, u64); 3] = [(100, 110), (110, 120), (120, 130)];
const LIVE: Range<u64> = 130..134;
const EPOCH_SECONDS: i64 = 1_767_225_600;
const KEY_CHUNK: usize = 4;
const TIME_CHUNK: usize = 3;
const VALUE_CHUNK: usize = 5;

pub(crate) fn at(key: u64) -> DateTime {
	DateTime::from_nanos((EPOCH_SECONDS + key as i64) * 1_000_000_000)
}

fn literal(key: u64) -> String {
	format!("@2026-01-01T00:{:02}:{:02}Z", key / 60, key % 60)
}

pub(crate) fn chain(encoding: Option<&str>) -> (StandardEngine, ColumnStore, TestAdminTransaction) {
	// Every txn must share one store, so the seed txn only lends its store handles.
	let store = ColumnStore::memory().unwrap();
	let mut seed = create_test_admin_transaction();
	let (multi, single, event_bus) = (seed.multi.clone(), seed.single.clone(), seed.event_bus.clone());
	seed.rollback().unwrap();
	let routines = in_process_procedures_default(in_process_functions_default(Routines::builder())).configure();
	let encodings = BlockEncodings::builder()
		.register(DELTA, DeltaEncoding::new)
		.register(PAIR, || PairEncoding)
		.configure();
	let engine = new_engine(
		multi,
		single,
		event_bus,
		InterceptorFactory::default(),
		testing_catalog(),
		EngineConfig {
			compiler: Compiler::shared,
			runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
			routines,
			block_encodings: encodings,
			ioc: IocContainer::new()
				.register(memory_only_operator_store(MemoryOnlyConfig {}))
				.register(Arc::new(store.clone())),
			auth_registry: Arc::new(AuthenticationRegistry::default()),
			sleeper: Arc::new(ClockSleeper::new(Clock::Real)),
			#[cfg(not(reifydb_single_threaded))]
			remote_registry: None,
		},
	);
	let with = match encoding {
		None => "key: block_number".to_string(),
		Some(name) => format!("key: block_number, column: {{ encoding: {{ {name}: {{ column: value }} }} }}"),
	};
	let ddl = format!(
		"CREATE NAMESPACE ns; CREATE SERIES ns::chain {{ block_number: uint64, block_time: datetime, value: int64 }} WITH {{ {with} }}"
	);
	let setup = engine.admin_as(IdentityId::root(), &ddl, Params::None);
	assert!(setup.is_ok(), "setup failed: {:?}", setup.error);
	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	engine.catalog().set_config(&mut admin, ConfigKey::QueryRowBatchSize, Value::Uint16(3)).unwrap();
	admin.commit().unwrap();
	(engine, store, seed)
}

fn series(engine: &StandardEngine) -> Series {
	let mut query = engine.begin_query(IdentityId::root()).unwrap();
	let mut tx = Transaction::Query(&mut query);
	let catalog = engine.catalog();
	let namespace = catalog.find_namespace_by_name(&mut tx, "ns").unwrap().expect("namespace");
	catalog.find_series_by_name(&mut tx, namespace.id(), "chain").unwrap().expect("series")
}

fn chain_columns(keys: (u64, u64)) -> Vec<NativeColumn> {
	// Rows must be newest first, exactly as a seal writes them, otherwise the merge sees keys out of order.
	let newest = || (keys.0..keys.1).rev();
	let stamp = || newest().map(|key| Value::DateTime(DateTime::from_nanos(key as i64 * 1_000)));
	vec![
		column("block_number", ValueType::Uint64, newest().map(Value::Uint64)),
		column("block_time", ValueType::DateTime, newest().map(|key| Value::DateTime(at(key)))),
		column("value", ValueType::Int64, newest().map(|key| Value::Int64(key as i64 * 10))),
		column(SystemColumn::RowNumbers.name(), ValueType::Uint64, newest().map(Value::Uint64)),
		column(SystemColumn::Time.name(), ValueType::DateTime, stamp()),
		column(SystemColumn::CommitVersion.name(), ValueType::Uint64, newest().map(|_| Value::Uint64(1))),
	]
}

fn rechunk(mut data: BlockData) -> BlockData {
	// Each column gets its own chunk width, so chunk edges never line up across columns.
	for (name, width) in [("block_number", KEY_CHUNK), ("block_time", TIME_CHUNK), ("value", VALUE_CHUNK)] {
		let Some((index, _)) = data.column_by_name(name) else {
			continue;
		};
		let whole: ArrayRef = data.columns[index].chunks.remove(0);
		assert!(data.columns[index].chunks.is_empty(), "the compressor must write one chunk to split");
		let rows = whole.len();
		data.columns[index].chunks = (0..rows)
			.step_by(width)
			.map(|start| whole.slice(start..(start + width).min(rows)).unwrap())
			.collect();
	}
	data
}

fn anchored(columns: Vec<NativeColumn>, encode: impl Fn(Vec<NativeColumn>) -> BlockData) -> BlockData {
	// Encoded chunks must each start at an anchor, so every KEY_CHUNK rows are encoded on their own as a seal does.
	let rows = columns[0].array.len();
	let parts: Vec<BlockData> = (0..rows)
		.step_by(KEY_CHUNK)
		.map(|start| {
			let end = (start + KEY_CHUNK).min(rows);
			encode(columns
				.iter()
				.map(|column| NativeColumn {
					name: column.name.clone(),
					ty: column.ty.clone(),
					field_type: column.field_type.clone(),
					array: column.array.slice(start..end).unwrap(),
				})
				.collect())
		})
		.collect();
	let mut whole = parts[0].clone();
	whole.columns.iter_mut().for_each(|column| column.chunks.clear());
	for part in parts {
		for (column, piece) in whole.columns.iter_mut().zip(part.columns) {
			column.chunks.extend(piece.chunks);
		}
	}
	whole
}

fn seal_chain(engine: &StandardEngine, store: &ColumnStore, keys: (u64, u64)) {
	seal_with(engine, store, keys, |series, columns, compressor| match &series.encoding {
		None => rechunk(compress_columns(columns, compressor).unwrap()),
		Some(encoding) => anchored(columns, |part| {
			encode_series_block(part, series, encoding, &engine.services().block_encodings, compressor)
				.unwrap()
		}),
	});
}

pub(crate) fn seal_with(
	engine: &StandardEngine,
	store: &ColumnStore,
	keys: (u64, u64),
	build: impl FnOnce(&Series, Vec<NativeColumn>, &Compressor) -> BlockData,
) -> BlockFileKey {
	let series = series(engine);
	let columns = chain_columns(keys);
	let stats = build_column_stats(&columns, store.session()).unwrap();
	let compressor = Compressor::new(store.session().clone());
	let data = build(&series, columns, &compressor);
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
				newest_time: DateTime::from_nanos(keys.1 as i64 * 1_000),
				stats,
			},
		)
		.unwrap();
	let key = BlockFileKey::of(&block);
	store.write(&key, &data).unwrap();
	admin.commit().unwrap();
	key
}

fn insert(engine: &StandardEngine, keys: impl Iterator<Item = u64>, value: impl Fn(u64) -> i64) {
	let rows: Vec<String> = keys
		.map(|key| format!("{{ block_number: {key}, block_time: {}, value: {} }}", literal(key), value(key)))
		.collect();
	let rql = format!("INSERT ns::chain [{}]", rows.join(", "));
	let result = engine.command_as(IdentityId::root(), &rql, Params::None);
	assert!(result.is_ok(), "insert failed: {:?}", result.error);
}

fn sealed_chain(encoding: Option<&str>) -> (StandardEngine, TestAdminTransaction) {
	let (engine, store, seed) = chain(encoding);
	for keys in BLOCKS {
		seal_chain(&engine, &store, keys);
	}
	insert(&engine, LIVE, |key| key as i64 * 10);
	(engine, seed)
}

pub(crate) type ChainRow = (u64, DateTime, i64);

pub(crate) struct Scanned {
	pub(crate) rows: Vec<ChainRow>,
	pub(crate) reads: usize,
	blocks: BTreeSet<(u64, u64)>,
}

fn chain_rows(result: &ExecutionResult) -> Vec<ChainRow> {
	let mut rows = Vec::new();
	for result_set in &result.result_sets {
		for row in result_set.to_rows() {
			let find = |name: &str| {
				row.iter().find(|(column, _)| column == name).map(|(_, value)| value.clone())
			};
			match (find("block_number"), find("block_time"), find("value")) {
				(Some(Value::Uint64(key)), Some(Value::DateTime(time)), Some(Value::Int64(value))) => {
					rows.push((key, time, value))
				}
				other => panic!("unexpected row shape {other:?}"),
			}
		}
	}
	rows
}

pub(crate) fn scan(engine: &StandardEngine, rql: &str) -> Scanned {
	let mut run = engine.begin_query_run(IdentityId::root(), rql, Params::None);
	let mut reads = 0;
	let mut blocks = BTreeSet::new();
	let (result, _) = drive(&mut run, |run, requests| {
		reads += requests.len();
		blocks.extend(requests.iter().map(|(_, request)| (request.block.dir, request.block.name)));
		run.read_requests();
	});
	assert!(result.is_ok(), "{rql} failed: {:?}", result.error);
	Scanned {
		rows: chain_rows(&result),
		reads,
		blocks,
	}
}

fn oracle(engine: &StandardEngine, keep: impl Fn(&ChainRow) -> bool) -> Vec<ChainRow> {
	scan(engine, "FROM ns::chain").rows.into_iter().filter(|row| keep(row)).collect()
}

#[test]
fn a_block_time_filter_opens_only_the_block_its_window_overlaps_and_keeps_every_row() {
	// A time window inside one sealed block must leave the other blocks unread and return the unpruned rows.
	let (engine, _seed) = sealed_chain(None);
	let rql =
		format!("FROM ns::chain FILTER {{ block_time >= {} and block_time < {} }}", literal(113), literal(116));
	let pruned = scan(&engine, &rql);
	assert_eq!(pruned.rows, oracle(&engine, |(key, _, _)| (113..116).contains(key)));
	assert_eq!(pruned.blocks.len(), 1, "only the block holding keys 110..120 may be read");
	assert!(pruned.reads < scan(&engine, "FROM ns::chain").reads, "pruning must read fewer chunks");
}

#[test]
fn a_block_number_filter_skips_blocks_and_the_chunks_below_the_bound() {
	// Chunks below 115 inside the kept block must stay unread, while every matching row still comes back.
	let (engine, _seed) = sealed_chain(None);
	let pruned = scan(&engine, "FROM ns::chain FILTER { block_number >= 115 }");
	assert_eq!(pruned.rows, oracle(&engine, |(key, _, _)| *key >= 115));
	assert_eq!(pruned.blocks.len(), 2, "the block below 110 must not be read");
	let whole_blocks = scan(&engine, "FROM ns::chain FILTER { block_number >= 110 }");
	assert_eq!(whole_blocks.blocks, pruned.blocks);
	assert!(pruned.reads < whole_blocks.reads, "the chunks holding keys below 115 must be skipped");
}

#[test]
fn a_value_filter_prunes_blocks_and_chunks_through_the_catalog_and_header_stats() {
	// A filter on a plain data column must prune like the key does and return exactly the unpruned rows.
	let (engine, _seed) = sealed_chain(None);
	let pruned = scan(&engine, "FROM ns::chain FILTER { value > 1145 and value <= 1250 }");
	assert_eq!(pruned.rows, oracle(&engine, |(_, _, value)| *value > 1145 && *value <= 1250));
	assert_eq!(pruned.blocks.len(), 2, "the block with values 1000..1090 must not be read");
	assert!(pruned.reads < scan(&engine, "FROM ns::chain").reads);
}

#[test]
fn a_filter_that_excludes_every_sealed_row_still_returns_the_live_rows() {
	// Live rows have no stats and must never be pruned.
	let (engine, _seed) = sealed_chain(None);
	let pruned = scan(&engine, "FROM ns::chain FILTER { value >= 1300 }");
	assert_eq!(pruned.rows, oracle(&engine, |(_, _, value)| *value >= 1300));
	assert_eq!(pruned.rows.len(), LIVE.count());
	assert!(pruned.blocks.is_empty(), "no sealed block holds a value of 1300 or more");
}

#[test]
fn an_unfiltered_scan_and_an_unprunable_filter_read_every_chunk() {
	// A filter whose bounds exclude nothing must read exactly what the plain scan reads.
	let (engine, _seed) = sealed_chain(None);
	let plain = scan(&engine, "FROM ns::chain");
	let unprunable = scan(&engine, "FROM ns::chain FILTER { value >= 0 }");
	assert_eq!(unprunable.rows, plain.rows);
	assert_eq!(unprunable.reads, plain.reads);
	assert_eq!(plain.blocks.len(), BLOCKS.len());
}

#[test]
fn a_parameter_bound_prunes_like_the_constant() {
	// A parameter resolved at run time must prune the same blocks a literal does and keep every row.
	let (engine, _seed) = sealed_chain(None);
	let mut run = engine.begin_query_run(
		IdentityId::root(),
		"FROM ns::chain FILTER { value >= $1 }",
		Params::Ordinal(Arc::new(vec![Value::Int64(1250)])),
	);
	let mut blocks = BTreeSet::new();
	let (result, _) = drive(&mut run, |run, requests| {
		blocks.extend(requests.iter().map(|(_, request)| (request.block.dir, request.block.name)));
		run.read_requests();
	});
	assert!(result.is_ok(), "{:?}", result.error);
	assert_eq!(chain_rows(&result), oracle(&engine, |(_, _, value)| *value >= 1250));
	assert_eq!(blocks.len(), 1, "only the block holding values 1200..1290 may be read");
}

#[test]
fn a_delta_encoded_block_prunes_key_chunks_and_decodes_from_the_block_start() {
	// Delta needs every earlier row, so a pruned window must still decode its first kept row exactly.
	let (engine, _seed) = sealed_chain(Some(DELTA));
	let pruned = scan(&engine, "FROM ns::chain FILTER { block_number <= 114 }");
	assert_eq!(pruned.rows, oracle(&engine, |(key, _, _)| *key <= 114));
	let whole_blocks = scan(&engine, "FROM ns::chain FILTER { block_number <= 119 }");
	assert_eq!(pruned.blocks, whole_blocks.blocks);
	assert!(pruned.reads < whole_blocks.reads, "the key chunks above 114 must be skipped");
	let by_value = scan(&engine, "FROM ns::chain FILTER { value >= 1135 and value < 1170 }");
	assert_eq!(by_value.rows, oracle(&engine, |(_, _, value)| *value >= 1135 && *value < 1170));
}

#[test]
fn a_lookback_encoded_block_prunes_key_chunks_and_keeps_the_row_before_each_window() {
	// A kept range starting mid-block needs one stored row before it, otherwise its first value decodes wrong.
	let (engine, _seed) = sealed_chain(Some(PAIR));
	let pruned = scan(&engine, "FROM ns::chain FILTER { block_number <= 114 }");
	assert_eq!(pruned.rows, oracle(&engine, |(key, _, _)| *key <= 114));
	let whole_blocks = scan(&engine, "FROM ns::chain FILTER { block_number <= 119 }");
	assert!(pruned.reads < whole_blocks.reads, "the key chunks above 114 must be skipped");
}

#[test]
fn an_encoded_column_stored_under_its_own_name_is_never_pruned_by_its_stored_chunks() {
	// The stored chunks hold encoded numbers, so pruning a user filter by them would drop matching rows.
	let (engine, _seed) = sealed_chain(Some(PAIR));
	let pruned = scan(&engine, "FROM ns::chain FILTER { value >= 1135 and value < 1170 }");
	assert_eq!(pruned.rows, oracle(&engine, |(_, _, value)| *value >= 1135 && *value < 1170));
	assert_eq!(pruned.blocks.len(), 1, "the catalog stats of the user values still prune whole blocks");
}

#[test]
fn a_key_in_a_pruned_sealed_block_and_in_the_live_tier_resolves_to_the_live_row() {
	// Pruning the sealed block must not hide the live row of the same key, nor bring back the sealed one.
	let (engine, store, _seed) = chain(None);
	seal_chain(&engine, &store, (110, 120));
	insert(&engine, [115].into_iter(), |_| 9_999);
	let pruned = scan(&engine, "FROM ns::chain FILTER { block_number == 115 and value == 9999 }");
	assert_eq!(pruned.rows, vec![(115, at(115), 9_999)]);
	assert_eq!(pruned.rows, oracle(&engine, |(key, _, value)| *key == 115 && *value == 9_999));
	assert!(pruned.blocks.is_empty(), "the sealed block holds no value of 9999");
	let sealed = scan(&engine, "FROM ns::chain FILTER { block_number == 115 }");
	assert_eq!(sealed.rows, oracle(&engine, |(key, _, _)| *key == 115));
	assert_eq!(sealed.rows.len(), 2, "the sealed and the live row of key 115 must both come back");
}
