// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::interface::catalog::config::ConfigKey;
use reifydb_store_column::{
	block::CHUNK_ROWS,
	decode::BlockDecoder,
	device::BlockFileKey,
	encode::{compress_columns, encode_series_block},
	native::column_values,
	store::ColumnStore,
};
use reifydb_testing::{block_encoding::DELTA, engine::TestAdminTransaction};
use reifydb_value::{
	params::Params,
	value::{
		Value,
		identity::IdentityId,
		value_type::{ValueType, field::FieldType},
	},
};

use super::{
	drive,
	pair::PAIR,
	prune::{ChainRow, at, chain, scan, seal_with},
};
use crate::engine::EngineInternals;

const ROWS: u64 = 20_000;
const QUERY_BYTES: u64 = 64 << 20;
const CHUNK_START: u64 = ROWS - 1 - CHUNK_ROWS as u64;
const MIDDLE: (u64, u64) = (ROWS - 2 * CHUNK_ROWS as u64, CHUNK_START);

fn sealed(encoding: Option<&str>) -> (StandardEngine, ColumnStore, BlockFileKey, TestAdminTransaction) {
	// The block must go through the seal's encoder, otherwise its chunks and anchors are not the production ones.
	let (engine, store, seed) = chain(encoding);
	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	engine.catalog().set_config(&mut admin, ConfigKey::QueryRowBatchSize, Value::Uint16(1_000)).unwrap();
	engine.catalog().set_config(&mut admin, ConfigKey::QueryBytes, Value::Uint64(QUERY_BYTES)).unwrap();
	admin.commit().unwrap();
	let key = seal_with(&engine, &store, (0, ROWS), |series, columns, compressor| match &series.encoding {
		None => compress_columns(columns, compressor).unwrap(),
		Some(encoding) => {
			encode_series_block(columns, series, encoding, &engine.services().block_encodings, compressor)
				.unwrap()
		}
	});
	(engine, store, key, seed)
}

fn expected(low: u64, high: u64) -> Vec<ChainRow> {
	(low..=high).rev().map(|key| (key, at(key), key as i64 * 10)).collect()
}

fn between(low: u64, high: u64) -> String {
	format!("FROM ns::chain FILTER {{ block_number >= {low} and block_number <= {high} }}")
}

fn chunks_read(engine: &StandardEngine, rql: &str) -> BTreeSet<(usize, usize)> {
	let mut run = engine.begin_query_run(IdentityId::root(), rql, Params::None);
	let mut chunks = BTreeSet::new();
	let (result, _) = drive(&mut run, |run, requests| {
		chunks.extend(requests.iter().map(|(_, request)| (request.read.column, request.read.chunk)));
		run.read_requests();
	});
	assert!(result.is_ok(), "{rql} failed: {:?}", result.error);
	chunks
}

#[test]
fn a_filter_keeping_the_middle_chunk_reads_only_that_chunk_of_each_column_and_the_unpruned_rows() {
	// A lookback must never cross the chunk start, otherwise the scan reads a neighbour chunk.
	for encoding in [None, Some(DELTA), Some(PAIR)] {
		let (engine, _, _, _seed) = sealed(encoding);
		assert_eq!(
			scan(&engine, "FROM ns::chain").rows,
			expected(0, ROWS - 1),
			"{encoding:?}: the unpruned scan"
		);
		let every = chunks_read(&engine, "FROM ns::chain");
		let columns: BTreeSet<usize> = every.iter().map(|(column, _)| *column).collect();
		let all: BTreeSet<(usize, usize)> =
			columns.iter().flat_map(|column| (0..3).map(move |chunk| (*column, chunk))).collect();
		assert_eq!(every, all, "{encoding:?}: the unpruned scan reads every chunk");
		let rql = between(MIDDLE.0, MIDDLE.1);
		assert_eq!(scan(&engine, &rql).rows, expected(MIDDLE.0, MIDDLE.1), "{encoding:?}: the middle chunk");
		let middle: BTreeSet<(usize, usize)> = columns.iter().map(|column| (*column, 1)).collect();
		assert_eq!(chunks_read(&engine, &rql), middle, "{encoding:?}: only the middle chunk of each column");
	}
}

#[test]
fn windows_at_just_after_and_across_a_chunk_start_decode_the_written_values() {
	// Rows after a chunk start must never decode from the previous chunk's base row.
	let windows = [
		(CHUNK_START - 2, CHUNK_START),
		(CHUNK_START - 3, CHUNK_START - 1),
		(CHUNK_START - 1, CHUNK_START + 2),
		(CHUNK_START - 1_500, CHUNK_START + 1_500),
	];
	for encoding in [Some(DELTA), Some(PAIR)] {
		let (engine, _, _, _seed) = sealed(encoding);
		for (low, high) in windows {
			assert_eq!(
				scan(&engine, &between(low, high)).rows,
				expected(low, high),
				"{encoding:?} {low}..={high}"
			);
		}
	}
}

#[test]
fn every_chunk_of_an_encoded_block_decodes_from_its_own_bytes_alone() {
	// A chunk must decode from its own bytes, otherwise a pruned neighbour leaves it unreadable.
	for encoding in [DELTA, PAIR] {
		let (engine, store, key, _seed) = sealed(Some(encoding));
		let handle = store.open(&key).unwrap().expect("sealed block");
		let decoder = BlockDecoder::new(engine.services().block_encodings.clone());
		let stats = handle.find_chunk_stats("block_number").unwrap();
		assert_eq!(stats.len(), 3, "{encoding}: 20,000 rows seal into three chunks");
		for (index, chunk) in stats.iter().enumerate() {
			let rows = chunk.rows.clone();
			let reads = handle.plan_rows(None, rows.clone()).unwrap();
			assert!(
				reads.iter().all(|read| read.chunk == index),
				"{encoding}: chunk {index} plans another chunk"
			);
			let decoded = decoder.decode(handle.read_rows(None, rows.clone()).unwrap()).unwrap();
			let (_, values) = decoded.column_by_name("value").expect("decoded value column");
			let field_type = FieldType::from(ValueType::Int64);
			let read: Vec<Value> = values
				.chunks
				.iter()
				.flat_map(|array| column_values(array, &field_type, store.session()).unwrap())
				.collect();
			let want: Vec<Value> =
				rows.map(|row| Value::Int64((ROWS - 1 - row as u64) as i64 * 10)).collect();
			assert_eq!(read, want, "{encoding}: chunk {index} decoded alone");
		}
	}
}
