// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use reifydb_runtime::io::fs::{Create, Open, Pwrite, memory::MemoryFs};
use reifydb_store_column::{
	block::{BlockData, ColumnChunks, chunk_ranges},
	compress::Compressor,
	native::ColumnWriter,
	persist::{BlockHandle, serialize_block},
	session::new_session,
};
#[cfg(feature = "pco")]
use reifydb_store_column::{compress::CompressionProfile, native::column_values};
#[cfg(feature = "pco")]
use reifydb_value::value::datetime::DateTime;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_btrblocks::BtrBlocksCompressorBuilder;
use vortex_session::VortexSession;

type Column = (String, Vec<Value>);

fn column(name: &str, values: impl IntoIterator<Item = Value>) -> Column {
	(name.to_string(), values.into_iter().collect())
}

fn native(ty: &ValueType, values: &[Value]) -> (FieldType, ArrayRef) {
	let field_type = FieldType::from(ty.clone());
	let mut writer = ColumnWriter::new(&field_type);
	for value in values {
		writer.append_value(value.clone()).unwrap();
	}
	(field_type, writer.finish())
}

struct SplitMix(u64);

impl SplitMix {
	fn next(&mut self) -> u64 {
		self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
		let mut z = self.0;
		z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
		z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
		z ^ (z >> 31)
	}
}

fn random_walk(rows: usize, seed: u64) -> Vec<i64> {
	let mut rng = SplitMix(seed);
	let mut price = 500_000i64;
	(0..rows)
		.map(|_| {
			price += (rng.next() % 41) as i64 - 20;
			price
		})
		.collect()
}

fn volumes(rows: usize, seed: u64) -> Vec<u64> {
	let mut rng = SplitMix(seed);
	(0..rows).map(|_| 100 + rng.next() % 5_000).collect()
}

fn columns(rows: usize) -> Vec<(ValueType, Column)> {
	let ts: Vec<i64> = (0..rows as i64).map(|i| 1_735_828_200_000_000_000 + i * 60_000_000_000).collect();
	vec![
		(ValueType::Int64, column("ts", ts.into_iter().map(Value::Int64))),
		(ValueType::Int64, column("close", random_walk(rows, 1).into_iter().map(Value::Int64))),
		(ValueType::Uint64, column("volume", volumes(rows, 2).into_iter().map(Value::Uint64))),
	]
}

fn data(compressor: &Compressor, columns: &[(ValueType, Column)]) -> BlockData {
	let schema = columns.iter().map(|(ty, column)| (column.0.clone(), ty.clone(), false)).collect();
	let chunks = columns
		.iter()
		.map(|(ty, column)| {
			let (field_type, array) = native(ty, &column.1);
			compressor.compress(ty.clone(), field_type, array).unwrap()
		})
		.collect();
	BlockData::new(Arc::new(schema), chunks)
}

fn load(bytes: &[u8], session: &VortexSession) -> BlockData {
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	fs.create(path, bytes.len() as u64).unwrap().pwrite(0, bytes).unwrap();
	BlockHandle::open(fs.open(path).unwrap(), session.clone()).unwrap().read(None).unwrap()
}

#[cfg(feature = "pco")]
fn assert_round_trip(label: &str, compressor: &Compressor, columns: &[(ValueType, Column)]) {
	let bytes = serialize_block(&data(compressor, columns), &new_session()).unwrap();
	let session = new_session();
	let restored = load(&bytes, &session);
	for (_, column) in columns {
		let name = column.0.as_str();
		let (_, chunks) = restored.column_by_name(name).unwrap_or_else(|| panic!("{label}: {name} missing"));
		let mut offset = 0;
		for chunk in &chunks.chunks {
			let read = column_values(chunk, &chunks.field_type, &session).unwrap();
			assert_eq!(
				read[..],
				column.1[offset..offset + read.len()],
				"{label}: {name} differs at offset {offset}"
			);
			offset += read.len();
		}
		assert_eq!(offset, column.1.len(), "{label}: {name} lost rows");
	}
}

fn encodings(data: &BlockData) -> Vec<String> {
	data.columns
		.iter()
		.flat_map(|column| column.chunks.iter())
		.flat_map(|chunk| chunk.depth_first_traversal())
		.map(|array| array.encoding_id().to_string())
		.collect()
}

#[test]
fn the_default_profile_compresses_exactly_like_plain_btrblocks() {
	// Blocks already on disk were written by plain BtrBlocks; the default profile drifting from it would silently
	// change every new block a default build writes.
	let session = new_session();
	for (ty, column) in columns(20_000) {
		let (field_type, imported) = native(&ty, &column.1);
		let actual = Compressor::new(session.clone())
			.compress(ty.clone(), field_type.clone(), imported.clone())
			.unwrap();
		let mut ctx = session.create_execution_ctx();
		let plain = BtrBlocksCompressorBuilder::default().build();
		let chunks = chunk_ranges(imported.len())
			.into_iter()
			.map(|rows| plain.compress(&imported.slice(rows).unwrap(), &mut ctx).unwrap())
			.collect();
		let expected = ColumnChunks::new(ty.clone(), false, field_type, chunks);
		let schema = Arc::new(vec![(column.0.clone(), ty, false)]);
		assert_eq!(
			serialize_block(&BlockData::new(schema.clone(), vec![actual]), &session).unwrap(),
			serialize_block(&BlockData::new(schema, vec![expected]), &session).unwrap(),
			"{}",
			column.0
		);
	}
}

#[test]
fn the_default_profile_never_writes_pco() {
	// A default build cannot decode pco, so a pco array in a default-profile block would be unreadable by it.
	let session = new_session();
	let written = data(&Compressor::new(session.clone()), &columns(20_000));
	let restored = load(&serialize_block(&written, &session).unwrap(), &session);
	assert!(!encodings(&restored).iter().any(|id| id == "vortex.pco"), "{:?}", encodings(&restored));
}

#[cfg(feature = "pco")]
#[test]
fn the_compact_profile_picks_pco_for_a_random_walk() {
	// The compact profile exists to get pco onto price-like columns; if BtrBlocks never picks it the profile is
	// a no-op and every size measured with it is meaningless.
	let session = new_session();
	let written = data(&Compressor::with_profile(session.clone(), CompressionProfile::Compact), &columns(20_000));
	let restored = load(&serialize_block(&written, &session).unwrap(), &session);
	assert!(encodings(&restored).iter().any(|id| id == "vortex.pco"), "{:?}", encodings(&restored));
}

#[cfg(feature = "pco")]
#[test]
fn the_compact_profile_round_trips_losslessly() {
	// Pco is lossless only if every value, including extremes and the first and last row of each page, reads back
	// exactly; a single wrong price would corrupt OHLC data without any error.
	let compact = Compressor::with_profile(new_session(), CompressionProfile::Compact);
	let mut rows = columns(20_000);
	let mut extremes = random_walk(20_000, 3);
	extremes[0] = i64::MIN;
	extremes[8_191] = i64::MAX;
	extremes[8_192] = 0;
	rows.push((ValueType::Int64, column("extremes", extremes.into_iter().map(Value::Int64))));
	let mut big = volumes(20_000, 4);
	big[19_999] = u64::MAX;
	rows.push((ValueType::Uint64, column("big", big.into_iter().map(Value::Uint64))));
	let times: Vec<DateTime> = random_walk(20_000, 5)
		.into_iter()
		.enumerate()
		.map(|(i, jitter)| DateTime::from_nanos(1_735_828_200_000_000_000 + i as i64 * 1_000_000_000 + jitter))
		.collect();
	rows.push((ValueType::DateTime, column("at", times.into_iter().map(Value::DateTime))));
	assert_round_trip("compact", &compact, &rows);
	assert_round_trip("compact, small", &compact, &columns(37));
}
