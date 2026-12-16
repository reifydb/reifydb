// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_runtime::{
	io::fs::{
		Create, Open,
		memory::MemoryFs,
		testing::{FileId, ReadOutcome, TestingFs, TestingHooks},
	},
	sync::mutex::Mutex,
};
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	dictionary::{DictionaryEntryId, DictionaryId},
	ordered_f64::OrderedF64,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};
use vortex_array::{ArrayRef, IntoArray, arrays::PrimitiveArray};

use super::*;
use crate::{
	block::BlockUserColumn,
	native::{ColumnWriter, column_values},
	session::new_session,
};

fn chunks(
	ty: ValueType,
	nullable: bool,
	field_type: FieldType,
	values: impl IntoIterator<Item = Value>,
) -> ColumnChunks {
	let mut writer = ColumnWriter::new(&field_type);
	for value in values {
		writer.append_value(value).unwrap();
	}
	ColumnChunks::new(ty, nullable, field_type, vec![writer.finish()])
}

fn plain(ty: ValueType, values: impl IntoIterator<Item = Value>) -> ColumnChunks {
	chunks(ty.clone(), false, FieldType::from(ty), values)
}

fn utf8s<const N: usize>(values: [&str; N]) -> [Value; N] {
	values.map(|value| Value::Utf8(value.to_string()))
}

fn block_values(data: &BlockData) -> Vec<Vec<Value>> {
	let session = new_session();
	data.columns
		.iter()
		.map(|column| {
			let mut out = Vec::new();
			for chunk in &column.chunks {
				out.extend(column_values(chunk, &column.field_type, &session).unwrap());
			}
			out
		})
		.collect()
}

fn defined(data: &BlockData, column: usize) -> Vec<bool> {
	block_values(data)[column].iter().map(|value| !matches!(value, Value::None { .. })).collect()
}

fn load(bytes: &[u8], session: &VortexSession) -> Result<BlockData, ValueError> {
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	let written = fs.create(path, bytes.len() as u64).unwrap().pwrite(0, bytes).unwrap();
	assert_eq!(written, bytes.len(), "the fixture file must hold every byte");
	BlockHandle::open(fs.open(path).unwrap(), session.clone())?.read(None)
}

fn round_trip(data: &BlockData) -> BlockData {
	let session = new_session();
	load(&serialize_block(data, &session).unwrap(), &session).unwrap()
}

fn assert_round_trips(data: BlockData) {
	let restored = round_trip(&data);
	assert_eq!(*data.schema, *restored.schema, "schema must survive the round trip");
	assert_eq!(data.len(), restored.len(), "row count must survive the round trip");
	assert_eq!(block_values(&data), block_values(&restored), "values must survive the round trip");
	for (original, reloaded) in data.columns.iter().zip(&restored.columns) {
		assert_eq!(original.field_type, reloaded.field_type, "field type must survive the round trip");
	}
}

#[test]
fn round_trips_fixed_width_column() {
	let schema = Arc::new(vec![("a".to_string(), ValueType::Int32, false)]);
	let column = plain(ValueType::Int32, [1i32, 2, 3, 4].map(Value::Int32));
	assert_round_trips(BlockData::new(schema, vec![column]));
}

#[test]
fn round_trips_varlen_column() {
	let schema = Arc::new(vec![("s".to_string(), ValueType::Utf8, false)]);
	let column = plain(ValueType::Utf8, utf8s(["alpha", "bravo", "charlie"]));
	assert_round_trips(BlockData::new(schema, vec![column]));
}

#[test]
fn round_trips_multi_column_block() {
	let schema = Arc::new(vec![
		("id".to_string(), ValueType::Uint64, false),
		("name".to_string(), ValueType::Utf8, false),
	]);
	let columns = vec![
		plain(ValueType::Uint64, [1u64, 2, 3].map(Value::Uint64)),
		plain(ValueType::Utf8, utf8s(["x", "y", "z"])),
	];
	assert_round_trips(BlockData::new(schema, columns));
}

#[test]
fn round_trips_nullable_column_preserving_none_indexes() {
	let none = Value::none_of(ValueType::Int32);
	let built = vec![Value::Int32(10), none.clone(), Value::Int32(30), none];
	assert_eq!(
		built.iter().filter(|value| matches!(value, Value::None { .. })).count(),
		2,
		"buffer with push_none must build a column carrying nones"
	);

	let column = chunks(
		ValueType::Int32,
		true,
		FieldType {
			optional: true,
			..FieldType::from(ValueType::Int32)
		},
		built,
	);
	let schema = Arc::new(vec![("a".to_string(), ValueType::Int32, true)]);
	let data = BlockData::new(schema, vec![column]);

	let restored = round_trip(&data);

	assert!(restored.columns[0].nullable, "nullability must survive the round trip");
	assert_eq!(block_values(&data), block_values(&restored));
	let reloaded = defined(&restored, 0);
	let is_defined = |row: usize| reloaded[row];
	assert!(is_defined(0));
	assert!(!is_defined(1), "none at index 1 must be preserved");
	assert!(is_defined(2));
	assert!(!is_defined(3), "none at index 3 must be preserved");
}

#[test]
fn optional_columns_keep_their_nones_and_field_type_through_persist() {
	let d = |text: &str| Decimal::parse(text).unwrap();
	let optional = |ty: ValueType| FieldType {
		optional: true,
		..FieldType::from(ty)
	};
	let decimal = ValueType::decimal(Precision::new(10), Scale::new(2));
	let columns = vec![
		(
			"i",
			optional(ValueType::Int32),
			vec![Value::Int32(1), Value::none_of(ValueType::Int32), Value::Int32(3)],
		),
		(
			"u",
			optional(ValueType::Utf8),
			vec![
				Value::Utf8("x".to_string()),
				Value::none_of(ValueType::Utf8),
				Value::Utf8("z".to_string()),
			],
		),
		(
			"d",
			optional(decimal.clone()),
			vec![Value::Decimal(d("1.50")), Value::none_of(decimal), Value::Decimal(d("-2.25"))],
		),
		(
			"y",
			optional(ValueType::Any),
			vec![
				Value::Any(Box::new(Value::Int32(5))),
				Value::none_of(ValueType::Any),
				Value::Any(Box::new(Value::Utf8("w".to_string()))),
			],
		),
		(
			"k",
			FieldType {
				dictionary_id: Some(DictionaryId(7)),
				..optional(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))
			},
			vec![
				Value::dictionary_id(DictionaryEntryId::U32(1), TypeSpec::bare(ValueType::Utf8)),
				Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))),
				Value::dictionary_id(DictionaryEntryId::U32(3), TypeSpec::bare(ValueType::Utf8)),
			],
		),
	];
	let mut schema = Vec::new();
	let mut block_chunks = Vec::new();
	for (name, field_type, values) in columns {
		if !field_type.optional {
			panic!("fixture column {name} must be optional, got {field_type:?}");
		}
		let bare = field_type.value_type.clone();
		schema.push((name.to_string(), bare.clone(), true));
		block_chunks.push(chunks(bare, true, field_type, values));
	}
	let data = BlockData::new(Arc::new(schema), block_chunks);

	let restored = round_trip(&data);

	assert_eq!(block_values(&data), block_values(&restored), "values must survive the round trip");
	for (index, (original, reloaded)) in data.columns.iter().zip(&restored.columns).enumerate() {
		assert_eq!(reloaded.field_type, original.field_type, "column {index} must keep its field type");
		assert_eq!(
			defined(&restored, index).into_iter().map(|defined| !defined).collect::<Vec<_>>(),
			vec![false, true, false],
			"column {index} must keep its none at row 1"
		);
	}
}

#[test]
fn open_rejects_garbage_without_panicking() {
	assert!(load(&[0xff, 0xff, 0xff, 0xff, 0xff], &new_session()).is_err());
}

struct ReadLog(Mutex<Vec<(u64, usize)>>);

impl TestingHooks for ReadLog {
	fn on_pread(&self, _file: FileId, offset: u64, len: usize) -> ReadOutcome {
		self.0.lock().push((offset, len));
		ReadOutcome::Clean
	}
}

#[test]
fn a_column_read_touches_only_that_columns_byte_ranges() {
	let schema = Arc::new(vec![
		("a".to_string(), ValueType::Int32, false),
		("b".to_string(), ValueType::Utf8, false),
		("c".to_string(), ValueType::Uint64, false),
	]);
	let columns = vec![
		plain(ValueType::Int32, [1i32, 2, 3].map(Value::Int32)),
		plain(ValueType::Utf8, utf8s(["x", "y", "z"])),
		plain(ValueType::Uint64, [7u64, 8, 9].map(Value::Uint64)),
	];
	let data = BlockData::new(schema, columns);
	let session = new_session();
	let bytes = serialize_block(&data, &session).unwrap();
	let log = Arc::new(ReadLog(Mutex::new(Vec::new())));
	let fs = TestingFs::new(MemoryFs::new(), log.clone());
	let path = Path::new("/block.borg");
	fs.create(path, bytes.len() as u64).unwrap().pwrite(0, &bytes).unwrap();

	let handle = BlockHandle::open(fs.open(path).unwrap(), session).unwrap();
	let header_len = u32::from_le_bytes(bytes[6..10].try_into().unwrap()) as usize;
	assert_eq!(
		mem::take(&mut *log.0.lock()),
		vec![(0, PREFIX), (PREFIX as u64, header_len)],
		"open must read only the prefix and the header"
	);

	let read = handle.read(Some(&["b"])).unwrap();

	let expected: Vec<(u64, usize)> = handle.header.columns[1]
		.chunks
		.iter()
		.map(|chunk| (handle.data_start + chunk.offset, chunk.len as usize))
		.collect();
	assert!(!expected.is_empty(), "column b must own at least one chunk");
	assert_eq!(*log.0.lock(), expected, "reading b must touch only the byte ranges of its chunks");
	assert_eq!(read.schema.iter().map(|(name, _, _)| name.as_str()).collect::<Vec<_>>(), vec!["b"]);
	assert_eq!(block_values(&read), vec![block_values(&data)[1].clone()]);
}

fn encoded_header() -> BlockEncodingHeader {
	BlockEncodingHeader {
		name: "delta".to_string(),
		version: 3,
		config: vec![1, 2, 3],
		user: vec![BlockUserColumn {
			name: "value".to_string(),
			ty: ValueType::Int64,
			nullable: false,
			field_type: FieldType::from(ValueType::Int64),
		}],
	}
}

fn int64_block() -> BlockData {
	let schema = Arc::new(vec![("value_delta".to_string(), ValueType::Int64, false)]);
	BlockData::new(schema, vec![plain(ValueType::Int64, [5i64, 1, 1].map(Value::Int64))])
}

fn stored_header(data: &BlockData) -> BlockFileHeader {
	let session = new_session();
	let bytes = serialize_block(data, &session).unwrap();
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	fs.create(path, bytes.len() as u64).unwrap().pwrite(0, &bytes).unwrap();
	BlockHandle::open(fs.open(path).unwrap(), session).unwrap().header
}

#[test]
fn block_encoding_survives_serialize_and_read() {
	let restored = round_trip(&int64_block().with_block_encoding(Some(encoded_header())));
	assert_eq!(restored.block_encoding, Some(encoded_header()));
}

#[test]
fn a_block_without_encoding_reads_back_none() {
	assert_eq!(round_trip(&int64_block()).block_encoding, None);
}

#[test]
fn encodings_field_still_holds_only_vortex_ids() {
	let plain = stored_header(&int64_block());
	let encoded = stored_header(&int64_block().with_block_encoding(Some(encoded_header())));
	assert_eq!(plain.encodings, encoded.encodings);
	assert!(!encoded.encodings.iter().any(|id| id == "delta"));
}

fn written(ty: ValueType, values: impl IntoIterator<Item = Value>) -> ArrayRef {
	let mut writer = ColumnWriter::new(&FieldType::from(ty));
	for value in values {
		writer.append_value(value).unwrap();
	}
	writer.finish()
}

fn three_chunk_handle() -> BlockHandle<impl Pread + Len> {
	let ints = |range: Range<i64>| written(ValueType::Int64, range.map(Value::Int64));
	let texts = |range: Range<i64>| written(ValueType::Utf8, range.map(|n| Value::Utf8(format!("t{n}"))));
	let schema =
		Arc::new(vec![("a".to_string(), ValueType::Int64, false), ("b".to_string(), ValueType::Utf8, false)]);
	let columns = vec![
		ColumnChunks::new(
			ValueType::Int64,
			false,
			FieldType::from(ValueType::Int64),
			vec![ints(0..4), ints(4..8), ints(8..12)],
		),
		ColumnChunks::new(
			ValueType::Utf8,
			false,
			FieldType::from(ValueType::Utf8),
			vec![texts(0..4), texts(4..8), texts(8..12)],
		),
	];
	let session = new_session();
	let bytes = serialize_block(&BlockData::new(schema, columns), &session).unwrap();
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	fs.create(path, bytes.len() as u64).unwrap().pwrite(0, &bytes).unwrap();
	BlockHandle::open(fs.open(path).unwrap(), session).unwrap()
}

#[test]
fn a_planned_fetched_and_loaded_range_matches_read_rows_and_the_written_rows() {
	// A split read that sliced a chunk wrongly or relied on fetch order would hand the scan wrong rows.
	let handle = three_chunk_handle();
	let rows = 3..9;
	let reads = handle.plan_rows(None, rows.clone()).unwrap();
	assert_eq!(reads.len(), 6, "rows 3..9 must touch all three chunks of both columns");
	let mut fetched: Vec<_> = reads.iter().map(|read| (read.clone(), handle.fetch(read).unwrap())).collect();
	fetched.reverse();
	let split = handle.load_rows(None, rows.clone(), fetched).unwrap();
	assert_eq!(block_values(&split), block_values(&handle.read_rows(None, rows.clone()).unwrap()));
	assert_eq!(block_values(&split)[0], rows.clone().map(|n| Value::Int64(n as i64)).collect::<Vec<_>>());
	assert_eq!(block_values(&split)[1], rows.map(|n| Value::Utf8(format!("t{n}"))).collect::<Vec<_>>());
}

fn ranged(min: Value, max: Value) -> ValueRange {
	ValueRange {
		min,
		max,
	}
}

fn handle_of(data: &BlockData) -> BlockHandle<impl Pread + Len + use<>> {
	let session = new_session();
	let bytes = serialize_block(data, &session).unwrap();
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	fs.create(path, bytes.len() as u64).unwrap().pwrite(0, &bytes).unwrap();
	BlockHandle::open(fs.open(path).unwrap(), session).unwrap()
}

#[test]
fn chunk_stats_round_trip_through_the_header_with_their_row_ranges() {
	// A range written for the wrong chunk or row span would let the scan skip rows that match.
	let handle = three_chunk_handle();
	let stats = handle.find_chunk_stats("a").expect("column a has chunk stats");
	let rows: Vec<Range<usize>> = stats.iter().map(|chunk| chunk.rows.clone()).collect();
	assert_eq!(rows, vec![0..4, 4..8, 8..12]);
	let ranges: Vec<Option<ValueRange>> = stats.iter().map(|chunk| chunk.range.cloned()).collect();
	assert_eq!(
		ranges,
		vec![
			Some(ranged(Value::Int64(0), Value::Int64(3))),
			Some(ranged(Value::Int64(4), Value::Int64(7))),
			Some(ranged(Value::Int64(8), Value::Int64(11))),
		]
	);
	let texts = handle.find_chunk_stats("b").unwrap();
	assert_eq!(texts[1].range.cloned(), Some(ranged(Value::Utf8("t4".into()), Value::Utf8("t7".into()))));
	assert!(handle.find_chunk_stats("missing").is_none(), "an unknown column must report no stats");
}

#[test]
fn chunk_stats_skip_none_and_leave_all_none_and_unordered_chunks_without_a_range() {
	// A none inside a range, or a range on an all-none chunk, would compare a bound against none.
	let mut sparse = chunks(ValueType::Int32, true, optional_of(ValueType::Int32), []);
	sparse.chunks = vec![
		written_optional(
			ValueType::Int32,
			vec![Value::none_of(ValueType::Int32), Value::Int32(7), Value::Int32(-2)],
		),
		written_optional(ValueType::Int32, vec![Value::none_of(ValueType::Int32); 3]),
	];
	let mut flags = plain(ValueType::Bool, []);
	flags.chunks = vec![written(ValueType::Bool, [Value::Bool(true), Value::Bool(false), Value::Bool(true)])];
	flags.chunks.push(written(ValueType::Bool, [Value::Bool(true), Value::Bool(true), Value::Bool(true)]));
	let schema =
		Arc::new(vec![("n".to_string(), ValueType::Int32, true), ("f".to_string(), ValueType::Bool, false)]);
	let handle = handle_of(&BlockData::new(schema, vec![sparse, flags]));
	let numbers: Vec<Option<ValueRange>> =
		handle.find_chunk_stats("n").unwrap().iter().map(|chunk| chunk.range.cloned()).collect();
	assert_eq!(numbers, vec![Some(ranged(Value::Int32(-2), Value::Int32(7))), None]);
	assert!(handle.find_chunk_stats("f").unwrap().iter().all(|chunk| chunk.range.is_none()));
}

#[test]
fn a_nan_cell_is_left_out_of_the_chunk_range() {
	// A NaN reads back as none, so a range that counted it would not match what the scan sees.
	let array = PrimitiveArray::from_iter(vec![1.5f64, f64::NAN, -4.0]).into_array();
	let column = ColumnChunks::new(ValueType::Float64, false, FieldType::from(ValueType::Float64), vec![array]);
	let handle =
		handle_of(&BlockData::new(Arc::new(vec![("x".to_string(), ValueType::Float64, false)]), vec![column]));
	let range = handle.find_chunk_stats("x").unwrap()[0].range.cloned().expect("finite cells give a range");
	assert_eq!(
		range,
		ranged(
			Value::Float64(OrderedF64::try_from(-4.0).unwrap()),
			Value::Float64(OrderedF64::try_from(1.5).unwrap())
		)
	);
}

fn optional_of(ty: ValueType) -> FieldType {
	FieldType {
		optional: true,
		..FieldType::from(ty)
	}
}

fn written_optional(ty: ValueType, values: Vec<Value>) -> ArrayRef {
	let mut writer = ColumnWriter::new(&optional_of(ty));
	for value in values {
		writer.append_value(value).unwrap();
	}
	writer.finish()
}
