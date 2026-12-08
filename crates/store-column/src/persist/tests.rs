// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::{Array, ArrayRef as ArrowArrayRef};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_core::value::column::{builder::ColumnBuilder, factory, nulls::with_nulls};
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
	column_view::ColumnView,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	dictionary::{DictionaryEntryId, DictionaryId},
	value_type::{ValueType, field::from_field},
};

use super::*;
use crate::{block::BlockUserColumn, convert::to_arrow, session::new_session};

fn chunks(ty: ValueType, nullable: bool, column: &(FieldRef, ArrowArrayRef)) -> ColumnChunks {
	let array = to_vortex(&new_session(), column).unwrap();
	ColumnChunks::single(ty, nullable, from_field(&column.0).unwrap(), array)
}

fn exported(data: &BlockData) -> Vec<Vec<(FieldRef, ArrowArrayRef)>> {
	let session = new_session();
	data.schema
		.iter()
		.zip(&data.columns)
		.map(|((name, _, _), column)| {
			column.chunks
				.iter()
				.map(|chunk| to_arrow(&session, name, &column.field_type, chunk.clone()).unwrap())
				.collect()
		})
		.collect()
}

fn block_values(data: &BlockData) -> Vec<Vec<Value>> {
	exported(data)
		.iter()
		.map(|column| {
			let mut out = Vec::new();
			for chunk in column {
				let view = ColumnView::try_from(chunk).unwrap();
				for i in 0..chunk.1.len() {
					out.push(view.get_value(i));
				}
			}
			out
		})
		.collect()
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
	let column = chunks(ValueType::Int32, false, &factory::int32("a", [1i32, 2, 3, 4]));
	assert_round_trips(BlockData::new(schema, vec![column]));
}

#[test]
fn round_trips_varlen_column() {
	let schema = Arc::new(vec![("s".to_string(), ValueType::Utf8, false)]);
	let column = chunks(ValueType::Utf8, false, &factory::utf8("s", ["alpha", "bravo", "charlie"]));
	assert_round_trips(BlockData::new(schema, vec![column]));
}

#[test]
fn round_trips_multi_column_block() {
	let schema = Arc::new(vec![
		("id".to_string(), ValueType::Uint64, false),
		("name".to_string(), ValueType::Utf8, false),
	]);
	let columns = vec![
		chunks(ValueType::Uint64, false, &factory::uint64("id", vec![1u64, 2, 3])),
		chunks(ValueType::Utf8, false, &factory::utf8("name", ["x", "y", "z"])),
	];
	assert_round_trips(BlockData::new(schema, columns));
}

#[test]
fn round_trips_nullable_column_preserving_none_indexes() {
	let mut buffer = ColumnBuilder::with_capacity(ValueType::Int32, 4);
	buffer.push::<i32>(10);
	buffer.push_none();
	buffer.push::<i32>(30);
	buffer.push_none();
	let built = buffer.finish("a");
	assert_eq!(built.1.null_count(), 2, "buffer with push_none must build a column carrying nones");

	let column = chunks(ValueType::Int32, true, &built);
	let schema = Arc::new(vec![("a".to_string(), ValueType::Int32, true)]);
	let data = BlockData::new(schema, vec![column]);

	let restored = round_trip(&data);

	assert!(restored.columns[0].nullable, "nullability must survive the round trip");
	assert_eq!(block_values(&data), block_values(&restored));
	let reloaded = &exported(&restored)[0][0].1;
	let is_defined = |row: usize| reloaded.is_valid(row);
	assert!(is_defined(0));
	assert!(!is_defined(1), "none at index 1 must be preserved");
	assert!(is_defined(2));
	assert!(!is_defined(3), "none at index 3 must be preserved");
}

#[test]
fn optional_columns_keep_their_nones_and_field_type_through_persist() {
	let d = |text: &str| Decimal::parse(text).unwrap();
	let mut dictionary = ColumnBuilder::with_capacity(ValueType::DictionaryId, 3);
	dictionary.set_dictionary_id(DictionaryId(7));
	dictionary.push(DictionaryEntryId::U4(1));
	dictionary.push_none();
	dictionary.push(DictionaryEntryId::U4(3));
	let columns = vec![
		masked(factory::int32("i", vec![1, 0, 3]), vec![true, false, true]),
		with_nulls(
			factory::utf8("u", ["x", "", "z"]),
			NullBuffer::new(BooleanBuffer::from(vec![true, false, true])),
		)
		.unwrap(),
		masked(
			factory::decimal("d", Precision::new(10), Scale::new(2), [d("1.50"), d("0.00"), d("-2.25")]),
			vec![true, false, true],
		),
		factory::any_optional("y", vec![Some(Value::Int32(5)), None, Some(Value::Utf8("w".to_string()))]),
		dictionary.finish("k"),
	];
	let mut schema = Vec::new();
	let mut block_chunks = Vec::new();
	for column in &columns {
		let field_type = from_field(&column.0).unwrap();
		let Some(ValueType::Option(bare)) = field_type.value_type.clone() else {
			panic!("fixture column {} must be optional, got {field_type:?}", column.0.name());
		};
		schema.push((column.0.name().clone(), *bare.clone(), true));
		block_chunks.push(chunks(*bare, true, column));
	}
	let data = BlockData::new(Arc::new(schema), block_chunks);

	let restored = round_trip(&data);

	assert_eq!(block_values(&data), block_values(&restored), "values must survive the round trip");
	for (index, (original, reloaded)) in exported(&data).iter().zip(exported(&restored)).enumerate() {
		let (original_field, _) = &original[0];
		let (reloaded_field, reloaded_array) = &reloaded[0];
		assert_eq!(
			from_field(reloaded_field).unwrap(),
			from_field(original_field).unwrap(),
			"column {index} must keep its field type"
		);
		let nones = reloaded_array.logical_nulls().expect("a column with nones must reload with a bitmap");
		assert_eq!(
			(0..nones.len()).map(|row| nones.is_null(row)).collect::<Vec<_>>(),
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
		chunks(ValueType::Int32, false, &factory::int32("a", [1i32, 2, 3])),
		chunks(ValueType::Utf8, false, &factory::utf8("b", ["x", "y", "z"])),
		chunks(ValueType::Uint64, false, &factory::uint64("c", vec![7u64, 8, 9])),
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
			field_type: from_field(&factory::int64("value", [0i64]).0).unwrap(),
		}],
	}
}

fn int64_block() -> BlockData {
	let schema = Arc::new(vec![("value_delta".to_string(), ValueType::Int64, false)]);
	BlockData::new(schema, vec![chunks(ValueType::Int64, false, &factory::int64("value_delta", [5i64, 1, 1]))])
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

fn masked(column: (FieldRef, ArrowArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrowArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
