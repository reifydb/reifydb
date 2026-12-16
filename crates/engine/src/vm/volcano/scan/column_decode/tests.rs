// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use reifydb_catalog::store::series::shape::serialize_encoding_config;
use reifydb_codec::row::view::Row;
use reifydb_extension::block_encoding::{
	BlockEncoding, BlockField, BoundBlockEncoding, Lookback, registry::BlockEncodings,
};
use reifydb_store_column::{
	block::{BlockData, BlockEncodingHeader, BlockUserColumn, ColumnChunks},
	native::ColumnWriter,
	reader::BlockReader,
	session::new_session,
};
use reifydb_test_harness::block_encoding::{DELTA, DeltaEncoding};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::ArrayRef as VortexArrayRef;

use super::BlockDecoder;

struct Truncating;

impl BlockEncoding for Truncating {
	fn version(&self) -> u32 {
		1
	}

	fn bind(
		&self,
		user: &[BlockField],
		config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError> {
		Ok(Box::new(BoundTruncating(DeltaEncoding::new().bind(user, config)?)))
	}
}

struct BoundTruncating(Box<dyn BoundBlockEncoding>);

impl BoundBlockEncoding for BoundTruncating {
	fn stored_fields(&self) -> Vec<BlockField> {
		self.0.stored_fields()
	}

	fn encode(&self, user: Vec<VortexArrayRef>) -> Result<Vec<VortexArrayRef>, ValueError> {
		self.0.encode(user)
	}

	fn lookback(&self) -> Lookback {
		self.0.lookback()
	}

	fn needs(&self, user: &[&str]) -> Vec<String> {
		self.0.needs(user)
	}

	fn decode_range(
		&self,
		version: u32,
		user: &[&str],
		stored: Vec<VortexArrayRef>,
		emit: Range<usize>,
	) -> Result<Vec<VortexArrayRef>, ValueError> {
		let mut decoded = self.0.decode_range(version, user, stored, emit)?;
		decoded.truncate(1);
		Ok(decoded)
	}
}

fn config() -> Vec<(String, Value)> {
	vec![("column".to_string(), Value::Utf8("value".to_string()))]
}

fn native(ty: ValueType, values: Vec<Value>) -> VortexArrayRef {
	let mut writer = ColumnWriter::new(&FieldType::from(ty));
	for value in values {
		writer.append_value(value).unwrap();
	}
	writer.finish()
}

fn chunks(ty: ValueType, values: Vec<Value>) -> ColumnChunks {
	ColumnChunks::new(ty.clone(), false, FieldType::from(ty.clone()), vec![native(ty, values)])
}

pub(crate) fn encoded_block(keys: Vec<i64>, values: Vec<i64>, version: u32) -> BlockData {
	let rows = keys.len();
	let user = vec![("ts", keys), ("value", values)];
	let user_columns = user
		.iter()
		.map(|(name, _)| BlockUserColumn {
			name: name.to_string(),
			ty: ValueType::Int64,
			nullable: false,
			field_type: FieldType::from(ValueType::Int64),
		})
		.collect();
	let user_fields: Vec<_> = user
		.iter()
		.map(|(name, _)| BlockField {
			name: name.to_string(),
			field_type: FieldType::from(ValueType::Int64),
			nullable: false,
		})
		.collect();
	let user_arrays = user
		.into_iter()
		.map(|(_, values)| native(ValueType::Int64, values.into_iter().map(Value::Int64).collect()))
		.collect();
	let bound = DeltaEncoding::new().bind(&user_fields, &config()).unwrap();
	let stored = bound.encode(user_arrays).unwrap();
	let mut schema = Vec::new();
	let mut columns = Vec::new();
	for (field, array) in bound.stored_fields().into_iter().zip(stored) {
		columns.push(ColumnChunks::new(
			field.field_type.value_type.clone(),
			field.nullable,
			field.field_type.clone(),
			vec![array],
		));
		schema.push((field.name.clone(), ValueType::Int64, false));
	}
	let system = [
		(SystemColumn::RowNumbers, (1..=rows as u64).map(Value::Uint64).collect::<Vec<_>>()),
		(SystemColumn::CreatedAt, vec![Value::DateTime(DateTime::default()); rows]),
		(SystemColumn::UpdatedAt, vec![Value::DateTime(DateTime::default()); rows]),
		(SystemColumn::CommitVersion, vec![Value::Uint64(7); rows]),
	];
	for (column, values) in system {
		columns.push(chunks(column.ty(), values));
		schema.push((column.name().to_string(), column.ty(), false));
	}
	BlockData::new(Arc::new(schema), columns).with_block_encoding(Some(BlockEncodingHeader {
		name: DELTA.to_string(),
		version,
		config: serialize_encoding_config(&config()),
		user: user_columns,
	}))
}

fn delta_decoder() -> BlockDecoder {
	BlockDecoder::new(BlockEncodings::builder().register(DELTA, DeltaEncoding::new).configure())
}

fn decoded(result: Result<BlockData, ValueError>) -> BlockData {
	result.unwrap()
}

fn read_all(data: BlockData) -> (Vec<String>, Vec<Row>) {
	let names = data.schema.iter().map(|(name, _, _)| name.clone()).collect();
	let reader = BlockReader::new(Arc::new(data), 1024, new_session());
	let batches = reader.collect::<Result<Vec<_>, ValueError>>().unwrap();
	(names, batches.into_iter().flatten().collect())
}

fn cells(read: &(Vec<String>, Vec<Row>), name: &str) -> Vec<Value> {
	let index = read.0.iter().position(|column| column == name).unwrap();
	read.1.iter().map(|row| row.overlay()[index].clone()).collect()
}

fn error_of(result: Result<BlockData, ValueError>) -> (String, String) {
	let Err(err) = result else {
		panic!("expected the decode to fail");
	};
	(err.0.code.clone(), err.0.message.clone())
}

#[test]
fn unknown_name_fails() {
	let decoder = BlockDecoder::new(BlockEncodings::empty());
	let (code, message) = error_of(decoder.decode(encoded_block(vec![1, 2], vec![5, 6], 1)));
	assert_eq!(code, "BENC_001");
	assert!(message.contains(DELTA), "the error must name the encoding: {message}");
}

#[test]
fn newer_version_fails() {
	let (code, message) = error_of(delta_decoder().decode(encoded_block(vec![1, 2], vec![5, 6], 2)));
	assert_eq!(code, "BENC_002");
	assert!(message.contains('2') && message.contains('1'), "the error must name both versions: {message}");
}

#[test]
fn a_decode_that_drops_a_user_column_fails() {
	let decoder = BlockDecoder::new(BlockEncodings::builder().register(DELTA, || Truncating).configure());
	let (code, message) = error_of(decoder.decode(encoded_block(vec![1, 2, 3], vec![5, 6, 9], 1)));
	assert_eq!(code, "BENC_011");
	assert!(message.contains(DELTA), "the error must name the encoding: {message}");
}

#[test]
fn system_columns_rejoin_in_order() {
	let data = decoded(delta_decoder().decode(encoded_block(vec![1, 2, 3], vec![5, 6, 9], 1)));
	let schema: Vec<_> = data.schema.iter().map(|(name, ty, _)| (name.as_str(), ty.clone())).collect();
	assert_eq!(
		schema,
		vec![
			("ts", ValueType::Int64),
			("value", ValueType::Int64),
			(SystemColumn::RowNumbers.name(), ValueType::Uint64),
			(SystemColumn::CreatedAt.name(), ValueType::DateTime),
			(SystemColumn::UpdatedAt.name(), ValueType::DateTime),
			(SystemColumn::CommitVersion.name(), ValueType::Uint64),
		]
	);
	assert!(data.block_encoding.is_none(), "a decoded block must not carry the header into the reader");
	let read = read_all(data);
	let commit: Vec<u64> = cells(&read, SystemColumn::CommitVersion.name())
		.into_iter()
		.map(|value| match value {
			Value::Uint64(value) => value,
			other => panic!("expected a uint64 cell, got {other:?}"),
		})
		.collect();
	assert_eq!(commit, vec![7, 7, 7]);
}
