// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::store::series::shape::serialize_encoding_config;
use reifydb_core::interface::catalog::{
	column::{Column, ColumnIndex},
	id::{buffer::SeriesId, column::ColumnId, object::NamespaceId},
	series::{Series, SeriesEncoding, SeriesKey},
};
use reifydb_engine::vm::volcano::scan::column_encode::{compress_columns, encode_series_block};
use reifydb_extension::block_encoding::{BlockEncoding, BlockField, BoundBlockEncoding, registry::BlockEncodings};
use reifydb_store_column::{
	block::BlockData,
	compress::Compressor,
	native::{ColumnWriter, NativeColumn, with_nullable},
	session::new_session,
};
use reifydb_test_harness::block_encoding::{DELTA, DeltaEncoding};
use reifydb_value::{
	error::ValueError,
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, sumtype::SumTypeId, value_type::field::FieldType,
	},
};
use vortex_array::{ArrayRef as VortexArrayRef, IntoArray, arrays::PrimitiveArray};

use super::*;

type Columns = Vec<NativeColumn>;

#[derive(Clone, Copy)]
enum Fault {
	DropRow,
	ExtraField,
	RewriteTag,
	Lossy,
}

struct Faulty(Fault);

impl BlockEncoding for Faulty {
	fn version(&self) -> u32 {
		1
	}

	fn bind(
		&self,
		user: &[BlockField],
		_config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError> {
		Ok(Box::new(BoundFaulty {
			fault: self.0,
			user: user.to_vec(),
		}))
	}
}

struct BoundFaulty {
	fault: Fault,
	user: Vec<BlockField>,
}

impl BoundFaulty {
	fn index_of(&self, name: &str) -> usize {
		self.user.iter().position(|field| field.name == name).unwrap()
	}
}

impl BoundBlockEncoding for BoundFaulty {
	fn stored_fields(&self) -> Vec<BlockField> {
		self.user.clone()
	}

	fn encode(&self, user: Vec<VortexArrayRef>) -> Result<Vec<VortexArrayRef>, ValueError> {
		let rows = user[0].len();
		match self.fault {
			Fault::DropRow => Ok(user.into_iter().map(|array| array.slice(0..rows - 1).unwrap()).collect()),
			Fault::ExtraField => {
				let mut columns = user;
				columns.push(PrimitiveArray::from_iter(vec![0i64; rows]).into_array());
				Ok(columns)
			}
			Fault::RewriteTag => {
				let index = self.index_of("tag");
				let mut columns = user;
				columns[index] = PrimitiveArray::from_iter(vec![9u8; rows]).into_array();
				Ok(columns)
			}
			Fault::Lossy => Ok(user),
		}
	}

	fn decode(&self, _version: u32, stored: Vec<VortexArrayRef>) -> Result<Vec<VortexArrayRef>, ValueError> {
		match self.fault {
			Fault::Lossy => {
				let index = self.index_of("value");
				let rows = stored[0].len();
				let mut columns = stored;
				columns[index] = PrimitiveArray::from_iter(vec![0i64; rows]).into_array();
				Ok(columns)
			}
			_ => Ok(stored),
		}
	}
}

fn column(name: &str, ty: ValueType) -> Column {
	Column {
		id: ColumnId(1),
		name: name.into(),
		constraint: TypeConstraint::unconstrained(ty),
		properties: vec![],
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	}
}

fn series(key: &str, tagged: bool, encoding: Option<(&str, Vec<(String, Value)>)>) -> Series {
	Series {
		id: SeriesId(1),
		namespace: NamespaceId(1),
		name: "prices".into(),
		columns: vec![column("ts", ValueType::Int64), column("value", ValueType::Int64)],
		tag: tagged.then_some(SumTypeId(1)),
		key: SeriesKey::Integer {
			column: key.into(),
		},
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::None,
		encoding: encoding.map(|(name, config)| SeriesEncoding {
			name: name.into(),
			config: serialize_encoding_config(&config),
		}),
	}
}

fn delta_on(column: &str) -> Option<(&'static str, Vec<(String, Value)>)> {
	Some((DELTA, vec![("column".to_string(), Value::Utf8(column.to_string()))]))
}

fn schema(series: &Series) -> Vec<(String, ValueType)> {
	let mut schema = vec![("ts".to_string(), ValueType::Int64)];
	if series.tag.is_some() {
		schema.push(("tag".to_string(), ValueType::Uint8));
	}
	schema.push(("value".to_string(), ValueType::Int64));
	schema.extend(system_column_schema(&series.time, false));
	schema
}

fn cells(name: &str, keys: &[i64], values: &[i64]) -> Vec<Value> {
	let rows = keys.len();
	match SystemColumn::from_name(name) {
		Some(SystemColumn::RowNumbers) => (1..=rows as u64).map(Value::Uint64).collect(),
		Some(SystemColumn::CreatedAt | SystemColumn::UpdatedAt) => vec![Value::DateTime(DateTime::default()); rows],
		Some(SystemColumn::CommitVersion) => vec![Value::Uint64(7); rows],
		Some(other) => panic!("the fixture has no cells for {}", other.name()),
		None => match name {
			"ts" => keys.iter().copied().map(Value::Int64).collect(),
			"tag" => vec![Value::Uint8(1); rows],
			"value" => values.iter().copied().map(Value::Int64).collect(),
			other => panic!("the fixture has no cells for {other}"),
		},
	}
}

fn columns(series: &Series, keys: Vec<i64>, values: Vec<i64>) -> Columns {
	schema(series)
		.into_iter()
		.map(|(name, ty)| {
			let field_type = FieldType::from(ty.clone());
			let mut writer = ColumnWriter::new(&field_type);
			for cell in cells(&name, &keys, &values) {
				writer.append_value(cell).unwrap();
			}
			NativeColumn {
				name,
				ty,
				field_type,
				array: writer.finish(),
			}
		})
		.collect()
}

fn compressor() -> Compressor {
	Compressor::new(new_session())
}

fn registry() -> BlockEncodings {
	BlockEncodings::builder()
		.register(DELTA, DeltaEncoding::new)
		.register("drop_row", || Faulty(Fault::DropRow))
		.register("extra_field", || Faulty(Fault::ExtraField))
		.register("rewrite_tag", || Faulty(Fault::RewriteTag))
		.register("lossy", || Faulty(Fault::Lossy))
		.configure()
}

fn encode(series: &Series, columns: Columns) -> Result<BlockData, ValueError> {
	encode_series_block(columns, series, series.encoding.as_ref().unwrap(), &registry(), &compressor())
}

#[test]
fn an_empty_bucket_scanned_with_nullable_fields_encodes_with_the_catalog_fields() {
	let encoded = series("ts", false, delta_on("value"));
	let nullable: Columns = columns(&encoded, vec![], vec![])
		.into_iter()
		.map(|mut column| {
			if SystemColumn::from_name(&column.name).is_none() {
				column.field_type = with_nullable(column.field_type, true);
			}
			column
		})
		.collect();
	let data = encode(&encoded, nullable).unwrap();
	assert_eq!(data.len(), 0);
	let header = data.block_encoding.expect("an encoded block must carry its header");
	assert!(header.user.iter().all(|column| !column.nullable), "{:?}", header.user);
}

fn error_of(result: Result<BlockData, ValueError>) -> (String, String) {
	let Err(ValueError(diagnostic)) = result else {
		panic!("expected the seal to fail");
	};
	(diagnostic.code.clone(), diagnostic.message.clone())
}

fn names(data: &BlockData) -> Vec<String> {
	data.schema.iter().map(|(name, _, _)| name.clone()).collect()
}

#[test]
fn table_build_is_byte_identical_after_split() {
	let plain = series("ts", false, None);
	let joined = block_data_from_batches(
		schema(&plain),
		batches(&plain, vec![1, 2, 3], vec![10, 20, 30]),
		CommitVersion(7),
		&compressor(),
	)
	.unwrap();
	let split = compress_columns(columns(&plain, vec![1, 2, 3], vec![10, 20, 30]), &compressor()).unwrap();
	assert_eq!(*joined.schema, *split.schema);
	assert!(joined.block_encoding.is_none(), "a plain build must never carry a block encoding header");
	let session = new_session();
	assert_eq!(block_stats(&joined, &session).unwrap(), block_stats(&split, &session).unwrap());
}

#[test]
fn stats_come_from_user_columns() {
	let encoded = series("ts", false, delta_on("value"));
	let stats = stats_from_arrow(&columns(&encoded, vec![1, 2, 3], vec![10, 20, 30]), &new_session()).unwrap();
	let names: Vec<_> = stats.iter().map(|stat| stat.column.clone()).collect();
	assert!(names.contains(&"value".to_string()), "stats must name the user column: {names:?}");
	assert!(!names.iter().any(|name| name == "value_delta"), "stats must not name stored columns: {names:?}");
}

#[test]
fn encode_rejects_a_row_count_change() {
	let dropping = series("ts", false, Some(("drop_row", vec![])));
	let (code, message) = error_of(encode(&dropping, columns(&dropping, vec![1, 2, 3], vec![1, 2, 3])));
	assert_eq!(code, "BENC_003");
	assert!(message.contains("drop_row"), "the error must name the encoding: {message}");
}

#[test]
fn encode_rejects_a_changed_key_column() {
	let key_delta = series("ts", false, delta_on("ts"));
	let (code, message) = error_of(encode(&key_delta, columns(&key_delta, vec![5, 7, 9], vec![1, 2, 3])));
	assert_eq!(code, "BENC_005");
	assert!(message.contains("ts"), "the error must name the key column: {message}");
}

#[test]
fn encode_rejects_stored_fields_other_than_declared() {
	let extra = series("ts", false, Some(("extra_field", vec![])));
	let (code, message) = error_of(encode(&extra, columns(&extra, vec![1, 2], vec![1, 2])));
	assert_eq!(code, "BENC_006");
	assert!(message.contains("extra_field"), "the error must name the encoding: {message}");
}

#[test]
fn seal_rejects_user_fields_that_differ_from_the_catalog() {
	let encoded = series("ts", false, delta_on("value"));
	let mut drifted = columns(&encoded, vec![1, 2], vec![1, 2]);
	drifted[1].field_type = with_nullable(drifted[1].field_type.clone(), true);
	let (code, message) = error_of(encode(&encoded, drifted));
	assert_eq!(code, "BENC_010");
	assert!(message.contains("prices"), "the error must name the series: {message}");
}

#[test]
fn encode_rejects_a_changed_tag_column() {
	let tagged = series("ts", true, Some(("rewrite_tag", vec![])));
	let (code, message) = error_of(encode(&tagged, columns(&tagged, vec![1, 2], vec![1, 2])));
	assert_eq!(code, "BENC_005");
	assert!(message.contains("tag"), "the error must name the tag column: {message}");
}

#[test]
fn plain_series_stats_equal_the_old_compressed_stats() {
	let plain = series("ts", false, None);
	let session = new_session();
	let data = compress_columns(columns(&plain, vec![1, 5, 3], vec![9, 2, 4]), &compressor()).unwrap();
	assert_eq!(
		stats_from_arrow(&columns(&plain, vec![1, 5, 3], vec![9, 2, 4]), &session).unwrap(),
		block_stats(&data, &session).unwrap()
	);
}

#[test]
fn system_columns_bypass_the_encoding() {
	let encoded = series("ts", false, delta_on("value"));
	let data = encode(&encoded, columns(&encoded, vec![1, 2, 3], vec![10, 20, 30])).unwrap();
	let header = data.block_encoding.clone().expect("an encoded block must carry its header");
	assert!(header.user.iter().all(|column| SystemColumn::from_name(&column.name).is_none()));
	let names = names(&data);
	assert_eq!(&names[..2], &["ts".to_string(), "value_delta".to_string()]);
	assert!(names.contains(&SystemColumn::CommitVersion.name().to_string()));
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "is lossy")]
fn lossy_encoding_panics_under_assertions() {
	let lossy = series("ts", false, Some(("lossy", vec![])));
	let _ = encode(&lossy, columns(&lossy, vec![1, 2], vec![3, 4]));
}
