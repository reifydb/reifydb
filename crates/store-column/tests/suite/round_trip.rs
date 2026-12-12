// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use reifydb_runtime::io::fs::{Create, Open, Pwrite, memory::MemoryFs};
use reifydb_store_column::{
	block::BlockData,
	compress::Compressor,
	native::{ColumnWriter, column_values},
	persist::{BlockHandle, serialize_block},
	reader::BlockReader,
	session::new_session,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
		constraint::{bytes::FieldBytes, precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::{DictionaryEntryId, DictionaryId},
		digest::Digest,
		duration::Duration,
		identity::IdentityId,
		system_columns::SystemColumn,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use uuid::Uuid;
use vortex_session::VortexSession;

type Column = (String, FieldType, Vec<Value>);

type Restored = (FieldType, Vec<Value>);

fn load(bytes: &[u8], session: &VortexSession) -> Result<BlockData, ValueError> {
	let fs = MemoryFs::new();
	let path = Path::new("/block.borg");
	let written = fs.create(path, bytes.len() as u64).unwrap().pwrite(0, bytes).unwrap();
	assert_eq!(written, bytes.len(), "the fixture file must hold every byte");
	BlockHandle::open(fs.open(path).unwrap(), session.clone())?.read(None)
}

fn named_column(name: &str, ty: ValueType, values: Vec<Value>) -> Column {
	(name.to_string(), FieldType::from(ty), values)
}

fn column(ty: ValueType, values: Vec<Value>) -> Column {
	named_column("c", ty, values)
}

fn optional(ty: ValueType, values: Vec<Option<Value>>) -> Column {
	let holds_none = values.iter().any(Option::is_none);
	let values = values.into_iter().map(|value| value.unwrap_or_else(|| Value::none_of(ty.clone()))).collect();
	match holds_none {
		true => optional_column(ty, values),
		false => column(ty, values),
	}
}

fn masked(ty: ValueType, values: Vec<Value>, defined: Vec<bool>) -> Column {
	assert_eq!(values.len(), defined.len(), "the defined mask fits the column");
	optional(ty, values.into_iter().zip(defined).map(|(value, defined)| defined.then_some(value)).collect())
}

fn none_typed(ty: ValueType, len: usize) -> Column {
	optional_column(ty.clone(), vec![Value::none_of(ty); len])
}

fn any(value: Value) -> Value {
	Value::Any(Box::new(value))
}

fn any_optional(name: &str, values: Vec<Option<Value>>) -> Column {
	let (_, field_type, values) =
		optional(ValueType::Any, values.into_iter().map(|value| value.map(any)).collect());
	(name.to_string(), field_type, values)
}

fn values<T>(data: impl IntoIterator<Item = T>, to_value: impl Fn(T) -> Value) -> Vec<Value> {
	data.into_iter().map(to_value).collect()
}

fn system_columns(rows: usize) -> Vec<Column> {
	vec![
		named_column(
			SystemColumn::RowNumbers.name(),
			ValueType::Uint64,
			values(1..=rows as u64, Value::Uint64),
		),
		named_column(
			SystemColumn::CreatedAt.name(),
			ValueType::DateTime,
			vec![Value::DateTime(DateTime::from_nanos(1)); rows],
		),
		named_column(
			SystemColumn::UpdatedAt.name(),
			ValueType::DateTime,
			vec![Value::DateTime(DateTime::from_nanos(2)); rows],
		),
	]
}

fn round_trip_all(label: &str, columns: &[Column]) -> Vec<Restored> {
	let rows = columns[0].2.len();
	let compressor = Compressor::new(new_session());
	let mut schema = Vec::new();
	let mut chunks = Vec::new();
	for (name, field_type, column) in system_columns(rows).iter().chain(columns) {
		let ty = field_type.value_type.clone();
		let mut writer = ColumnWriter::new(field_type);
		for value in column {
			writer.append_value(value.clone()).unwrap_or_else(|err| panic!("{label}: write failed: {err}"));
		}
		let compressed = compressor
			.compress(ty.clone(), field_type.clone(), writer.finish())
			.unwrap_or_else(|err| panic!("{label}: compress failed: {err}"));
		schema.push((name.clone(), ty, compressed.nullable));
		chunks.push(compressed);
	}
	let data = BlockData::new(Arc::new(schema), chunks);
	let bytes =
		serialize_block(&data, &new_session()).unwrap_or_else(|err| panic!("{label}: persist failed: {err}"));
	let session = new_session();
	let restored = load(&bytes, &session).unwrap_or_else(|err| panic!("{label}: load failed: {err}"));
	let restored = Arc::new(restored);
	let layout = restored.layout().unwrap_or_else(|err| panic!("{label}: layout failed: {err}"));
	let mut reader = BlockReader::new(Arc::clone(&restored), rows.max(1), session.clone());
	match reader.next() {
		Some(batch) => {
			let batch = batch.unwrap_or_else(|err| panic!("{label}: read failed: {err}"));
			assert!(reader.next().is_none(), "{label}: a batch as large as the block must hold every row");
			columns.iter()
				.map(|(name, _, _)| {
					let index = layout.position(name).unwrap_or_else(|| panic!("{name} missing"));
					let (_, chunks) = restored.column_by_name(name).unwrap();
					(
						chunks.field_type.clone(),
						batch.iter().map(|row| row.overlay()[index].clone()).collect(),
					)
				})
				.collect()
		}
		None => {
			assert_eq!(rows, 0, "{label}: the reader yielded no batch for a block with rows");
			columns.iter()
				.map(|(name, _, _)| {
					let (_, chunks) = restored.column_by_name(name).unwrap();
					let values = column_values(&chunks.chunks[0], &chunks.field_type, &session)
						.unwrap_or_else(|err| panic!("{label}: export failed: {err}"));
					(chunks.field_type.clone(), values)
				})
				.collect()
		}
	}
}

fn mismatches(label: &str, input: &Column, output: &Restored) -> Vec<String> {
	let mut out = Vec::new();
	let (expected, actual) = (&input.1, &output.0);
	if expected != actual {
		out.push(format!("{label}: field type {actual:?}, expected {expected:?}"));
	}
	if input.2.len() != output.1.len() {
		out.push(format!("{label}: {} rows, expected {}", output.1.len(), input.2.len()));
		return out;
	}
	for (row, (want, got)) in input.2.iter().zip(&output.1).enumerate() {
		if want != got {
			out.push(format!("{label}: row {row} read back {got:?}, expected {want:?}"));
		}
	}
	out
}

fn assert_all_round_trip(fixtures: Vec<(&str, Column)>) {
	let mut failures = Vec::new();
	for (label, column) in &fixtures {
		let output = round_trip_all(label, std::slice::from_ref(column)).remove(0);
		failures.extend(mismatches(label, column, &output));
	}
	assert!(failures.is_empty(), "columns changed across compress, persist and reload:\n{}", failures.join("\n"));
}

fn uuid7_bits(i: u128) -> Uuid {
	Uuid::from_u128(((i + 1) << 80) | (0x7 << 76) | (0x2 << 62))
}

fn digest_type() -> ValueType {
	ValueType::digest(ValueType::Float64, 10_000)
}

fn digest_of(values: &[f64]) -> Digest {
	let mut digest = Digest::new(ValueType::Float64, 10_000).unwrap();
	for value in values {
		digest.add_value(&Value::float64(*value)).unwrap();
	}
	digest
}

fn digest_value(values: &[f64]) -> Value {
	Value::Digest(Box::new(digest_of(values)))
}

fn digest_column() -> Column {
	optional(digest_type(), vec![Some(digest_value(&[1.0, 2.5, -4.0])), None])
}

fn optional_column(ty: ValueType, values: Vec<Value>) -> Column {
	(
		"c".to_string(),
		FieldType {
			optional: true,
			..FieldType::from(ty)
		},
		values,
	)
}

fn placeholder_int32() -> Column {
	masked(ValueType::Int32, values([1, 99, 3, 4], Value::Int32), vec![true, false, true, true])
}

fn with_dictionary_id(column: Column, id: DictionaryId) -> Column {
	let (name, field_type, values) = column;
	(
		name,
		FieldType {
			dictionary_id: Some(id),
			..field_type
		},
		values,
	)
}

fn decimal_type(precision: Precision, scale: Scale) -> ValueType {
	ValueType::Decimal {
		precision,
		scale,
	}
}

fn decimals<const N: usize>(texts: [&str; N]) -> Vec<Value> {
	texts.into_iter().map(decimal_value).collect()
}

fn decimal_value(text: &str) -> Value {
	Value::Decimal(text.parse::<Decimal>().unwrap())
}

fn dictionary_type() -> ValueType {
	ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))
}

fn dictionary_value(entry: DictionaryEntryId) -> Value {
	Value::dictionary_id(entry, TypeSpec::bare(ValueType::Utf8))
}

fn dictionary_ids(entries: impl IntoIterator<Item = DictionaryEntryId>) -> Column {
	column(dictionary_type(), values(entries, dictionary_value))
}

fn int32_utf8_tuple() -> Value {
	Value::tuple(
		vec![Value::Int32(1), Value::Utf8("y".to_string())],
		vec![TypeSpec::bare(ValueType::Int32), TypeSpec::bare(ValueType::Utf8)],
	)
}

fn utf8s<'a>(data: impl IntoIterator<Item = &'a str>) -> Vec<Value> {
	values(data, |text| Value::Utf8(text.to_string()))
}

fn serde_pin_fixtures() -> Vec<(&'static str, Column)> {
	vec![
		("bool", column(ValueType::Bool, values([true, false, true], Value::Bool))),
		("float32", column(ValueType::Float32, values([f32::MIN, -0.0, 1.5, f32::MAX], Value::float32))),
		("float64", column(ValueType::Float64, values([f64::MIN, -0.0, 2.25, f64::MAX], Value::float64))),
		("int8", column(ValueType::Int8, values([i8::MIN, 0, i8::MAX], Value::Int8))),
		("int16", column(ValueType::Int16, values([i16::MIN, 0, i16::MAX], Value::Int16))),
		("int32", column(ValueType::Int32, values([i32::MIN, 0, i32::MAX], Value::Int32))),
		("int64", column(ValueType::Int64, values([i64::MIN, 0, i64::MAX], Value::Int64))),
		("int128", column(ValueType::Int128, values([i128::MIN, 0, i128::MAX], Value::Int128))),
		("uint8", column(ValueType::Uint8, values([0, 1, u8::MAX], Value::Uint8))),
		("uint16", column(ValueType::Uint16, values([0, 1, u16::MAX], Value::Uint16))),
		("uint32", column(ValueType::Uint32, values([0, 1, u32::MAX], Value::Uint32))),
		("uint64", column(ValueType::Uint64, values([0, 1, u64::MAX], Value::Uint64))),
		("uint128", column(ValueType::Uint128, values([0, 1, u128::MAX], Value::Uint128))),
		("utf8", column(ValueType::Utf8, utf8s(["a", "", "h\u{e9}llo"]))),
		(
			"date",
			column(
				ValueType::Date,
				values(
					[
						Date::from_ymd(1970, 1, 1).unwrap(),
						Date::from_ymd(1900, 2, 28).unwrap(),
						Date::from_ymd(2026, 9, 22).unwrap(),
					],
					Value::Date,
				),
			),
		),
		(
			"datetime",
			column(
				ValueType::DateTime,
				values(
					[DateTime::from_nanos(0), DateTime::from_nanos(1_758_500_000_123_456_789)],
					Value::DateTime,
				),
			),
		),
		(
			"time",
			column(
				ValueType::Time,
				values(
					[
						Time::from_hms_nano(0, 0, 0, 0).unwrap(),
						Time::from_hms_nano(23, 59, 59, 999_999_999).unwrap(),
					],
					Value::Time,
				),
			),
		),
		(
			"duration",
			column(
				ValueType::Duration,
				values(
					[
						Duration::new(0, 0, 0).unwrap(),
						Duration::new(1, 2, 3).unwrap(),
						Duration::new(-14, -30, -86_400_000_000_000).unwrap(),
					],
					Value::Duration,
				),
			),
		),
		(
			"identity_id",
			column(
				ValueType::IdentityId,
				values(
					[IdentityId(Uuid7(uuid7_bits(0))), IdentityId(Uuid7(uuid7_bits(1)))],
					Value::IdentityId,
				),
			),
		),
		(
			"uuid4",
			column(
				ValueType::Uuid4,
				vec![Value::Uuid4(Uuid4(Uuid::from_u128(0x0123_4567_89ab_4cde_8f01_2345_6789_abcd)))],
			),
		),
		("uuid7", column(ValueType::Uuid7, values([Uuid7(uuid7_bits(2)), Uuid7(uuid7_bits(3))], Value::Uuid7))),
		("blob", column(ValueType::Blob, values([Blob::new(vec![]), Blob::new(vec![0, 255, 7])], Value::Blob))),
		(
			"decimal",
			column(
				decimal_type(Precision::MAX, Scale::new(6)),
				decimals(["0", "-1.5", "123456789012345678901234567890.000001"]),
			),
		),
		("any", any_optional("c", vec![Some(Value::Int32(7)), Some(Value::Utf8("x".to_string())), None])),
		(
			"any_typed_list",
			column(
				ValueType::list(TypeSpec::bare(ValueType::Int32)),
				vec![
					Value::list(
						vec![Value::Int32(1), Value::Int32(2)],
						TypeSpec::bare(ValueType::Int32),
					),
					Value::list(vec![], TypeSpec::bare(ValueType::Int32)),
				],
			),
		),
		("dictionary_id", dictionary_ids([DictionaryEntryId::U32(1), DictionaryEntryId::U32(u32::MAX)])),
		("dictionary_id_u16", dictionary_ids([DictionaryEntryId::U128(u128::MAX)])),
		("option_int32", masked(ValueType::Int32, values([1, 0, -3], Value::Int32), vec![true, false, true])),
		("option_utf8", masked(ValueType::Utf8, utf8s(["a", ""]), vec![true, false])),
		("none_typed_int64", none_typed(ValueType::Int64, 2)),
		("digest", digest_column()),
	]
}

fn zero_none_fixtures() -> Vec<(&'static str, Column)> {
	vec![("zero_rows_int32_from_builder", optional_column(ValueType::Int32, vec![]))]
}

fn all_none_fixtures() -> Vec<(&'static str, Column)> {
	vec![
		("all_none_bool", none_typed(ValueType::Bool, 3)),
		("all_none_utf8", none_typed(ValueType::Utf8, 3)),
		("all_none_uuid4", none_typed(ValueType::Uuid4, 3)),
		("all_none_uuid7", none_typed(ValueType::Uuid7, 3)),
		("all_none_date", none_typed(ValueType::Date, 3)),
		("all_none_datetime", none_typed(ValueType::DateTime, 3)),
		("all_none_time", none_typed(ValueType::Time, 3)),
		("all_none_duration", none_typed(ValueType::Duration, 3)),
		("all_none_float64", none_typed(ValueType::Float64, 3)),
		("all_none_blob", none_typed(ValueType::Blob, 3)),
	]
}

fn option_kind_fixtures() -> Vec<(&'static str, Column)> {
	let some_none_some = || vec![true, false, true];
	vec![
		(
			"option_float32",
			masked(ValueType::Float32, values([1.5, 0.0, f32::MIN], Value::float32), some_none_some()),
		),
		(
			"option_float64",
			masked(ValueType::Float64, values([-2.25, 0.0, f64::MAX], Value::float64), some_none_some()),
		),
		("option_int8", masked(ValueType::Int8, values([i8::MIN, 0, i8::MAX], Value::Int8), some_none_some())),
		(
			"option_int16",
			masked(ValueType::Int16, values([i16::MIN, 0, i16::MAX], Value::Int16), some_none_some()),
		),
		(
			"option_int64",
			masked(ValueType::Int64, values([i64::MIN, 0, i64::MAX], Value::Int64), some_none_some()),
		),
		("option_uint8", masked(ValueType::Uint8, values([1, 0, u8::MAX], Value::Uint8), some_none_some())),
		("option_uint16", masked(ValueType::Uint16, values([1, 0, u16::MAX], Value::Uint16), some_none_some())),
		("option_uint32", masked(ValueType::Uint32, values([1, 0, u32::MAX], Value::Uint32), some_none_some())),
		("option_uint64", masked(ValueType::Uint64, values([1, 0, u64::MAX], Value::Uint64), some_none_some())),
		(
			"option_date",
			masked(
				ValueType::Date,
				values(
					[
						Date::from_ymd(1900, 2, 28).unwrap(),
						Date::default(),
						Date::from_ymd(2026, 9, 22).unwrap(),
					],
					Value::Date,
				),
				some_none_some(),
			),
		),
		(
			"option_datetime",
			masked(
				ValueType::DateTime,
				values(
					[
						DateTime::from_nanos(1),
						DateTime::default(),
						DateTime::from_nanos(1_758_500_000_123_456_789),
					],
					Value::DateTime,
				),
				some_none_some(),
			),
		),
		(
			"option_time",
			masked(
				ValueType::Time,
				values(
					[
						Time::from_hms_nano(1, 2, 3, 4).unwrap(),
						Time::default(),
						Time::from_hms_nano(23, 59, 59, 999_999_999).unwrap(),
					],
					Value::Time,
				),
				some_none_some(),
			),
		),
		(
			"option_duration",
			masked(
				ValueType::Duration,
				values(
					[
						Duration::new(1, 2, 3).unwrap(),
						Duration::default(),
						Duration::new(-14, -30, -86_400_000_000_000).unwrap(),
					],
					Value::Duration,
				),
				some_none_some(),
			),
		),
		(
			"option_uuid4",
			masked(
				ValueType::Uuid4,
				values(
					[
						Uuid4(Uuid::from_u128(0x0123_4567_89ab_4cde_8f01_2345_6789_abcd)),
						Uuid4::default(),
					],
					Value::Uuid4,
				),
				vec![true, false],
			),
		),
		(
			"option_uuid7",
			masked(
				ValueType::Uuid7,
				values([Uuid7(uuid7_bits(5)), Uuid7::default()], Value::Uuid7),
				vec![true, false],
			),
		),
		(
			"option_identity_id",
			masked(
				ValueType::IdentityId,
				values(
					[
						IdentityId(Uuid7(Uuid::from_u128(
							0x0000_0000_0001_7000_8000_0000_0000_0000,
						))),
						IdentityId::default(),
					],
					Value::IdentityId,
				),
				vec![true, false],
			),
		),
		(
			"option_blob",
			masked(
				ValueType::Blob,
				values([Blob::new(vec![0, 255, 7]), Blob::default(), Blob::new(vec![])], Value::Blob),
				some_none_some(),
			),
		),
		(
			"option_tuple",
			optional(
				ValueType::tuple(vec![
					TypeSpec::bare(ValueType::Int32),
					TypeSpec::bare(ValueType::Utf8),
				]),
				vec![Some(int32_utf8_tuple()), None],
			),
		),
		(
			"option_typed_list",
			optional(
				ValueType::list(TypeSpec::bare(ValueType::Int32)),
				vec![
					Some(Value::list(
						vec![Value::Int32(1), Value::Int32(2)],
						TypeSpec::bare(ValueType::Int32),
					)),
					None,
				],
			),
		),
	]
}

fn dictionary_fixtures() -> Vec<(&'static str, Column)> {
	vec![(
		"option_dictionary_id_with_dictionary",
		with_dictionary_id(
			masked(
				dictionary_type(),
				values(
					[
						DictionaryEntryId::U32(7),
						DictionaryEntryId::U8(0),
						DictionaryEntryId::U64(9),
					],
					dictionary_value,
				),
				vec![true, false, true],
			),
			DictionaryId(42),
		),
	)]
}

fn placeholder_fixtures() -> Vec<(&'static str, Column)> {
	vec![
		("placeholder_int32", placeholder_int32()),
		("placeholder_utf8", masked(ValueType::Utf8, utf8s(["a", "zz", "c"]), vec![true, false, true])),
	]
}

fn wide_int_and_dictionary_fixtures() -> Vec<(&'static str, Column)> {
	vec![
		(
			"dictionary_id_with_some_dictionary_id",
			with_dictionary_id(
				dictionary_ids([DictionaryEntryId::U32(1), DictionaryEntryId::U32(2)]),
				DictionaryId(42),
			),
		),
		("dictionary_id_u8_rows", dictionary_ids([DictionaryEntryId::U8(1), DictionaryEntryId::U8(u8::MAX)])),
		(
			"dictionary_id_u16_rows",
			dictionary_ids([DictionaryEntryId::U16(1), DictionaryEntryId::U16(u16::MAX)]),
		),
		(
			"dictionary_id_u64_rows",
			dictionary_ids([DictionaryEntryId::U64(1), DictionaryEntryId::U64(u64::MAX)]),
		),
		(
			"dictionary_id_mixed_width_rows",
			dictionary_ids([
				DictionaryEntryId::U8(3),
				DictionaryEntryId::U32(7),
				DictionaryEntryId::U64(9),
				DictionaryEntryId::U128(1),
			]),
		),
		(
			"dictionary_id_u8_zero_placeholder_rows",
			dictionary_ids([DictionaryEntryId::U8(0), DictionaryEntryId::U8(0), DictionaryEntryId::U8(0)]),
		),
		(
			"option_int128_with_none_row",
			masked(
				ValueType::Int128,
				values([i128::MIN, 0, i128::MAX], Value::Int128),
				vec![true, false, true],
			),
		),
		(
			"option_uint128_with_none_row",
			masked(ValueType::Uint128, values([1, 0, u128::MAX], Value::Uint128), vec![true, false, true]),
		),
		(
			"option_dictionary_id_with_none_row",
			masked(
				dictionary_type(),
				values(
					[
						DictionaryEntryId::U32(7),
						DictionaryEntryId::U8(0),
						DictionaryEntryId::U64(9),
					],
					dictionary_value,
				),
				vec![true, false, true],
			),
		),
	]
}

fn mixed_scale_decimal() -> Column {
	column(
		decimal_type(Precision::new(12), Scale::new(7)),
		decimals(["1.5", "1.50", "1.500", "0", "0.00", "-0.0", "0.0000001", "1E+3", "-123.4500", "100"]),
	)
}

fn digest_fixtures() -> Vec<(&'static str, Column)> {
	vec![("option_digest_none_slot", optional(digest_type(), vec![Some(digest_value(&[1.0, 2.5, -4.0])), None]))]
}

fn bignum_any_and_digest_fixtures() -> Vec<(&'static str, Column)> {
	vec![
		("decimal_mixed_input_scales", mixed_scale_decimal()),
		(
			"decimal_declared_precision_and_scale",
			column(decimal_type(Precision::new(10), Scale::new(2)), decimals(["1.25", "-0.5"])),
		),
		(
			"option_decimal_with_none_row",
			masked(
				decimal_type(Precision::MAX, Scale::new(2)),
				vec![decimal_value("1.50"), Value::Decimal(Decimal::default())],
				vec![true, false],
			),
		),
		("option_any_with_none_row", any_optional("c", vec![Some(Value::Utf8("a".to_string())), None])),
		("digest_with_none_slot", optional(digest_type(), vec![Some(digest_value(&[1.0, 2.5, -4.0])), None])),
		(
			"record_typed_any_with_placeholder",
			column(
				ValueType::record(vec![
					("a".to_string(), TypeSpec::bare(ValueType::Int32)),
					("b".to_string(), TypeSpec::bare(ValueType::Utf8)),
				]),
				vec![
					Value::record(
						vec![
							("a".to_string(), Value::Int32(1)),
							("b".to_string(), Value::Utf8("x".to_string())),
						],
						vec![
							("a".to_string(), TypeSpec::bare(ValueType::Int32)),
							("b".to_string(), TypeSpec::bare(ValueType::Utf8)),
						],
					),
					Value::record(vec![], vec![]),
				],
			),
		),
		(
			"tuple_column",
			column(
				ValueType::tuple(vec![
					TypeSpec::bare(ValueType::Int32),
					TypeSpec::bare(ValueType::Utf8),
				]),
				vec![int32_utf8_tuple()],
			),
		),
		(
			"any_with_nested_and_typed_none_values",
			column(
				ValueType::Any,
				values(
					[
						Value::list(
							vec![Value::Int32(1), Value::none_of(ValueType::Int32)],
							TypeSpec::optional(ValueType::Int32),
						),
						decimal_value("1.50"),
						Value::Type(ValueType::Int32),
						digest_value(&[1.0, 2.5, -4.0]),
					],
					any,
				),
			),
		),
		("none_typed_list", none_typed(ValueType::list(TypeSpec::bare(ValueType::Int32)), 2)),
		(
			"none_typed_record",
			none_typed(ValueType::record(vec![("a".to_string(), TypeSpec::bare(ValueType::Int32))]), 1),
		),
		("none_typed_decimal", none_typed(ValueType::DECIMAL, 2)),
		("none_typed_digest", none_typed(digest_type(), 2)),
		(
			"any_with_every_value_variant",
			column(
				ValueType::Any,
				values(
					[
						Value::list(
							vec![Value::none_of(ValueType::Utf8)],
							TypeSpec::optional(ValueType::Utf8),
						),
						Value::Bool(true),
						Value::float32(1.5f32),
						Value::float64(-0.0),
						Value::Int8(i8::MIN),
						Value::Int16(i16::MIN),
						Value::Int32(i32::MIN),
						Value::Int64(i64::MIN),
						Value::Int128(i128::MIN),
						Value::Utf8("h\u{e9}llo".to_string()),
						Value::Uint8(u8::MAX),
						Value::Uint16(u16::MAX),
						Value::Uint32(u32::MAX),
						Value::Uint64(u64::MAX),
						Value::Uint128(u128::MAX),
						Value::Date(Date::from_ymd(2026, 9, 22).unwrap()),
						Value::DateTime(DateTime::from_nanos(1_758_500_000_123_456_789)),
						Value::Time(Time::from_hms_nano(23, 59, 59, 999_999_999).unwrap()),
						Value::Duration(Duration::new(1, 2, 3).unwrap()),
						Value::IdentityId(IdentityId(Uuid7(Uuid::from_u128(
							0x0000_0000_0001_7000_8000_0000_0000_0000,
						)))),
						Value::Uuid4(Uuid4(Uuid::from_u128(
							0x0123_4567_89ab_4cde_8f01_2345_6789_abcd,
						))),
						Value::Uuid7(Uuid7(Uuid::from_u128(
							0x0000_0000_0002_7000_8000_0000_0000_0000,
						))),
						Value::Blob(Blob::new(vec![0, 255, 7])),
						decimal_value("-123.4500"),
						Value::Any(Box::new(Value::Int32(5))),
						dictionary_value(DictionaryEntryId::U32(3)),
						Value::Type(ValueType::DECIMAL),
						Value::list(
							vec![Value::Int32(1), Value::Utf8("z".to_string())],
							TypeSpec::bare(ValueType::Any),
						),
						Value::record(
							vec![("f".to_string(), Value::Bool(false))],
							vec![("f".to_string(), TypeSpec::bare(ValueType::Bool))],
						),
						Value::tuple(
							vec![Value::Int32(1), Value::Bool(true)],
							vec![
								TypeSpec::bare(ValueType::Int32),
								TypeSpec::bare(ValueType::Bool),
							],
						),
						digest_value(&[1.0, 2.5, -4.0]),
					],
					any,
				),
			),
		),
	]
}

fn nullable_column(ty: ValueType, bytes_max: Option<FieldBytes>, values: Vec<Value>) -> Column {
	let field_type = FieldType {
		value_type: ty,
		optional: true,
		bytes_max,
		dictionary_id: None,
		sumtype: None,
	};
	("a".to_string(), field_type, values)
}

#[test]
fn every_serde_pin_fixture_round_trips() {
	// Every kind the old wire format pinned must read back with its field type and every row intact.
	assert_all_round_trip(serde_pin_fixtures());
}

#[test]
fn option_column_fixtures_round_trip() {
	// Nones, placeholders and dictionaries must survive, never turn a none into a default value.
	let fixtures = [
		zero_none_fixtures(),
		all_none_fixtures(),
		option_kind_fixtures(),
		dictionary_fixtures(),
		placeholder_fixtures(),
		digest_fixtures(),
	];
	assert_all_round_trip(fixtures.into_iter().flatten().collect());
}

#[test]
fn wide_int_and_dictionary_columns_round_trip() {
	// Byte-list columns must restore exact 128-bit values, entry widths and the dictionary id.
	assert_all_round_trip(wide_int_and_dictionary_fixtures());
}

#[test]
fn bignum_any_and_digest_columns_round_trip() {
	// A column holds one decimal scale, so mixed input scales must read back at exactly that scale.
	assert_all_round_trip(bignum_any_and_digest_fixtures());
	let column = mixed_scale_decimal();
	let output = round_trip_all("decimal_mixed_input_scales", std::slice::from_ref(&column)).remove(0);
	let rows: Vec<String> = output.1.iter().map(|value| value.to_string()).collect();
	let expected = [
		"1.5000000",
		"1.5000000",
		"1.5000000",
		"0.0000000",
		"0.0000000",
		"0.0000000",
		"0.0000001",
		"1000.0000000",
		"-123.4500000",
		"100.0000000",
	];
	assert_eq!(rows, expected, "decimal rows must read back at the column scale");
}

#[test]
fn nullable_blocks_round_trip() {
	// A nullable column must stay nullable with or without a none bitmap, and keep its bytes_max.
	assert_all_round_trip(vec![
		(
			"nullable_int32_all_set_bitmap",
			nullable_column(ValueType::Int32, None, values([1, 2, 3], Value::Int32)),
		),
		(
			"nullable_utf8_all_set_bitmap",
			nullable_column(ValueType::Utf8, Some(FieldBytes::MAX), utf8s(["a", "bc"])),
		),
		(
			"nullable_int32_without_bitmap",
			nullable_column(ValueType::Int32, None, values([1, 2, 3], Value::Int32)),
		),
	]);
}

#[test]
fn a_multi_column_block_round_trips() {
	// A column that mis-sizes its bytes would shift every column stored after it.
	let cases = [
		(
			"id_and_name",
			vec![
				named_column("id", ValueType::Uint64, values([1u64, 2, 3], Value::Uint64)),
				named_column("name", ValueType::Utf8, utf8s(["x", "y", "z"])),
			],
		),
		(
			"untyped_any_then_int32",
			vec![
				any_optional("value", vec![Some(Value::Int32(1)), None]),
				named_column("after", ValueType::Int32, values([9, 10], Value::Int32)),
			],
		),
	];
	let mut failures = Vec::new();
	for (label, columns) in &cases {
		let outputs = round_trip_all(label, columns);
		for (input, output) in columns.iter().zip(&outputs) {
			failures.extend(mismatches(&format!("{label}.{}", input.0), input, output));
		}
	}
	assert!(failures.is_empty(), "multi-column blocks changed across the round trip:\n{}", failures.join("\n"));
}
