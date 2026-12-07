// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{str::FromStr, sync::Arc};

use arrow_array::{Array, ArrayRef, Int32Array, LargeStringArray, RecordBatch};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_value::value::{
	Value,
	blob::Blob,
	column_view::{ColumnView, ViewData},
	constraint::{bytes::FieldBytes, precision::Precision, scale::Scale},
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::{DictionaryEntryId, DictionaryId},
	duration::Duration,
	identity::IdentityId,
	row_number::RowNumber,
	system_columns::{self, SystemColumn, column_view, with_system_column},
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::{
		ValueType,
		field::{FieldType, from_field, named},
	},
};
use uuid::{Timestamp, Uuid};

use super::{batch, single_row};
use crate::value::{
	batch::{
		combine::append,
		select::{gather, take_rows},
		size::data_size,
	},
	column::{builder::ColumnBuilder, factory, nulls::with_nulls},
};

fn one_row_append_chain(sources: &[&RecordBatch], picks: &[(usize, usize)]) -> RecordBatch {
	let mut parts = picks.iter().map(|&(source, row)| take_rows(sources[source], &[row]).unwrap());
	let first = parts.next().unwrap();
	parts.fold(first, |merged, part| append(&merged, &part).unwrap())
}

fn cells(batch: &RecordBatch) -> Vec<Vec<Value>> {
	(0..batch.num_rows())
		.map(|row| {
			(0..batch.num_columns())
				.map(|index| {
					ColumnView::try_from((batch.column(index), batch.schema_ref().field(index)))
						.unwrap()
						.get_value(row)
				})
				.collect()
		})
		.collect()
}

fn field_types(batch: &RecordBatch) -> Vec<FieldType> {
	batch.schema_ref().fields().iter().map(|field| from_field(field).unwrap()).collect()
}

#[test]
fn gather_keeps_pick_order_across_sources_of_one_schema() {
	let first = batch(vec![factory::int32("v", [1, 2, 3])]).unwrap();
	let second = batch(vec![factory::int32("v", [4, 5])]).unwrap();
	let third = batch(vec![factory::int32("v", [6])]).unwrap();
	let gathered = gather(&[&first, &second, &third], &[(1, 1), (0, 2), (2, 0), (0, 0)]).unwrap();
	assert_eq!(
		cells(&gathered),
		vec![vec![Value::Int32(5)], vec![Value::Int32(3)], vec![Value::Int32(6)], vec![Value::Int32(1)]]
	);
	assert!(
		Arc::ptr_eq(gathered.schema_ref(), first.schema_ref()),
		"one shared schema must be reused, never rebuilt"
	);
}

#[test]
fn gather_over_mixed_nullability_equals_the_one_row_append_chain() {
	let optional = batch(vec![factory::int32_optional("v", [Some(4), None, Some(6)])]).unwrap();
	let plain = batch(vec![factory::int32("v", [1, 2, 3])]).unwrap();
	let sources = [&optional, &plain];
	let picks = [(0, 1), (1, 2), (0, 0), (1, 0)];
	let gathered = gather(&sources, &picks).unwrap();
	let chained = one_row_append_chain(&sources, &picks);
	assert_eq!(field_types(&gathered), field_types(&chained));
	assert_eq!(cells(&gathered), cells(&chained));
}

#[test]
fn gather_over_mixed_decimals_widens_only_for_picked_rows() {
	let decimal = |text: &str| Decimal::from_str(text).unwrap();
	let narrow = batch(vec![factory::decimal(
		"d",
		Precision::new(5),
		Scale::new(2),
		[decimal("1.25"), decimal("2.50")],
	)])
	.unwrap();
	let wide = batch(vec![factory::decimal(
		"d",
		Precision::new(20),
		Scale::new(4),
		[decimal("3.1250"), decimal("1234567890123456.0001")],
	)])
	.unwrap();
	let sources = [&narrow, &wide];
	let picks = [(0, 1), (1, 0), (0, 0)];
	let gathered = gather(&sources, &picks).unwrap();
	let chained = one_row_append_chain(&sources, &picks);
	assert_eq!(field_types(&gathered), field_types(&chained));
	assert_eq!(cells(&gathered), cells(&chained));
}

#[test]
fn gather_over_any_columns_with_nones_equals_the_one_row_append_chain() {
	let first = batch(vec![factory::any_optional("x", [Some(Value::Int32(5)), None])]).unwrap();
	let second = batch(vec![factory::any_optional("x", [None, Some(Value::Utf8("w".to_string()))])]).unwrap();
	let sources = [&first, &second];
	let picks = [(0, 1), (1, 0), (1, 1)];
	let gathered = gather(&sources, &picks).unwrap();
	let chained = one_row_append_chain(&sources, &picks);
	assert_eq!(field_types(&gathered), field_types(&chained));
	assert_eq!(cells(&gathered), cells(&chained));
}

fn column(batch: &RecordBatch, index: usize) -> (FieldRef, ArrayRef) {
	(batch.schema_ref().fields()[index].clone(), batch.column(index).clone())
}

fn view<'a>(batch: &'a RecordBatch, name: &str) -> ColumnView<'a> {
	column_view(batch, name).unwrap().unwrap()
}

fn retag(column: (FieldRef, ArrayRef), edit: impl FnOnce(&mut FieldType)) -> (FieldRef, ArrayRef) {
	let (field, array) = column;
	let mut field_type = from_field(&field).unwrap();
	edit(&mut field_type);
	named(field.name(), field_type, array)
}

fn uuid7_at(a: u64, b: u16) -> Uuid7 {
	Uuid7::from(Uuid::new_v7(Timestamp::from_gregorian_time(a, b)))
}

fn assert_extract_preserves_values(column: (FieldRef, ArrayRef), indices: &[usize]) {
	let original = batch(vec![column]).unwrap();
	let extracted = take_rows(&original, indices).unwrap();

	assert_eq!(extracted.num_columns(), 1, "column count must be preserved");
	assert_eq!(extracted.num_rows(), indices.len(), "row count must equal number of indices");

	let src = view(&original, "c");
	let dst = view(&extracted, "c");
	assert_eq!(dst.get_type(), src.get_type(), "value type must be preserved");
	for (j, &idx) in indices.iter().enumerate() {
		assert_eq!(
			dst.get_value(j),
			src.get_value(idx),
			"value at extracted row {j} must equal source row {idx}"
		);
	}
}

#[test]
fn extract_by_indices_preserves_bool_values() {
	assert_extract_preserves_values(factory::bool("c", [true, false, true, false]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_float32_values() {
	assert_extract_preserves_values(factory::float32("c", [1.0f32, 2.5, -3.0, 4.25]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_float64_values() {
	assert_extract_preserves_values(factory::float64("c", [1.0f64, 2.5, -3.0, 4.25]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_int8_values() {
	assert_extract_preserves_values(factory::int8("c", [-1i8, 2, -3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_int16_values() {
	assert_extract_preserves_values(factory::int16("c", [-1i16, 2, -3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_int32_values() {
	assert_extract_preserves_values(factory::int32("c", [-1i32, 2, -3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_int64_values() {
	assert_extract_preserves_values(factory::int64("c", [-1i64, 2, -3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_int128_values() {
	assert_extract_preserves_values(factory::int128("c", [-1i128, 2, -3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_uint8_values() {
	assert_extract_preserves_values(factory::uint8("c", [1u8, 2, 3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_uint16_values() {
	assert_extract_preserves_values(factory::uint16("c", [1u16, 2, 3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_uint32_values() {
	assert_extract_preserves_values(factory::uint32("c", [1u32, 2, 3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_uint64_values() {
	assert_extract_preserves_values(factory::uint64("c", [1u64, 2, 3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_uint128_values() {
	assert_extract_preserves_values(factory::uint128("c", [1u128, 2, 3, 4]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_utf8_values() {
	assert_extract_preserves_values(factory::utf8("c", ["a", "bb", "ccc", "dddd"]), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_date_values() {
	let data = [
		Date::from_ymd(2025, 1, 1).unwrap(),
		Date::from_ymd(2025, 6, 15).unwrap(),
		Date::from_ymd(2024, 12, 31).unwrap(),
		Date::from_ymd(2000, 2, 29).unwrap(),
	];
	assert_extract_preserves_values(factory::date("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_datetime_values() {
	let data = [
		DateTime::from_epoch_secs(1000).unwrap(),
		DateTime::from_epoch_secs(2000).unwrap(),
		DateTime::from_epoch_secs(3000).unwrap(),
		DateTime::from_epoch_secs(4000).unwrap(),
	];
	assert_extract_preserves_values(factory::datetime("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_time_values() {
	let data = [
		Time::from_hms(0, 0, 0).unwrap(),
		Time::from_hms(12, 30, 45).unwrap(),
		Time::from_hms(23, 59, 59).unwrap(),
		Time::from_hms(6, 15, 0).unwrap(),
	];
	assert_extract_preserves_values(factory::time("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_duration_values() {
	let data = [
		Duration::from_days(1).unwrap(),
		Duration::from_days(7).unwrap(),
		Duration::from_days(30).unwrap(),
		Duration::from_days(365).unwrap(),
	];
	assert_extract_preserves_values(factory::duration("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_identity_id_values() {
	let data = [IdentityId::root(), IdentityId::system(), IdentityId::anonymous(), IdentityId::root()];
	assert_extract_preserves_values(factory::identityid("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_uuid4_values() {
	let data = [Uuid4::generate(), Uuid4::generate(), Uuid4::generate(), Uuid4::generate()];
	assert_extract_preserves_values(factory::uuid4("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_uuid7_values() {
	let data = [uuid7_at(1, 1), uuid7_at(1, 2), uuid7_at(2, 1), uuid7_at(2, 2)];
	assert_extract_preserves_values(factory::uuid7("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_blob_values() {
	let data = [Blob::new(vec![1]), Blob::new(vec![2, 3]), Blob::new(vec![4, 5, 6]), Blob::new(vec![7, 8, 9, 10])];
	assert_extract_preserves_values(factory::blob("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_decimal_values() {
	let data = [
		Decimal::from_str("1.50").unwrap(),
		Decimal::from_str("2.25").unwrap(),
		Decimal::from_str("-3.75").unwrap(),
		Decimal::from_str("4.00").unwrap(),
	];
	assert_extract_preserves_values(factory::decimal("c", Precision::MAX, Scale::new(2), data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_any_values() {
	let data = [Some(Value::Int32(1)), Some(Value::Utf8("two".to_string())), Some(Value::Bool(true)), None];
	assert_extract_preserves_values(factory::any_optional("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_dictionary_id_values() {
	let data = [
		DictionaryEntryId::U2(10),
		DictionaryEntryId::U2(20),
		DictionaryEntryId::U2(30),
		DictionaryEntryId::U2(40),
	];
	assert_extract_preserves_values(factory::dictionary_id("c", data), &[3, 1, 2]);
}

#[test]
fn extract_by_indices_preserves_option_values_including_none() {
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int32)), 0);
	builder.push_value(Value::Int32(1));
	builder.push_value(Value::none());
	builder.push_value(Value::Int32(3));
	builder.push_value(Value::none());
	let column = builder.finish("c");
	assert_extract_preserves_values(column, &[3, 1, 2, 0]);
}

#[test]
fn extract_by_indices_empty_indices_yields_empty_columns() {
	let original = batch(vec![factory::int32("c", [1, 2, 3])]).unwrap();
	let extracted = take_rows(&original, &[]).unwrap();
	assert_eq!(extracted.num_rows(), 0);
	assert_eq!(extracted.schema(), original.schema());
}

#[test]
fn extract_by_indices_full_identity_reproduces_all_rows() {
	assert_extract_preserves_values(factory::int32("c", [10, 20, 30, 40]), &[0, 1, 2, 3]);
}

#[test]
fn data_size_grows_with_row_count() {
	let small = data_size(&batch(vec![factory::int32("c", [1i32, 2, 3, 4])]).unwrap()).unwrap();
	let large = data_size(&batch(vec![factory::int32("c", 0..4000i32)]).unwrap()).unwrap();
	assert!(
		large > small + 4000,
		"data_size must scale with the number of buffered rows (small={}, large={})",
		small,
		large
	);
}

#[test]
fn data_size_counts_utf8_payload_not_just_row_count() {
	let short = batch(vec![factory::utf8("c", ["a", "b", "c"])]).unwrap();
	let long_value = "x".repeat(4096);
	let long =
		batch(vec![factory::utf8("c", [long_value.clone(), long_value.clone(), long_value.clone()])]).unwrap();
	assert_eq!(short.num_rows(), long.num_rows(), "same row count is the point of the test");
	let (short, long) = (data_size(&short).unwrap(), data_size(&long).unwrap());
	assert!(
		long - short >= 3 * (4096 - 1),
		"data_size must account for utf8 payload bytes (short={}, long={})",
		short,
		long
	);
}

#[test]
fn extract_by_indices_duplicate_index_duplicates_row() {
	let original = batch(vec![factory::int32("c", [10, 20, 30])]).unwrap();
	let extracted = take_rows(&original, &[1, 1, 1]).unwrap();
	assert_eq!(extracted.num_rows(), 3);
	assert_eq!(view(&extracted, "c").get_value(0), Value::Int32(20));
	assert_eq!(view(&extracted, "c").get_value(1), Value::Int32(20));
	assert_eq!(view(&extracted, "c").get_value(2), Value::Int32(20));
}

#[test]
fn extract_by_indices_extracts_multiple_columns_consistently() {
	let original = batch(vec![
		factory::int32("id", [1, 2, 3, 4]),
		factory::utf8("name", ["a".to_string(), "b".to_string(), "c".to_string(), "d".to_string()]),
		factory::bool("flag", [true, false, true, false]),
	])
	.unwrap();
	let extracted = take_rows(&original, &[2, 0]).unwrap();

	assert_eq!(extracted.num_columns(), 3);
	assert_eq!(extracted.num_rows(), 2);
	assert_eq!(view(&extracted, "id").get_value(0), Value::Int32(3));
	assert_eq!(view(&extracted, "id").get_value(1), Value::Int32(1));
	assert_eq!(view(&extracted, "name").get_value(0), Value::Utf8("c".to_string()));
	assert_eq!(view(&extracted, "name").get_value(1), Value::Utf8("a".to_string()));
	assert_eq!(view(&extracted, "flag").get_value(0), Value::Bool(true));
	assert_eq!(view(&extracted, "flag").get_value(1), Value::Bool(true));
}

#[test]
fn extract_by_indices_extracts_system_columns_in_order() {
	let row_numbers = [RowNumber::from(1), RowNumber::from(2), RowNumber::from(3), RowNumber::from(4)];
	let created_at = vec![
		DateTime::from_epoch_secs(1000).unwrap(),
		DateTime::from_epoch_secs(2000).unwrap(),
		DateTime::from_epoch_secs(3000).unwrap(),
		DateTime::from_epoch_secs(4000).unwrap(),
	];
	let updated_at = vec![
		DateTime::from_epoch_secs(1100).unwrap(),
		DateTime::from_epoch_secs(2200).unwrap(),
		DateTime::from_epoch_secs(3300).unwrap(),
		DateTime::from_epoch_secs(4400).unwrap(),
	];
	let time = created_at.clone();
	let mut original = batch(vec![factory::int32("id", [10, 20, 30, 40])]).unwrap();
	let row_numbers = factory::uint64("", row_numbers.iter().map(|row_number| row_number.0)).1;
	original = with_system_column(original, SystemColumn::RowNumbers, row_numbers).unwrap();
	original = with_system_column(original, SystemColumn::CreatedAt, factory::datetime("", created_at).1).unwrap();
	original = with_system_column(original, SystemColumn::UpdatedAt, factory::datetime("", updated_at).1).unwrap();
	original = with_system_column(original, SystemColumn::Time, factory::datetime("", time).1).unwrap();

	let extracted = take_rows(&original, &[3, 0]).unwrap();

	let rns: Vec<RowNumber> = system_columns::row_numbers(&extracted).unwrap().to_vec();
	assert_eq!(rns, vec![RowNumber::from(4), RowNumber::from(1)], "row_numbers must follow indices");
	assert_eq!(
		system_columns::created_at(&extracted).unwrap().to_vec(),
		vec![DateTime::from_epoch_secs(4000).unwrap(), DateTime::from_epoch_secs(1000).unwrap()],
		"created_at must follow indices"
	);
	assert_eq!(
		system_columns::updated_at(&extracted).unwrap().to_vec(),
		vec![DateTime::from_epoch_secs(4400).unwrap(), DateTime::from_epoch_secs(1100).unwrap()],
		"updated_at must follow indices"
	);
}

#[test]
fn extract_by_indices_preserves_dictionary_id_metadata() {
	let column = retag(
		factory::dictionary_id(
			"token",
			[DictionaryEntryId::U2(10), DictionaryEntryId::U2(20), DictionaryEntryId::U2(30)],
		),
		|field_type| field_type.dictionary_id = Some(DictionaryId(42)),
	);

	let original = batch(vec![column]).unwrap();
	let extracted = take_rows(&original, &[2, 0]).unwrap();

	let extracted = view(&extracted, "token");
	match &extracted.data {
		ViewData::DictionaryId {
			dictionary_id,
			..
		} => {
			assert_eq!(
				*dictionary_id,
				Some(DictionaryId(42)),
				"dictionary_id metadata must survive extraction"
			);
		}
		_ => panic!("expected DictionaryId buffer, got {:?}", extracted.get_type()),
	}
}

#[test]
fn extract_by_indices_preserves_utf8_bytes_max_metadata() {
	let column = retag(factory::utf8("c", ["a", "bb", "ccc"]), |field_type| {
		field_type.bytes_max = Some(FieldBytes::new(255))
	});

	let original = batch(vec![column]).unwrap();
	let extracted = take_rows(&original, &[2, 0]).unwrap();

	let extracted = view(&extracted, "c");
	match &extracted.data {
		ViewData::Utf8 {
			bytes_max,
			..
		} => assert_eq!(*bytes_max, FieldBytes::new(255), "Utf8 bytes_max must survive extraction"),
		_ => panic!("expected Utf8 buffer, got {:?}", extracted.get_type()),
	}
}

#[test]
fn extract_by_indices_preserves_blob_bytes_max_metadata() {
	let column = retag(
		factory::blob("c", [Blob::new(vec![1]), Blob::new(vec![2, 3]), Blob::new(vec![4])]),
		|field_type| field_type.bytes_max = Some(FieldBytes::new(1024)),
	);

	let original = batch(vec![column]).unwrap();
	let extracted = take_rows(&original, &[2, 0]).unwrap();

	let extracted = view(&extracted, "c");
	match &extracted.data {
		ViewData::Blob {
			bytes_max,
			..
		} => assert_eq!(*bytes_max, FieldBytes::new(1024), "Blob bytes_max must survive extraction"),
		_ => panic!("expected Blob buffer, got {:?}", extracted.get_type()),
	}
}

#[test]
fn extract_by_indices_preserves_decimal_precision_and_scale_metadata() {
	let column = factory::decimal(
		"c",
		Precision::new(10),
		Scale::new(2),
		[
			Decimal::from_str("1.50").unwrap(),
			Decimal::from_str("2.25").unwrap(),
			Decimal::from_str("3.75").unwrap(),
		],
	);

	let original = batch(vec![column]).unwrap();
	let extracted = take_rows(&original, &[2, 0]).unwrap();

	match view(&extracted, "c").get_type() {
		ValueType::Decimal {
			precision,
			scale,
		} => {
			assert_eq!(precision, Precision::new(10), "Decimal precision must survive extraction");
			assert_eq!(scale, Scale::new(2), "Decimal scale must survive extraction");
		}
		other => panic!("expected Decimal buffer, got {:?}", other),
	}
}

#[test]
fn test_single_row_temporal_types() {
	let date = Date::from_ymd(2025, 1, 15).unwrap();
	let datetime = DateTime::from_epoch_secs(1642694400).unwrap();
	let time = Time::from_hms(14, 30, 45).unwrap();
	let duration = Duration::from_days(30).unwrap();

	let columns = single_row([
		("date_col", Value::Date(date)),
		("datetime_col", Value::DateTime(datetime)),
		("time_col", Value::Time(time)),
		("interval_col", Value::Duration(duration)),
	])
	.unwrap();

	assert_eq!(columns.num_columns(), 4);
	assert_eq!((columns.num_rows(), columns.num_columns()), (1, 4));

	assert_eq!(view(&columns, "date_col").get_value(0), Value::Date(date));
	assert_eq!(view(&columns, "datetime_col").get_value(0), Value::DateTime(datetime));
	assert_eq!(view(&columns, "time_col").get_value(0), Value::Time(time));
	assert_eq!(view(&columns, "interval_col").get_value(0), Value::Duration(duration));
}

#[test]
fn test_single_row_mixed_types() {
	let date = Date::from_ymd(2025, 7, 15).unwrap();
	let time = Time::from_hms(9, 15, 30).unwrap();

	let columns = single_row([
		("bool_col", Value::Bool(true)),
		("int_col", Value::Int32(42)),
		("str_col", Value::Utf8("hello".to_string())),
		("date_col", Value::Date(date)),
		("time_col", Value::Time(time)),
		("none_col", Value::none()),
	])
	.unwrap();

	assert_eq!(columns.num_columns(), 6);
	assert_eq!((columns.num_rows(), columns.num_columns()), (1, 6));

	assert_eq!(view(&columns, "bool_col").get_value(0), Value::Bool(true));
	assert_eq!(view(&columns, "int_col").get_value(0), Value::Int32(42));
	assert_eq!(view(&columns, "str_col").get_value(0), Value::Utf8("hello".to_string()));
	assert_eq!(view(&columns, "date_col").get_value(0), Value::Date(date));
	assert_eq!(view(&columns, "time_col").get_value(0), Value::Time(time));
	assert_eq!(view(&columns, "none_col").get_value(0), Value::none());
}

#[test]
fn test_single_row_none_of_int32_is_int32_typed() {
	let columns = single_row([("n", Value::none_of(ValueType::Int32))]).unwrap();
	match view(&columns, "n").get_value(0) {
		Value::None {
			inner,
		} => assert_eq!(inner, ValueType::Int32),
		other => panic!("expected Value::None, got {other:?}"),
	}
}

#[test]
fn test_single_row_none_of_utf8_is_utf8_typed() {
	let columns = single_row([("n", Value::none_of(ValueType::Utf8))]).unwrap();
	match view(&columns, "n").get_value(0) {
		Value::None {
			inner,
		} => assert_eq!(inner, ValueType::Utf8),
		other => panic!("expected Value::None, got {other:?}"),
	}
}

#[test]
fn test_single_row_bare_none_is_any_typed() {
	let columns = single_row([("n", Value::none())]).unwrap();
	match view(&columns, "n").get_value(0) {
		Value::None {
			inner,
		} => assert_eq!(inner, ValueType::Any),
		other => panic!("expected Value::None, got {other:?}"),
	}
}

#[test]
fn test_single_row_none_of_nested_option_collapses_to_base_type() {
	let inner_ty = ValueType::Option(Box::new(ValueType::Duration));
	let columns = single_row([("n", Value::none_of(inner_ty))]).unwrap();
	match view(&columns, "n").get_value(0) {
		Value::None {
			inner,
		} => assert_eq!(inner, ValueType::Duration),
		other => panic!("expected Value::None, got {other:?}"),
	}
}

#[test]
fn test_single_row_none_of_boolean_is_boolean_typed() {
	let columns = single_row([("n", Value::none_of(ValueType::Bool))]).unwrap();
	match view(&columns, "n").get_value(0) {
		Value::None {
			inner,
		} => assert_eq!(inner, ValueType::Bool),
		other => panic!("expected Value::None, got {other:?}"),
	}
}

#[test]
fn test_single_row_normal_column_names_work() {
	let columns = single_row([("normal_column", Value::Int32(42))]).unwrap();
	assert_eq!(columns.num_columns(), 1);
	assert_eq!(view(&columns, "normal_column").get_value(0), Value::Int32(42));
}

#[test]
fn with_row_numbers_leaves_an_absent_sidecar_absent() {
	let columns = with_system_column(
		batch(vec![factory::int32("v", [1, 2, 3])]).unwrap(),
		SystemColumn::RowNumbers,
		factory::uint64("", [1u64, 2, 3]).1,
	)
	.unwrap();

	assert_eq!(system_columns::row_numbers(&columns).unwrap().len(), 3);
	assert!(system_columns::time(&columns).unwrap().is_empty(), "#time must stay absent");
	assert!(system_columns::created_at(&columns).unwrap().is_empty(), "created_at must stay absent");
	assert!(system_columns::updated_at(&columns).unwrap().is_empty(), "updated_at must stay absent");
}

#[test]
fn with_row_numbers_keeps_a_populated_sidecar() {
	let stamps = vec![DateTime::from_nanos(10), DateTime::from_nanos(20)];
	let mut columns = batch(vec![factory::int32("v", [1, 2])]).unwrap();
	columns = with_system_column(columns, SystemColumn::RowNumbers, factory::uint64("", [7u64, 8]).1).unwrap();
	columns = with_system_column(columns, SystemColumn::Time, factory::datetime("", stamps.clone()).1).unwrap();

	let columns = with_system_column(columns, SystemColumn::RowNumbers, factory::uint64("", [1u64, 2]).1).unwrap();

	assert_eq!(system_columns::time(&columns).unwrap(), stamps.as_slice());
	assert_eq!(system_columns::row_numbers(&columns).unwrap(), &[RowNumber(1), RowNumber(2)]);
}

#[test]
fn with_row_numbers_fails_on_a_partial_sidecar() {
	let columns = batch(vec![factory::int32("v", [1, 2, 3])]).unwrap();
	let columns =
		with_system_column(columns, SystemColumn::RowNumbers, factory::uint64("", [1u64, 2, 3]).1).unwrap();
	let columns = with_system_column(
		columns,
		SystemColumn::Time,
		factory::datetime("", [DateTime::from_nanos(10), DateTime::from_nanos(20), DateTime::from_nanos(30)]).1,
	)
	.unwrap();

	let short = factory::uint64("", [1u64, 2]).1;
	assert!(with_system_column(columns, SystemColumn::RowNumbers, short).is_err());
}

#[test]
fn extract_by_indices_keeps_an_all_valid_column_nullable() {
	let columns = batch(vec![named(
		"c",
		FieldType::from(ValueType::Option(Box::new(ValueType::Int32))),
		Arc::new(Int32Array::from(vec![1, 2, 3])),
	)])
	.unwrap();

	let extracted = take_rows(&columns, &[2, 0]).unwrap();

	assert!(extracted.schema_ref().field(0).is_nullable());
	assert_eq!(view(&extracted, "c").get_type(), ValueType::Option(Box::new(ValueType::Int32)));
	assert_eq!(view(&extracted, "c").get_value(0), Value::Int32(3));
}

#[test]
fn extract_by_indices_writes_the_type_default_under_a_none_row() {
	let columns =
		batch(vec![masked_utf8("c", ["keep", "hidden"], BooleanBuffer::from(vec![true, false]))]).unwrap();

	let extracted = take_rows(&columns, &[1, 0]).unwrap();

	let Some(container) = extracted.column(0).as_any().downcast_ref::<LargeStringArray>() else {
		panic!("expected a utf8 column");
	};
	assert_eq!(container.value(0), "");
	assert_eq!(view(&extracted, "c").get_value(0), Value::none_of(ValueType::Utf8));
	assert_eq!(view(&extracted, "c").get_value(1), Value::Utf8("keep".to_string()));
}

#[test]
fn extract_by_indices_out_of_range_index_fails() {
	let columns = batch(vec![factory::int32("c", [1, 2])]).unwrap();

	let error = take_rows(&columns, &[1, 7]).unwrap_err();

	assert!(error.diagnostic().message.contains("row index 7 out of range for a column of 2 rows"));
}

#[test]
fn extract_by_indices_with_no_indices_keeps_the_schema() {
	let columns = batch(vec![factory::int32("c", [1, 2])]).unwrap();

	let extracted = take_rows(&columns, &[]).unwrap();

	assert_eq!(extracted.schema(), columns.schema());
	assert_eq!(extracted.num_rows(), 0);
}

mod take {
	use arrow_buffer::NullBuffer;
	use reifydb_value::value::{Value, value_type::ValueType};

	use super::{column, masked_utf8, view};
	use crate::value::{
		batch::{batch, select::head},
		column::{factory, nulls::with_nulls},
	};

	#[test]
	fn test_bool_column() {
		let test_instance =
			batch(vec![factory::bool_with_bitvec("flag", [true, true, false], vec![false, true, true])])
				.unwrap();

		let test_instance = test_instance.slice(0, 1);

		assert_eq!(column(&test_instance, 0), factory::bool_with_bitvec("flag", [true], vec![false]));
	}

	#[test]
	fn test_float32_column() {
		let test_instance =
			batch(vec![factory::float32_with_bitvec("a", [1.0, 2.0, 3.0], vec![true, false, true])])
				.unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(column(&test_instance, 0), factory::float32_with_bitvec("a", [1.0, 2.0], vec![true, false]));
	}

	#[test]
	fn test_float64_column() {
		let test_instance = batch(vec![factory::float64_with_bitvec(
			"a",
			[1f64, 2.0, 3.0, 4.0],
			vec![true, true, false, true],
		)])
		.unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(
			column(&test_instance, 0),
			with_nulls(factory::float64("a", [1.0, 2.0]), NullBuffer::new_valid(2)).unwrap()
		);
	}

	#[test]
	fn test_int8_column() {
		let test_instance =
			batch(vec![factory::int8_with_bitvec("a", [1, 2, 3], vec![true, false, true])]).unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(column(&test_instance, 0), factory::int8_with_bitvec("a", [1, 2], vec![true, false]));
	}

	#[test]
	fn test_int16_column() {
		let test_instance =
			batch(vec![factory::int16_with_bitvec("a", [1, 2, 3, 4], vec![true, true, false, true])])
				.unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(
			column(&test_instance, 0),
			with_nulls(factory::int16("a", [1, 2]), NullBuffer::new_valid(2)).unwrap()
		);
	}

	#[test]
	fn test_int32_column() {
		let test_instance = batch(vec![factory::int32_with_bitvec("a", [1, 2], vec![true, false])]).unwrap();

		let test_instance = test_instance.slice(0, 1);

		assert_eq!(
			column(&test_instance, 0),
			with_nulls(factory::int32("a", [1]), NullBuffer::new_valid(1)).unwrap()
		);
	}

	#[test]
	fn test_int64_column() {
		let test_instance =
			batch(vec![factory::int64_with_bitvec("a", [1, 2, 3], vec![false, true, true])]).unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(column(&test_instance, 0), factory::int64_with_bitvec("a", [1, 2], vec![false, true]));
	}

	#[test]
	fn test_int128_column() {
		let test_instance = batch(vec![factory::int128_with_bitvec("a", [1, 2], vec![true, true])]).unwrap();

		let test_instance = test_instance.slice(0, 1);

		assert_eq!(column(&test_instance, 0), factory::int128_with_bitvec("a", [1], vec![true]));
	}

	#[test]
	fn test_uint8_column() {
		let test_instance =
			batch(vec![factory::uint8_with_bitvec("a", [1, 2, 3], vec![false, false, true])]).unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(column(&test_instance, 0), factory::uint8_with_bitvec("a", [1, 2], vec![false, false]));
	}

	#[test]
	fn test_uint16_column() {
		let test_instance = batch(vec![factory::uint16_with_bitvec("a", [1, 2], vec![true, false])]).unwrap();

		let test_instance = test_instance.slice(0, 1);

		assert_eq!(
			column(&test_instance, 0),
			with_nulls(factory::uint16("a", [1]), NullBuffer::new_valid(1)).unwrap()
		);
	}

	#[test]
	fn test_uint32_column() {
		let test_instance = batch(vec![factory::uint32_with_bitvec("a", [10, 20], vec![false, true])]).unwrap();

		let test_instance = test_instance.slice(0, 1);

		assert_eq!(column(&test_instance, 0), factory::uint32_with_bitvec("a", [10], vec![false]));
	}

	#[test]
	fn test_uint64_column() {
		let test_instance =
			batch(vec![factory::uint64_with_bitvec("a", [10, 20, 30], vec![true, true, false])]).unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(
			column(&test_instance, 0),
			with_nulls(factory::uint64("a", [10, 20]), NullBuffer::new_valid(2)).unwrap()
		);
	}

	#[test]
	fn test_uint128_column() {
		let test_instance =
			batch(vec![factory::uint128_with_bitvec("a", [100, 200, 300], vec![true, false, true])])
				.unwrap();

		let test_instance = test_instance.slice(0, 1);

		assert_eq!(
			column(&test_instance, 0),
			with_nulls(factory::uint128("a", [100]), NullBuffer::new_valid(1)).unwrap()
		);
	}

	#[test]
	fn test_text_column() {
		let test_instance = batch(vec![masked_utf8(
			"t",
			vec!["a".to_string(), "b".to_string(), "c".to_string()],
			vec![true, false, true],
		)])
		.unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(
			column(&test_instance, 0),
			masked_utf8("t", ["a".to_string(), "b".to_string()], vec![true, false])
		);
	}

	#[test]
	fn test_none_column() {
		let test_instance = batch(vec![factory::none_typed("u", ValueType::Bool, 3)]).unwrap();

		let test_instance = test_instance.slice(0, 2);

		assert_eq!(view(&test_instance, "u").len(), 2);
		assert_eq!(view(&test_instance, "u").get_value(0), Value::none_of(ValueType::Bool));
		assert_eq!(view(&test_instance, "u").get_value(1), Value::none_of(ValueType::Bool));
	}

	#[test]
	fn test_handles_none() {
		let test_instance = batch(vec![factory::none_typed("u", ValueType::Bool, 5)]).unwrap();

		let test_instance = test_instance.slice(0, 3);

		assert_eq!(view(&test_instance, "u").len(), 3);
		assert_eq!(view(&test_instance, "u").get_value(0), Value::none_of(ValueType::Bool));
	}

	#[test]
	fn test_n_larger_than_len_is_safe() {
		let test_instance = batch(vec![factory::int16_with_bitvec("a", [10, 20], vec![true, false])]).unwrap();

		let taken = head(&test_instance, 10);

		assert_eq!(taken, test_instance);
		assert_eq!(head(&test_instance, 1).num_rows(), 1);
	}
}

mod extract_rows {
	use reifydb_value::value::{Value, value_type::ValueType};

	use super::view;
	use crate::value::{
		batch::{
			batch,
			select::{take_rows, take_rows_or_none},
		},
		column::factory,
	};

	#[test]
	fn extract_rows_past_the_end_fails() {
		let columns = batch(vec![factory::int32("c", [1, 2])]).unwrap();

		let error = take_rows(&columns, &[0, 2]).unwrap_err();

		assert!(error.diagnostic().message.contains("row index 2 out of range for a column of 2 rows"));
	}

	#[test]
	fn extract_rows_keeps_a_none_row_at_a_valid_index() {
		let columns = batch(vec![factory::int32_with_bitvec("c", [1, 2], vec![false, true])]).unwrap();

		let extracted = take_rows(&columns, &[1, 0]).unwrap();

		assert_eq!(view(&extracted, "c").get_value(0), Value::Int32(2));
		assert_eq!(view(&extracted, "c").get_value(1), Value::none_of(ValueType::Int32));
	}

	#[test]
	fn extract_rows_or_none_gives_a_none_row_for_no_pick() {
		let columns = batch(vec![factory::int32("c", [7, 8])]).unwrap();

		let extracted = take_rows_or_none(&columns, &[Some(1), None, Some(0)]).unwrap();

		assert_eq!(extracted.num_rows(), 3);
		assert_eq!(view(&extracted, "c").get_type(), ValueType::Option(Box::new(ValueType::Int32)));
		assert_eq!(view(&extracted, "c").get_value(0), Value::Int32(8));
		assert_eq!(view(&extracted, "c").get_value(1), Value::none_of(ValueType::Int32));
		assert_eq!(view(&extracted, "c").get_value(2), Value::Int32(7));
	}

	#[test]
	fn extract_rows_or_none_fails_on_a_pick_past_the_end() {
		let columns = batch(vec![factory::int32("c", [7, 8])]).unwrap();

		let error = take_rows_or_none(&columns, &[None, Some(2)]).unwrap_err();

		assert!(error.diagnostic().message.contains("row index 2 out of range for a column of 2 rows"));
	}

	#[test]
	fn extract_rows_or_none_with_every_pick_keeps_a_bare_column_bare() {
		let columns = batch(vec![factory::int32("c", [7, 8])]).unwrap();

		let extracted = take_rows_or_none(&columns, &[Some(1), Some(0)]).unwrap();

		assert_eq!(extracted.schema(), columns.schema());
		assert_eq!(view(&extracted, "c").get_value(0), Value::Int32(8));
	}
}

mod filter {
	use std::sync::Arc;

	use arrow_array::{ArrayRef, Int32Array, LargeStringArray, RecordBatch};
	use arrow_buffer::BooleanBuffer;
	use arrow_schema::FieldRef;
	use reifydb_runtime::context::{
		clock::{Clock, MockClock},
		rng::Rng,
	};
	use reifydb_value::value::{
		Value,
		dictionary::DictionaryEntryId,
		identity::IdentityId,
		row_number::RowNumber,
		system_columns::{SystemColumn, row_numbers, with_system_column},
		value_type::{
			ValueType,
			field::{FieldType, named},
		},
	};

	use super::{masked_utf8, view};
	use crate::value::{
		batch::{batch, select::filter},
		column::factory,
	};

	fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
		let mock = MockClock::from_millis(1000);
		let clock = Clock::Mock(mock.clone());
		let rng = Rng::seeded(42);
		(mock, clock, rng)
	}

	fn filtered(column: (FieldRef, ArrayRef), mask: Vec<bool>) -> RecordBatch {
		filter(&batch(vec![column]).unwrap(), &BooleanBuffer::from(mask)).unwrap()
	}

	#[test]
	fn test_filter_bool() {
		let col = filtered(factory::bool("c", [true, false, true, false]), vec![true, false, true, false]);

		assert_eq!(col.num_rows(), 2);
		assert_eq!(view(&col, "c").get_value(0), Value::Bool(true));
		assert_eq!(view(&col, "c").get_value(1), Value::Bool(true));
	}

	#[test]
	fn test_filter_int32() {
		let col = filtered(factory::int32("c", [1, 2, 3, 4, 5]), vec![true, false, true, false, true]);

		assert_eq!(col.num_rows(), 3);
		assert_eq!(view(&col, "c").get_value(0), Value::Int32(1));
		assert_eq!(view(&col, "c").get_value(1), Value::Int32(3));
		assert_eq!(view(&col, "c").get_value(2), Value::Int32(5));
	}

	#[test]
	fn test_filter_float32() {
		let col = filtered(factory::float32("c", [1.0, 2.0, 3.0, 4.0]), vec![false, true, false, true]);

		assert_eq!(col.num_rows(), 2);
		match view(&col, "c").get_value(0) {
			Value::Float32(v) => assert_eq!(v.value(), 2.0),
			_ => panic!("Expected Float32"),
		}
		match view(&col, "c").get_value(1) {
			Value::Float32(v) => assert_eq!(v.value(), 4.0),
			_ => panic!("Expected Float32"),
		}
	}

	#[test]
	fn test_filter_string() {
		let col = filtered(factory::utf8("c", ["a", "b", "c", "d"]), vec![true, false, false, true]);

		assert_eq!(col.num_rows(), 2);
		assert_eq!(view(&col, "c").get_value(0), Value::Utf8("a".to_string()));
		assert_eq!(view(&col, "c").get_value(1), Value::Utf8("d".to_string()));
	}

	#[test]
	fn test_filter_none() {
		let col = filtered(factory::none_typed("c", ValueType::Bool, 5), vec![true, false, true, false, false]);

		assert_eq!(col.num_rows(), 2);
		assert_eq!(view(&col, "c").get_value(0), Value::none_of(ValueType::Bool));
		assert_eq!(view(&col, "c").get_value(1), Value::none_of(ValueType::Bool));
	}

	#[test]
	fn test_filter_empty_mask() {
		let col = filtered(factory::int32("c", [1, 2, 3]), vec![false, false, false]);

		assert_eq!(col.num_rows(), 0);
	}

	#[test]
	fn test_filter_all_true_mask() {
		let col = filtered(factory::int32("c", [1, 2, 3]), vec![true, true, true]);

		assert_eq!(col.num_rows(), 3);
		assert_eq!(view(&col, "c").get_value(0), Value::Int32(1));
		assert_eq!(view(&col, "c").get_value(1), Value::Int32(2));
		assert_eq!(view(&col, "c").get_value(2), Value::Int32(3));
	}

	#[test]
	fn test_filter_identity_id() {
		let (mock, clock, rng) = test_clock_and_rng();
		let id1 = IdentityId::generate(&clock, &rng);
		mock.advance_millis(1);
		let id2 = IdentityId::generate(&clock, &rng);
		mock.advance_millis(1);
		let id3 = IdentityId::generate(&clock, &rng);
		mock.advance_millis(1);
		let id4 = IdentityId::generate(&clock, &rng);

		let col = filtered(factory::identityid("c", [id1, id2, id3, id4]), vec![true, false, true, false]);

		assert_eq!(col.num_rows(), 2);
		assert_eq!(view(&col, "c").get_value(0), Value::IdentityId(id1));
		assert_eq!(view(&col, "c").get_value(1), Value::IdentityId(id3));
	}

	#[test]
	fn test_filter_dictionary_id() {
		let e1 = DictionaryEntryId::U4(10);
		let e2 = DictionaryEntryId::U4(20);
		let e3 = DictionaryEntryId::U4(30);
		let e4 = DictionaryEntryId::U4(40);

		let col = filtered(factory::dictionary_id("c", [e1, e2, e3, e4]), vec![true, false, true, false]);

		assert_eq!(col.num_rows(), 2);
		assert_eq!(view(&col, "c").get_value(0), Value::DictionaryId(e1));
		assert_eq!(view(&col, "c").get_value(1), Value::DictionaryId(e3));
	}

	#[test]
	fn test_filter_dictionary_id_with_undefined() {
		let e1 = DictionaryEntryId::U4(10);
		let e2 = DictionaryEntryId::U4(20);

		let col = filtered(
			factory::dictionary_id_with_bitvec(
				"c",
				[e1, DictionaryEntryId::default(), e2, DictionaryEntryId::default()],
				BooleanBuffer::from(vec![true, false, true, false]),
			),
			vec![true, true, false, true],
		);

		assert_eq!(col.num_rows(), 3);
		assert!(view(&col, "c").is_defined(0));
		assert!(!view(&col, "c").is_defined(1));
		assert!(!view(&col, "c").is_defined(2));
		assert_eq!(view(&col, "c").get_value(0), Value::DictionaryId(e1));
	}

	#[test]
	fn filter_with_a_mask_longer_than_the_column_ignores_the_extra_bits() {
		let col = filtered(factory::int32("c", [1, 2, 3]), vec![true, false, true, true, true]);

		assert_eq!(col.num_rows(), 2);
		assert_eq!(view(&col, "c").get_value(0), Value::Int32(1));
		assert_eq!(view(&col, "c").get_value(1), Value::Int32(3));
	}

	#[test]
	fn filter_with_a_mask_shorter_than_the_column_drops_the_tail() {
		let col = filtered(factory::int32("c", [1, 2, 3, 4]), vec![true, true]);

		assert_eq!(col.num_rows(), 2);
		assert_eq!(view(&col, "c").get_value(0), Value::Int32(1));
		assert_eq!(view(&col, "c").get_value(1), Value::Int32(2));
	}

	#[test]
	fn filter_keeps_an_all_valid_column_nullable() {
		let column = named(
			"c",
			FieldType::from(ValueType::Option(Box::new(ValueType::Int32))),
			Arc::new(Int32Array::from(vec![1, 2, 3])),
		);

		let col = filtered(column, vec![true, false, true]);

		assert!(col.schema_ref().field(0).is_nullable());
		assert_eq!(view(&col, "c").get_type(), ValueType::Option(Box::new(ValueType::Int32)));
	}

	#[test]
	fn filter_with_an_all_false_mask_keeps_the_type_and_nullability() {
		let col = filtered(
			masked_utf8("c", ["a", "b"], BooleanBuffer::from(vec![true, false])),
			vec![false, false],
		);

		assert_eq!(col.num_rows(), 0);
		assert!(col.schema_ref().field(0).is_nullable());
		assert_eq!(view(&col, "c").get_type(), ValueType::Option(Box::new(ValueType::Utf8)));
	}

	#[test]
	fn filter_keeps_the_placeholder_bytes_under_a_none_row() {
		let col = filtered(
			masked_utf8("c", ["keep", "hidden"], BooleanBuffer::from(vec![true, false])),
			vec![true, true],
		);

		let Some(container) = col.column(0).as_any().downcast_ref::<LargeStringArray>() else {
			panic!("expected a utf8 column");
		};
		assert_eq!(container.value(1), "hidden");
		assert_eq!(view(&col, "c").get_value(1), Value::none_of(ValueType::Utf8));
	}

	#[test]
	fn filter_applies_one_mask_to_every_column_of_the_batch() {
		let columns = batch(vec![factory::int32("a", [1, 2, 3]), factory::utf8("b", ["x", "y", "z"])]).unwrap();
		let columns =
			with_system_column(columns, SystemColumn::RowNumbers, factory::uint64("", [10u64, 20, 30]).1)
				.unwrap();

		let col = filter(&columns, &BooleanBuffer::from(vec![false, true, true])).unwrap();

		assert_eq!(view(&col, "a").get_value(0), Value::Int32(2));
		assert_eq!(view(&col, "b").get_value(1), Value::Utf8("z".to_string()));
		assert_eq!(row_numbers(&col).unwrap(), &[RowNumber(20), RowNumber(30)]);
	}
}

mod reorder {
	use reifydb_runtime::context::{
		clock::{Clock, MockClock},
		rng::Rng,
	};
	use reifydb_value::value::{Value, dictionary::DictionaryEntryId, identity::IdentityId, value_type::ValueType};

	use super::view;
	use crate::value::{
		batch::{batch, select::take_rows},
		column::factory,
	};

	fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
		let mock = MockClock::from_millis(1000);
		let clock = Clock::Mock(mock.clone());
		let rng = Rng::seeded(42);
		(mock, clock, rng)
	}

	#[test]
	fn test_reorder_bool() {
		let col =
			take_rows(&batch(vec![factory::bool("c", [true, false, true])]).unwrap(), &[2, 0, 1]).unwrap();

		assert_eq!(col.num_rows(), 3);
		assert_eq!(view(&col, "c").get_value(0), Value::Bool(true));
		assert_eq!(view(&col, "c").get_value(1), Value::Bool(true));
		assert_eq!(view(&col, "c").get_value(2), Value::Bool(false));
	}

	#[test]
	fn test_reorder_float32() {
		let col = take_rows(&batch(vec![factory::float32("c", [1.0, 2.0, 3.0])]).unwrap(), &[2, 0, 1]).unwrap();

		assert_eq!(col.num_rows(), 3);
		match view(&col, "c").get_value(0) {
			Value::Float32(v) => assert_eq!(v.value(), 3.0),
			_ => panic!("Expected Float32"),
		}
		match view(&col, "c").get_value(1) {
			Value::Float32(v) => assert_eq!(v.value(), 1.0),
			_ => panic!("Expected Float32"),
		}
		match view(&col, "c").get_value(2) {
			Value::Float32(v) => assert_eq!(v.value(), 2.0),
			_ => panic!("Expected Float32"),
		}
	}

	#[test]
	fn test_reorder_int32() {
		let col = take_rows(&batch(vec![factory::int32("c", [1, 2, 3])]).unwrap(), &[2, 0, 1]).unwrap();

		assert_eq!(col.num_rows(), 3);
		assert_eq!(view(&col, "c").get_value(0), Value::Int32(3));
		assert_eq!(view(&col, "c").get_value(1), Value::Int32(1));
		assert_eq!(view(&col, "c").get_value(2), Value::Int32(2));
	}

	#[test]
	fn test_reorder_string() {
		let col = take_rows(
			&batch(vec![factory::utf8("c", ["a".to_string(), "b".to_string(), "c".to_string()])]).unwrap(),
			&[2, 0, 1],
		)
		.unwrap();

		assert_eq!(col.num_rows(), 3);
		assert_eq!(view(&col, "c").get_value(0), Value::Utf8("c".to_string()));
		assert_eq!(view(&col, "c").get_value(1), Value::Utf8("a".to_string()));
		assert_eq!(view(&col, "c").get_value(2), Value::Utf8("b".to_string()));
	}

	#[test]
	fn test_reorder_none() {
		let col = take_rows(&batch(vec![factory::none_typed("c", ValueType::Bool, 3)]).unwrap(), &[2, 0, 1])
			.unwrap();
		assert_eq!(col.num_rows(), 3);

		let col = take_rows(&col, &[1, 0]).unwrap();
		assert_eq!(col.num_rows(), 2);
	}

	#[test]
	fn test_reorder_identity_id() {
		let (mock, clock, rng) = test_clock_and_rng();
		let id1 = IdentityId::generate(&clock, &rng);
		mock.advance_millis(1);
		let id2 = IdentityId::generate(&clock, &rng);
		mock.advance_millis(1);
		let id3 = IdentityId::generate(&clock, &rng);

		let col = take_rows(&batch(vec![factory::identityid("c", [id1, id2, id3])]).unwrap(), &[2, 0, 1])
			.unwrap();

		assert_eq!(col.num_rows(), 3);
		assert_eq!(view(&col, "c").get_value(0), Value::IdentityId(id3));
		assert_eq!(view(&col, "c").get_value(1), Value::IdentityId(id1));
		assert_eq!(view(&col, "c").get_value(2), Value::IdentityId(id2));
	}

	#[test]
	fn test_reorder_dictionary_id() {
		let e1 = DictionaryEntryId::U4(10);
		let e2 = DictionaryEntryId::U4(20);
		let e3 = DictionaryEntryId::U4(30);

		let col = take_rows(&batch(vec![factory::dictionary_id("c", [e1, e2, e3])]).unwrap(), &[2, 0, 1])
			.unwrap();

		assert_eq!(col.num_rows(), 3);
		assert_eq!(view(&col, "c").get_value(0), Value::DictionaryId(e3));
		assert_eq!(view(&col, "c").get_value(1), Value::DictionaryId(e1));
		assert_eq!(view(&col, "c").get_value(2), Value::DictionaryId(e2));
	}
}

mod concat {
	use std::{slice::from_ref, sync::Arc};

	use arrow_array::RecordBatch;
	use arrow_schema::Schema;
	use reifydb_value::value::{
		Value,
		constraint::bytes::FieldBytes,
		value_type::{ValueType, field::from_field},
	};

	use super::{retag, view};
	use crate::value::{
		batch::{
			batch,
			combine::{append, concat, concat_columns},
			empty_batch,
		},
		column::factory,
	};

	#[test]
	fn concat_of_no_batches_is_the_empty_batch() {
		assert_eq!(concat(&[]).unwrap(), empty_batch());
	}

	#[test]
	fn concat_matches_a_chain_of_appends() {
		let a = batch(vec![factory::int32("c", [1, 2])]).unwrap();
		let b = batch(vec![factory::int32_optional("c", [None, Some(4)])]).unwrap();
		let c = batch(vec![factory::int32("c", [5])]).unwrap();

		let merged = concat(&[a.clone(), b.clone(), c.clone()]).unwrap();

		assert_eq!(merged, append(&append(&a, &b).unwrap(), &c).unwrap());
		assert_eq!(view(&merged, "c").get_type(), ValueType::Option(Box::new(ValueType::Int32)));
		assert_eq!(view(&merged, "c").get_value(2), Value::none_of(ValueType::Int32));
		assert_eq!(view(&merged, "c").get_value(4), Value::Int32(5));
	}

	#[test]
	fn concat_skips_empty_batches_and_replaces_a_columnless_lead() {
		let columnless = RecordBatch::new_empty(Arc::new(Schema::empty()));
		let a = batch(vec![factory::int32("c", [1])]).unwrap();
		let other = batch(vec![factory::utf8("x", Vec::<String>::new())]).unwrap();
		let b = batch(vec![factory::int32("c", [2])]).unwrap();

		let merged = concat(&[columnless, a, other, b]).unwrap();

		assert_eq!(merged.num_rows(), 2);
		assert_eq!(view(&merged, "c").get_value(1), Value::Int32(2));
	}

	#[test]
	fn concat_rejects_a_name_mismatch_in_any_part() {
		let a = batch(vec![factory::int32("c", [1])]).unwrap();
		let b = batch(vec![factory::int32("c", [2])]).unwrap();
		let c = batch(vec![factory::int32("d", [3])]).unwrap();

		let error = concat(&[a, b, c]).unwrap_err();

		assert!(error.diagnostic().message.contains("column name mismatch at index 0: 'c' vs 'd'"));
	}

	#[test]
	fn concat_columns_of_nothing_fails() {
		assert!(concat_columns(&[]).is_err());
	}

	#[test]
	fn concat_columns_of_one_part_is_that_part() {
		let part =
			retag(factory::utf8("c", ["a"]), |field_type| field_type.bytes_max = Some(FieldBytes::new(8)));

		assert_eq!(concat_columns(from_ref(&part)).unwrap(), part);
	}

	#[test]
	fn concat_columns_unifies_a_bare_and_an_optional_part() {
		let parts = [factory::int32("c", [1, 2]), factory::int32_optional("c", [None, Some(4)])];

		let (field, array) = concat_columns(&parts).unwrap();

		assert_eq!(field.name(), "c");
		assert!(field.is_nullable());
		let merged = batch(vec![(field, array)]).unwrap();
		assert_eq!(view(&merged, "c").get_value(1), Value::Int32(2));
		assert_eq!(view(&merged, "c").get_value(2), Value::none_of(ValueType::Int32));
		assert_eq!(view(&merged, "c").get_value(3), Value::Int32(4));
	}

	#[test]
	fn concat_columns_keeps_the_field_details_of_equal_parts() {
		let tagged = |values: [&str; 1]| {
			retag(factory::utf8("c", values), |field_type| field_type.bytes_max = Some(FieldBytes::new(8)))
		};

		let (field, array) = concat_columns(&[tagged(["a"]), tagged(["b"])]).unwrap();

		assert_eq!(from_field(&field).unwrap().bytes_max, Some(FieldBytes::new(8)));
		let merged = batch(vec![(field, array)]).unwrap();
		assert_eq!(merged.num_rows(), 2);
		assert_eq!(view(&merged, "c").get_value(1), Value::Utf8("b".to_string()));
	}
}

mod columns {
	use reifydb_value::value::uuid::{Uuid4, Uuid7};
	use uuid::{Timestamp, Uuid};

	use super::{column, masked_utf8};
	use crate::value::{
		batch::{batch, combine::append},
		column::factory,
	};

	#[test]
	fn test_boolean() {
		let test_instance1 = batch(vec![factory::bool_with_bitvec("id", [true], vec![false])]).unwrap();

		let test_instance2 = batch(vec![factory::bool_with_bitvec("id", [false], vec![true])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::bool_with_bitvec("id", [true, false], vec![false, true])
		);
	}

	#[test]
	fn test_float32() {
		let test_instance1 = batch(vec![factory::float32("id", [1.0f32, 2.0])]).unwrap();

		let test_instance2 =
			batch(vec![factory::float32_with_bitvec("id", [3.0f32, 4.0], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::float32_with_bitvec("id", [1.0f32, 2.0, 3.0, 4.0], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_float64() {
		let test_instance1 = batch(vec![factory::float64("id", [1.0f64, 2.0])]).unwrap();

		let test_instance2 =
			batch(vec![factory::float64_with_bitvec("id", [3.0f64, 4.0], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::float64_with_bitvec("id", [1.0f64, 2.0, 3.0, 4.0], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_int8() {
		let test_instance1 = batch(vec![factory::int8("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::int8_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::int8_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_int16() {
		let test_instance1 = batch(vec![factory::int16("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::int16_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::int16_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_int32() {
		let test_instance1 = batch(vec![factory::int32("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::int32_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::int32_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_int64() {
		let test_instance1 = batch(vec![factory::int64("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::int64_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::int64_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_int128() {
		let test_instance1 = batch(vec![factory::int128("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::int128_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::int128_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_string() {
		let test_instance1 =
			batch(vec![masked_utf8("id", vec!["a".to_string(), "b".to_string()], vec![true, true])])
				.unwrap();

		let test_instance2 =
			batch(vec![masked_utf8("id", vec!["c".to_string(), "d".to_string()], vec![true, false])])
				.unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			masked_utf8(
				"id",
				vec!["a".to_string(), "b".to_string(), "c".to_string(), "d".to_string()],
				vec![true, true, true, false]
			)
		);
	}

	#[test]
	fn test_uint8() {
		let test_instance1 = batch(vec![factory::uint8("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::uint8_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::uint8_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_uint16() {
		let test_instance1 = batch(vec![factory::uint16("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::uint16_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::uint16_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_uint32() {
		let test_instance1 = batch(vec![factory::uint32("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::uint32_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::uint32_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_uint64() {
		let test_instance1 = batch(vec![factory::uint64("id", [1, 2])]).unwrap();

		let test_instance2 = batch(vec![factory::uint64_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::uint64_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_uint128() {
		let test_instance1 = batch(vec![factory::uint128("id", [1, 2])]).unwrap();

		let test_instance2 =
			batch(vec![factory::uint128_with_bitvec("id", [3, 4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::uint128_with_bitvec("id", [1, 2, 3, 4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_uuid4() {
		let uuid1 = Uuid4::from(Uuid::new_v4());
		let uuid2 = Uuid4::from(Uuid::new_v4());
		let uuid3 = Uuid4::from(Uuid::new_v4());
		let uuid4 = Uuid4::from(Uuid::new_v4());

		let test_instance1 = batch(vec![factory::uuid4("id", [uuid1, uuid2])]).unwrap();

		let test_instance2 =
			batch(vec![factory::uuid4_with_bitvec("id", [uuid3, uuid4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::uuid4_with_bitvec("id", [uuid1, uuid2, uuid3, uuid4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_uuid7() {
		let uuid1 = Uuid7::from(Uuid::new_v7(Timestamp::from_gregorian_time(1, 1)));
		let uuid2 = Uuid7::from(Uuid::new_v7(Timestamp::from_gregorian_time(1, 2)));
		let uuid3 = Uuid7::from(Uuid::new_v7(Timestamp::from_gregorian_time(2, 1)));
		let uuid4 = Uuid7::from(Uuid::new_v7(Timestamp::from_gregorian_time(2, 2)));

		let test_instance1 = batch(vec![factory::uuid7("id", [uuid1, uuid2])]).unwrap();

		let test_instance2 =
			batch(vec![factory::uuid7_with_bitvec("id", [uuid3, uuid4], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::uuid7_with_bitvec("id", [uuid1, uuid2, uuid3, uuid4], vec![true, true, true, false])
		);
	}

	#[test]
	fn test_with_undefined_lr_promotes_correctly() {
		let test_instance1 = batch(vec![factory::int16_with_bitvec("id", [1, 2], vec![true, false])]).unwrap();

		let test_instance2 = batch(vec![factory::none("id", 2)]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::int16_with_bitvec("id", [1, 2, 0, 0], vec![true, false, false, false])
		);
	}

	#[test]
	fn test_with_undefined_l_promotes_correctly() {
		let test_instance1 = batch(vec![factory::none("score", 2)]).unwrap();

		let test_instance2 =
			batch(vec![factory::int16_with_bitvec("score", [10, 20], vec![true, false])]).unwrap();

		let test_instance1 = append(&test_instance1, &test_instance2).unwrap();

		assert_eq!(
			column(&test_instance1, 0),
			factory::int16_with_bitvec("score", [0, 0, 10, 20], vec![false, false, true, false])
		);
	}

	#[test]
	fn test_fails_on_column_count_mismatch() {
		let test_instance1 = batch(vec![factory::int16("id", [1])]).unwrap();

		let test_instance2 =
			batch(vec![factory::int16("id", [2]), factory::utf8("name", vec!["Bob".to_string()])]).unwrap();

		let result = append(&test_instance1, &test_instance2);
		assert!(result.is_err());
	}

	#[test]
	fn test_fails_on_column_name_mismatch() {
		let test_instance1 = batch(vec![factory::int16("id", [1])]).unwrap();

		let test_instance2 = batch(vec![factory::int16("wrong", [2])]).unwrap();

		let result = append(&test_instance1, &test_instance2);
		assert!(result.is_err());
	}

	#[test]
	fn test_fails_on_type_mismatch() {
		let test_instance1 = batch(vec![factory::int16("id", [1])]).unwrap();

		let test_instance2 = batch(vec![factory::utf8("id", vec!["A".to_string()])]).unwrap();

		let result = append(&test_instance1, &test_instance2);
		assert!(result.is_err());
	}
}

mod row {
	use arrow_array::RecordBatch;
	use arrow_buffer::BooleanBuffer;
	use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
	use reifydb_value::value::{
		Value,
		blob::Blob,
		constraint::TypeConstraint,
		dictionary::{DictionaryEntryId, DictionaryId},
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		value_type::ValueType,
	};

	use super::{column, masked_utf8, view};
	use crate::value::{
		batch::{batch, empty_batch, encoded::append_rows},
		column::factory,
	};

	#[test]
	fn test_before_undefined_bool() {
		let test_instance = batch(vec![factory::none_typed("test_col", ValueType::Bool, 2)]).unwrap();

		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Bool]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Bool(true)]);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::bool_with_bitvec(
				"test_col",
				[false, false, true],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_float32() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Float32]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Float32(OrderedF32::try_from(1.5).unwrap())]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::float32_with_bitvec(
				"test_col",
				[0.0, 0.0, 1.5],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_float64() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Float64]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Float64(OrderedF64::try_from(2.25).unwrap())]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::float64_with_bitvec(
				"test_col",
				[0.0, 0.0, 2.25],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_int8() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int8]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Int8(42)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::int8_with_bitvec(
				"test_col",
				[0, 0, 42],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_int16() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int16]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Int16(-1234)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::int16_with_bitvec(
				"test_col",
				[0, 0, -1234],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_int32() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int32]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Int32(56789)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::int32_with_bitvec(
				"test_col",
				[0, 0, 56789],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_int64() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int64]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Int64(-987654321)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::int64_with_bitvec(
				"test_col",
				[0, 0, -987654321],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_int128() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int128]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Int128(123456789012345678901234567890i128)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::int128_with_bitvec(
				"test_col",
				[0, 0, 123456789012345678901234567890i128],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_string() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Utf8("reifydb".into())]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			masked_utf8(
				"test_col",
				["".to_string(), "".to_string(), "reifydb".to_string()],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_uint8() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Uint8]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Uint8(255)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint8_with_bitvec(
				"test_col",
				[0, 0, 255],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_uint16() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Uint16]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Uint16(65535)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint16_with_bitvec(
				"test_col",
				[0, 0, 65535],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_uint32() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Uint32]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Uint32(4294967295)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint32_with_bitvec(
				"test_col",
				[0, 0, 4294967295],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_uint64() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Uint64]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Uint64(18446744073709551615)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint64_with_bitvec(
				"test_col",
				[0, 0, 18446744073709551615],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_before_undefined_uint128() {
		let test_instance = batch(vec![factory::none("test_col", 2)]).unwrap();
		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Uint128]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::Uint128(340282366920938463463374607431768211455u128)]);
		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint128_with_bitvec(
				"test_col",
				[0, 0, 340282366920938463463374607431768211455u128],
				BooleanBuffer::from(vec![false, false, true])
			)
		);
	}

	#[test]
	fn test_mismatched_columns() {
		let test_instance = empty_batch();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int16]);
		let mut row = shape.allocate_table();
		shape.set_values(&mut row, &[Value::Int16(2)]);

		let err = append_rows(test_instance, &shape, [row.freeze()], vec![]).err().unwrap();
		assert!(err.to_string().contains("mismatched column count: expected 0, got 1"));
	}

	#[test]
	fn test_ok() {
		let test_instance = test_instance_with_columns();

		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int16, ValueType::Bool]);
		let mut row_one = shape.allocate_pod();
		shape.set_values(&mut row_one, &[Value::Int16(2), Value::Bool(true)]);
		let mut row_two = shape.allocate_pod();
		shape.set_values(&mut row_two, &[Value::Int16(3), Value::Bool(false)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int16("int16", [1, 2, 3]));
		assert_eq!(column(&test_instance, 1), factory::bool("bool", [true, true, false]));
	}

	#[test]
	fn test_all_defined_bool() {
		let test_instance = batch(vec![factory::bool("test_col", Vec::<bool>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Bool]);
		let mut row_one = shape.allocate_table();
		shape.set::<bool>(&mut row_one, 0, true);
		let mut row_two = shape.allocate_table();
		shape.set::<bool>(&mut row_two, 0, false);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::bool("test_col", [true, false]));
	}

	#[test]
	fn test_all_defined_float32() {
		let test_instance = batch(vec![factory::float32("test_col", Vec::<f32>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Float32]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Float32(OrderedF32::try_from(1.0).unwrap())]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Float32(OrderedF32::try_from(2.0).unwrap())]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::float32("test_col", [1.0, 2.0]));
	}

	#[test]
	fn test_all_defined_float64() {
		let test_instance = batch(vec![factory::float64("test_col", Vec::<f64>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Float64]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Float64(OrderedF64::try_from(1.0).unwrap())]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Float64(OrderedF64::try_from(2.0).unwrap())]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::float64("test_col", [1.0, 2.0]));
	}

	#[test]
	fn test_all_defined_int8() {
		let test_instance = batch(vec![factory::int8("test_col", Vec::<i8>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int8]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Int8(1)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Int8(2)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int8("test_col", [1, 2]));
	}

	#[test]
	fn test_all_defined_int16() {
		let test_instance = batch(vec![factory::int16("test_col", Vec::<i16>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int16]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Int16(100)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Int16(200)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int16("test_col", [100, 200]));
	}

	#[test]
	fn test_all_defined_int32() {
		let test_instance = batch(vec![factory::int32("test_col", Vec::<i32>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int32]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Int32(1000)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Int32(2000)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int32("test_col", [1000, 2000]));
	}

	#[test]
	fn test_all_defined_int64() {
		let test_instance = batch(vec![factory::int64("test_col", Vec::<i64>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int64]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Int64(10000)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Int64(20000)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int64("test_col", [10000, 20000]));
	}

	#[test]
	fn test_all_defined_int128() {
		let test_instance = batch(vec![factory::int128("test_col", Vec::<i128>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int128]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Int128(1000)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Int128(2000)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int128("test_col", [1000, 2000]));
	}

	#[test]
	fn test_all_defined_string() {
		let test_instance = batch(vec![factory::utf8("test_col", Vec::<String>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Utf8]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Utf8("a".into())]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Utf8("b".into())]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::utf8("test_col", ["a".to_string(), "b".to_string()]));
	}

	#[test]
	fn test_all_defined_uint8() {
		let test_instance = batch(vec![factory::uint8("test_col", Vec::<u8>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint8]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Uint8(1)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Uint8(2)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::uint8("test_col", [1, 2]));
	}

	#[test]
	fn test_all_defined_uint16() {
		let test_instance = batch(vec![factory::uint16("test_col", Vec::<u16>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint16]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Uint16(100)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Uint16(200)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::uint16("test_col", [100, 200]));
	}

	#[test]
	fn test_all_defined_uint32() {
		let test_instance = batch(vec![factory::uint32("test_col", Vec::<u32>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint32]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Uint32(1000)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Uint32(2000)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::uint32("test_col", [1000, 2000]));
	}

	#[test]
	fn test_all_defined_uint64() {
		let test_instance = batch(vec![factory::uint64("test_col", Vec::<u64>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint64]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Uint64(10000)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Uint64(20000)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::uint64("test_col", [10000, 20000]));
	}

	#[test]
	fn test_all_defined_uint128() {
		let test_instance = batch(vec![factory::uint128("test_col", Vec::<u128>::new())]).unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint128]);
		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::Uint128(1000)]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::Uint128(2000)]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::uint128("test_col", [1000, 2000]));
	}

	#[test]
	fn test_row_with_undefined() {
		let test_instance = test_instance_with_columns();

		let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int16, ValueType::Bool]);
		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::none(), Value::Bool(false)]);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::int16_with_bitvec("int16", vec![1, 0], vec![true, false])
		);
		assert_eq!(
			column(&test_instance, 1),
			factory::bool_with_bitvec("bool", [true, false], vec![true, true])
		);
	}

	#[test]
	fn test_row_with_type_mismatch_fails() {
		let test_instance = test_instance_with_columns();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Bool, ValueType::Bool]);
		let mut row = shape.allocate_table();
		shape.set_values(&mut row, &[Value::Bool(true), Value::Bool(true)]);

		let result = append_rows(test_instance, &shape, [row.freeze()], vec![]);
		assert!(result.is_err());
		assert!(result.unwrap_err().to_string().contains("type mismatch"));
	}

	#[test]
	fn test_row_wrong_length_fails() {
		let test_instance = test_instance_with_columns();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int16]);
		let mut row = shape.allocate_table();
		shape.set_values(&mut row, &[Value::Int16(2)]);

		let result = append_rows(test_instance, &shape, [row.freeze()], vec![]);
		assert!(result.is_err());
		assert!(result.unwrap_err().to_string().contains("mismatched column count"));
	}

	#[test]
	fn test_fallback_bool() {
		let test_instance = batch(vec![
			factory::bool("test_col", Vec::<bool>::new()),
			factory::bool("none", Vec::<bool>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Bool, ValueType::Bool]);
		let mut row = shape.allocate_table();
		shape.set::<bool>(&mut row, 0, true);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::bool_with_bitvec("test_col", [true], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::bool_with_bitvec("none", [false], vec![false]));
	}

	#[test]
	fn test_fallback_float32() {
		let test_instance = batch(vec![
			factory::float32("test_col", Vec::<f32>::new()),
			factory::float32("none", Vec::<f32>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Float32, ValueType::Float32]);
		let mut row = shape.allocate_table();
		shape.set::<f32>(&mut row, 0, 1.5f32);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::float32_with_bitvec("test_col", [1.5], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::float32_with_bitvec("none", [0.0], vec![false]));
	}

	#[test]
	fn test_fallback_float64() {
		let test_instance = batch(vec![
			factory::float64("test_col", Vec::<f64>::new()),
			factory::float64("none", Vec::<f64>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Float64, ValueType::Float64]);
		let mut row = shape.allocate_table();
		shape.set::<f64>(&mut row, 0, 2.5f64);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::float64_with_bitvec("test_col", [2.5], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::float64_with_bitvec("none", [0.0], vec![false]));
	}

	#[test]
	fn test_fallback_int8() {
		let test_instance = batch(vec![
			factory::int8("test_col", Vec::<i8>::new()),
			factory::int8("none", Vec::<i8>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int8, ValueType::Int8]);
		let mut row = shape.allocate_table();
		shape.set::<i8>(&mut row, 0, 42i8);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int8_with_bitvec("test_col", [42], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::int8_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_int16() {
		let test_instance = batch(vec![
			factory::int16("test_col", Vec::<i16>::new()),
			factory::int16("none", Vec::<i16>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int16, ValueType::Int16]);
		let mut row = shape.allocate_table();
		shape.set::<i16>(&mut row, 0, -1234i16);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int16_with_bitvec("test_col", [-1234], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::int16_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_int32() {
		let test_instance = batch(vec![
			factory::int32("test_col", Vec::<i32>::new()),
			factory::int32("none", Vec::<i32>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int32, ValueType::Int32]);
		let mut row = shape.allocate_table();
		shape.set::<i32>(&mut row, 0, 56789i32);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int32_with_bitvec("test_col", [56789], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::int32_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_int64() {
		let test_instance = batch(vec![
			factory::int64("test_col", Vec::<i64>::new()),
			factory::int64("none", Vec::<i64>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int64, ValueType::Int64]);
		let mut row = shape.allocate_table();
		shape.set::<i64>(&mut row, 0, -987654321i64);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::int64_with_bitvec("test_col", [-987654321], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::int64_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_int128() {
		let test_instance = batch(vec![
			factory::int128("test_col", Vec::<i128>::new()),
			factory::int128("none", Vec::<i128>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Int128, ValueType::Int128]);
		let mut row = shape.allocate_table();
		shape.set::<i128>(&mut row, 0, 123456789012345678901234567890i128);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::int128_with_bitvec("test_col", [123456789012345678901234567890i128], vec![true])
		);
		assert_eq!(column(&test_instance, 1), factory::int128_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_string() {
		let test_instance = batch(vec![
			factory::utf8("test_col", Vec::<String>::new()),
			factory::utf8("none", Vec::<String>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Utf8, ValueType::Utf8]);
		let mut row = shape.allocate_table();
		shape.set_utf8(&mut row, 0, "reifydb");
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), masked_utf8("test_col", ["reifydb".to_string()], vec![true]));
		assert_eq!(column(&test_instance, 1), masked_utf8("none", ["".to_string()], vec![false]));
	}

	#[test]
	fn test_fallback_uint8() {
		let test_instance = batch(vec![
			factory::uint8("test_col", Vec::<u8>::new()),
			factory::uint8("none", Vec::<u8>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint8, ValueType::Uint8]);
		let mut row = shape.allocate_table();
		shape.set::<u8>(&mut row, 0, 255u8);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::uint8_with_bitvec("test_col", [255], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::uint8_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_uint16() {
		let test_instance = batch(vec![
			factory::uint16("test_col", Vec::<u16>::new()),
			factory::uint16("none", Vec::<u16>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint16, ValueType::Uint16]);
		let mut row = shape.allocate_table();
		shape.set::<u16>(&mut row, 0, 65535u16);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(column(&test_instance, 0), factory::uint16_with_bitvec("test_col", [65535], vec![true]));
		assert_eq!(column(&test_instance, 1), factory::uint16_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_uint32() {
		let test_instance = batch(vec![
			factory::uint32("test_col", Vec::<u32>::new()),
			factory::uint32("none", Vec::<u32>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint32, ValueType::Uint32]);
		let mut row = shape.allocate_table();
		shape.set::<u32>(&mut row, 0, 4294967295u32);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint32_with_bitvec("test_col", [4294967295], vec![true])
		);
		assert_eq!(column(&test_instance, 1), factory::uint32_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_uint64() {
		let test_instance = batch(vec![
			factory::uint64("test_col", Vec::<u64>::new()),
			factory::uint64("none", Vec::<u64>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint64, ValueType::Uint64]);
		let mut row = shape.allocate_table();
		shape.set::<u64>(&mut row, 0, 18446744073709551615u64);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint64_with_bitvec("test_col", [18446744073709551615], vec![true])
		);
		assert_eq!(column(&test_instance, 1), factory::uint64_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_fallback_uint128() {
		let test_instance = batch(vec![
			factory::uint128("test_col", Vec::<u128>::new()),
			factory::uint128("none", Vec::<u128>::new()),
		])
		.unwrap();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Uint128, ValueType::Uint128]);
		let mut row = shape.allocate_table();
		shape.set::<u128>(&mut row, 0, 340282366920938463463374607431768211455u128);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(
			column(&test_instance, 0),
			factory::uint128_with_bitvec(
				"test_col",
				[340282366920938463463374607431768211455u128],
				vec![true]
			)
		);
		assert_eq!(column(&test_instance, 1), factory::uint128_with_bitvec("none", [0], vec![false]));
	}

	#[test]
	fn test_all_defined_dictionary_id() {
		let constraint = TypeConstraint::dictionary(DictionaryId::from(1u64), ValueType::Uint32);
		let shape = RowShape::new(RowFamily::Table, vec![RowShapeField::new("status", constraint)]);

		let test_instance =
			batch(vec![factory::dictionary_id("status", Vec::<DictionaryEntryId>::new())]).unwrap();

		let mut row_one = shape.allocate_table();
		shape.set_values(&mut row_one, &[Value::DictionaryId(DictionaryEntryId::U4(10))]);
		let mut row_two = shape.allocate_table();
		shape.set_values(&mut row_two, &[Value::DictionaryId(DictionaryEntryId::U4(20))]);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(view(&test_instance, "status").get_value(0), Value::DictionaryId(DictionaryEntryId::U4(10)));
		assert_eq!(view(&test_instance, "status").get_value(1), Value::DictionaryId(DictionaryEntryId::U4(20)));
	}

	#[test]
	fn test_fallback_dictionary_id() {
		let dict_constraint = TypeConstraint::dictionary(DictionaryId::from(1u64), ValueType::Uint32);
		let shape = RowShape::new(
			RowFamily::Table,
			vec![
				RowShapeField::new("dict_col", dict_constraint),
				RowShapeField::unconstrained("bool_col", ValueType::Bool),
			],
		);

		let test_instance = batch(vec![
			factory::dictionary_id("dict_col", Vec::<DictionaryEntryId>::new()),
			factory::bool("bool_col", Vec::<bool>::new()),
		])
		.unwrap();

		let mut row = shape.allocate_table();
		shape.set_values(&mut row, &[Value::none(), Value::Bool(true)]);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert!(!view(&test_instance, "dict_col").is_defined(0));
		assert_eq!(view(&test_instance, "bool_col").get_value(0), Value::Bool(true));
	}

	#[test]
	fn test_before_undefined_dictionary_id() {
		let constraint = TypeConstraint::dictionary(DictionaryId::from(2u64), ValueType::Uint32);
		let shape = RowShape::new(RowFamily::Pod, vec![RowShapeField::new("tag", constraint)]);

		let test_instance = batch(vec![factory::none("tag", 2)]).unwrap();

		let mut row = shape.allocate_pod();
		shape.set_values(&mut row, &[Value::DictionaryId(DictionaryEntryId::U4(5))]);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert!(!view(&test_instance, "tag").is_defined(0));
		assert!(!view(&test_instance, "tag").is_defined(1));
		assert!(view(&test_instance, "tag").is_defined(2));
		assert_eq!(view(&test_instance, "tag").get_value(2), Value::DictionaryId(DictionaryEntryId::U4(5)));
	}

	#[test]
	fn test_all_defined_identity_id() {
		let id1 = IdentityId::anonymous();
		let id2 = IdentityId::root();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::IdentityId]);
		let test_instance = batch(vec![factory::identityid("id_col", Vec::<IdentityId>::new())]).unwrap();

		let mut row_one = shape.allocate_table();
		shape.set::<IdentityId>(&mut row_one, 0, id1);
		let mut row_two = shape.allocate_table();
		shape.set::<IdentityId>(&mut row_two, 0, id2);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(view(&test_instance, "id_col").get_value(0), Value::IdentityId(id1));
		assert_eq!(view(&test_instance, "id_col").get_value(1), Value::IdentityId(id2));
	}

	#[test]
	fn test_fallback_identity_id() {
		let id = IdentityId::anonymous();

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::IdentityId, ValueType::Bool]);
		let test_instance = batch(vec![
			factory::identityid("id_col", Vec::<IdentityId>::new()),
			factory::bool("bool_col", Vec::<bool>::new()),
		])
		.unwrap();

		let mut row = shape.allocate_table();
		shape.set::<IdentityId>(&mut row, 0, id);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(view(&test_instance, "id_col").get_value(0), Value::IdentityId(id));
		assert!(view(&test_instance, "id_col").is_defined(0));
		assert!(!view(&test_instance, "bool_col").is_defined(0));
	}

	#[test]
	fn test_all_defined_blob() {
		let blob1 = Blob::new(vec![1, 2, 3]);
		let blob2 = Blob::new(vec![4, 5]);

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Blob]);
		let test_instance = batch(vec![factory::blob("blob_col", Vec::<Blob>::new())]).unwrap();

		let mut row_one = shape.allocate_table();
		shape.set_blob(&mut row_one, 0, &blob1);
		let mut row_two = shape.allocate_table();
		shape.set_blob(&mut row_two, 0, &blob2);

		let test_instance =
			append_rows(test_instance, &shape, [row_one.freeze(), row_two.freeze()], vec![]).unwrap();

		assert_eq!(view(&test_instance, "blob_col").get_value(0), Value::Blob(blob1));
		assert_eq!(view(&test_instance, "blob_col").get_value(1), Value::Blob(blob2));
	}

	#[test]
	fn test_fallback_blob() {
		let blob = Blob::new(vec![10, 20, 30]);

		let shape = RowShape::testing(RowFamily::Table, &[ValueType::Blob, ValueType::Bool]);
		let test_instance = batch(vec![
			factory::blob("blob_col", Vec::<Blob>::new()),
			factory::bool("bool_col", Vec::<bool>::new()),
		])
		.unwrap();

		let mut row = shape.allocate_table();
		shape.set_blob(&mut row, 0, &blob);
		shape.set_none(&mut row, 1);

		let test_instance = append_rows(test_instance, &shape, [row.freeze()], vec![]).unwrap();

		assert_eq!(view(&test_instance, "blob_col").get_value(0), Value::Blob(blob));
		assert!(view(&test_instance, "blob_col").is_defined(0));
		assert!(!view(&test_instance, "bool_col").is_defined(0));
	}

	fn test_instance_with_columns() -> RecordBatch {
		batch(vec![factory::int16("int16", vec![1]), factory::bool("bool", vec![true])]).unwrap()
	}
}

fn masked_utf8(
	name: &str,
	data: impl IntoIterator<Item = impl Into<String>>,
	bitvec: impl Into<BooleanBuffer>,
) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(factory::utf8(name, data), NullBuffer::new(bitvec)).unwrap(),
		false => factory::utf8(name, data),
	}
}
