// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Int32Array, UInt64Array};
use arrow_schema::DataType;

use super::*;
use crate::value::{
	Value,
	container::{temporal_array::datetime_array, wide_int_array::wide_array},
};

fn user(name: &str, values: Vec<i32>) -> (FieldRef, ArrayRef) {
	let field = to_field(
		name,
		&FieldType {
			value_type: Some(ValueType::Int32),
			..FieldType::default()
		},
	);
	(Arc::new(field), Arc::new(Int32Array::from(values)))
}

fn batch(columns: Vec<(FieldRef, ArrayRef)>) -> RecordBatch {
	let (fields, arrays): (Vec<FieldRef>, Vec<ArrayRef>) = columns.into_iter().unzip();
	RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn names(batch: &RecordBatch) -> Vec<String> {
	batch.schema_ref().fields().iter().map(|field| field.name().clone()).collect()
}

fn stamps(values: Vec<i64>) -> ArrayRef {
	Arc::new(datetime_array(values.into_iter().map(DateTime::from_nanos)))
}

#[test]
fn row_numbers_read_the_rownum_column_and_are_empty_when_it_is_absent() {
	let plain = batch(vec![user("a", vec![1, 2])]);
	assert!(row_numbers(&plain).unwrap().is_empty());
	let numbered = with_system_column(plain, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![7u64, 9])))
		.unwrap();
	assert_eq!(row_numbers(&numbered).unwrap(), &[RowNumber(7), RowNumber(9)]);
}

#[test]
fn partitions_decode_the_sixteen_byte_column() {
	let wide: ArrayRef = Arc::new(wide_array([1u128 << 100, 3]));
	let with = with_system_column(batch(vec![user("a", vec![1, 2])]), SystemColumn::Partitions, wide).unwrap();
	assert_eq!(partitions(&with).unwrap(), vec![Partition(1u128 << 100), Partition(3)]);
}

#[test]
fn datetime_getters_read_their_own_column() {
	let base = batch(vec![user("a", vec![1])]);
	let base = with_system_column(base, SystemColumn::CreatedAt, stamps(vec![10])).unwrap();
	let base = with_system_column(base, SystemColumn::UpdatedAt, stamps(vec![20])).unwrap();
	let base = with_system_column(base, SystemColumn::Time, stamps(vec![30])).unwrap();
	let base =
		with_system_column(base, SystemColumn::CommitVersion, Arc::new(UInt64Array::from(vec![5u64]))).unwrap();
	assert_eq!(created_at(&base).unwrap(), &[DateTime::from_nanos(10)]);
	assert_eq!(updated_at(&base).unwrap(), &[DateTime::from_nanos(20)]);
	assert_eq!(time(&base).unwrap(), &[DateTime::from_nanos(30)]);
	assert_eq!(commit_versions(&base).unwrap(), &[5]);
}

#[test]
fn a_getter_rejects_a_none_row() {
	let mixed: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1), None]).with_timezone("+00:00"));
	let with = with_system_column(batch(vec![user("a", vec![1, 2])]), SystemColumn::Time, mixed).unwrap();
	assert!(with.schema_ref().field_with_name("#time").unwrap().is_nullable());
	assert!(time(&with).is_err());
}

#[test]
fn a_getter_rejects_a_column_of_the_wrong_arrow_type() {
	let (_, wrong) = user("#rownum", vec![1]);
	let field = Arc::new(Field::new("#rownum", wrong.data_type().clone(), false));
	let bad = batch(vec![(field, wrong)]);
	assert!(row_numbers(&bad).is_err());
}

#[test]
fn system_columns_are_inserted_after_user_columns_in_all_order() {
	let base = batch(vec![user("a", vec![1]), user("b", vec![2])]);
	let base = with_system_column(base, SystemColumn::Time, stamps(vec![3])).unwrap();
	let base = with_system_column(base, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![1u64]))).unwrap();
	let base = with_system_column(base, SystemColumn::CreatedAt, stamps(vec![4])).unwrap();
	assert_eq!(names(&base), ["a", "b", "#rownum", "#created_at", "#time"]);
}

#[test]
fn a_present_system_column_is_replaced_in_place() {
	let base = with_system_column(
		batch(vec![user("a", vec![1])]),
		SystemColumn::RowNumbers,
		Arc::new(UInt64Array::from(vec![1u64])),
	)
	.unwrap();
	let replaced =
		with_system_column(base, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![8u64]))).unwrap();
	assert_eq!(names(&replaced), ["a", "#rownum"]);
	assert_eq!(row_numbers(&replaced).unwrap(), &[RowNumber(8)]);
}

#[test]
fn a_system_column_on_an_empty_batch_sets_the_row_count() {
	let empty = RecordBatch::new_empty(Arc::new(Schema::empty()));
	let with = with_system_column(empty, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![1u64, 2, 3])))
		.unwrap();
	assert_eq!(with.num_rows(), 3);
}

#[test]
fn a_system_column_of_the_wrong_length_is_rejected() {
	let result = with_system_column(
		batch(vec![user("a", vec![1, 2])]),
		SystemColumn::RowNumbers,
		Arc::new(UInt64Array::from(vec![1u64])),
	);
	assert!(result.is_err());
}

#[test]
fn keep_drops_only_unnamed_system_columns() {
	let op = Arc::new(Field::new("#op", DataType::Int32, false));
	let base = batch(vec![user("a", vec![1]), (op, Arc::new(Int32Array::from(vec![1])))]);
	let base = with_system_column(base, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![1u64]))).unwrap();
	let base = with_system_column(base, SystemColumn::CreatedAt, stamps(vec![1])).unwrap();
	let base = with_system_column(base, SystemColumn::Time, stamps(vec![1])).unwrap();
	let kept = keep_system_columns(&base, &[SystemColumn::RowNumbers, SystemColumn::Time]).unwrap();
	assert_eq!(names(&kept), ["a", "#op", "#rownum", "#time"]);
	assert_eq!(kept.num_rows(), 1);
}

#[test]
fn a_bare_name_resolves_to_the_system_column_first() {
	let base = batch(vec![user("rownum", vec![5]), user("x", vec![6])]);
	let base = with_system_column(base, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![1u64]))).unwrap();
	assert_eq!(resolve_column(&base, "rownum"), Some(2));
	assert_eq!(resolve_column(&base, "#rownum"), Some(2));
	assert_eq!(resolve_column(&base, "x"), Some(1));
	assert_eq!(resolve_column(&base, "created_at"), None);
	assert_eq!(resolve_column(&base, "missing"), None);
}

#[test]
fn rows_without_any_column_are_rejected() {
	let counted = RecordBatch::try_new_with_options(
		Arc::new(Schema::empty()),
		vec![],
		&RecordBatchOptions::new().with_row_count(Some(2)),
	)
	.unwrap();
	assert!(check_user_columns(&counted).is_err());
	let named = with_system_column(
		RecordBatch::new_empty(Arc::new(Schema::empty())),
		SystemColumn::RowNumbers,
		Arc::new(UInt64Array::from(vec![1u64, 2])),
	)
	.unwrap();
	assert!(check_user_columns(&named).is_ok());
	assert!(check_user_columns(&RecordBatch::new_empty(Arc::new(Schema::empty()))).is_ok());
}

#[test]
fn a_hash_prefix_marks_a_system_field() {
	assert!(is_system_field(&Field::new("#rownum", DataType::UInt64, false)));
	assert!(is_system_field(&Field::new("#op", DataType::Int32, false)));
	assert!(!is_system_field(&Field::new("rownum", DataType::UInt64, false)));
}

#[test]
fn column_view_finds_a_column_by_its_exact_name() {
	let base = batch(vec![user("rownum", vec![5])]);
	let base = with_system_column(base, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![9u64]))).unwrap();
	let user_view = column_view(&base, "rownum").unwrap().unwrap();
	assert_eq!(user_view.get_value(0), Value::Int32(5));
	let system_view = column_view(&base, "#rownum").unwrap().unwrap();
	assert_eq!(system_view.get_value(0), Value::Uint64(9));
	assert!(column_view(&base, "missing").unwrap().is_none());
}

#[test]
fn require_getters_fail_naming_the_absent_column() {
	let plain = batch(vec![user("a", vec![1])]);
	for (result, name) in [
		(require_row_numbers(&plain).map(|_| ()), "#rownum"),
		(require_created_at(&plain).map(|_| ()), "#created_at"),
		(require_updated_at(&plain).map(|_| ()), "#updated_at"),
		(require_time(&plain).map(|_| ()), "#time"),
	] {
		let message = format!("{:?}", result.unwrap_err());
		assert!(message.contains(name), "{name} missing from {message}");
	}
}

#[test]
fn require_getters_read_a_present_column() {
	let base = batch(vec![user("a", vec![1])]);
	let base = with_system_column(base, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![4u64]))).unwrap();
	let base = with_system_column(base, SystemColumn::CreatedAt, stamps(vec![10])).unwrap();
	let base = with_system_column(base, SystemColumn::UpdatedAt, stamps(vec![20])).unwrap();
	let base = with_system_column(base, SystemColumn::Time, stamps(vec![30])).unwrap();
	assert_eq!(require_row_numbers(&base).unwrap(), &[RowNumber(4)]);
	assert_eq!(require_created_at(&base).unwrap(), &[DateTime::from_nanos(10)]);
	assert_eq!(require_updated_at(&base).unwrap(), &[DateTime::from_nanos(20)]);
	assert_eq!(require_time(&base).unwrap(), &[DateTime::from_nanos(30)]);
}

#[test]
fn require_getters_still_reject_a_none_row() {
	let mixed: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1), None]).with_timezone("+00:00"));
	let with = with_system_column(batch(vec![user("a", vec![1, 2])]), SystemColumn::Time, mixed).unwrap();
	assert!(require_time(&with).is_err());
}

#[test]
fn user_columns_skip_every_hash_column_in_order() {
	let op = Arc::new(Field::new("#op", DataType::Int32, false));
	let base = batch(vec![user("a", vec![1]), (op, Arc::new(Int32Array::from(vec![2]))), user("b", vec![3])]);
	let base = with_system_column(base, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![1u64]))).unwrap();
	let names: Vec<&str> = user_columns(&base).map(|(field, _)| field.name().as_str()).collect();
	assert_eq!(names, ["a", "b"]);
	let (_, b) = user_columns(&base).nth(1).unwrap();
	assert_eq!(b.as_any().downcast_ref::<Int32Array>().unwrap().value(0), 3);
	assert_eq!(user_columns(&RecordBatch::new_empty(Arc::new(Schema::empty()))).count(), 0);
}
