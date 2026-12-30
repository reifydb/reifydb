// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_store_column_api::block_encoding::{
	BlockEncoding, BlockField, BoundBlockEncoding, Lookback, select_stored,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute, arrays::PrimitiveArray, legacy_session};

use super::DeltaEncoding;

fn field(name: &str, ty: ValueType, nullable: bool) -> BlockField {
	BlockField {
		name: name.to_string(),
		field_type: FieldType::from(ty),
		nullable,
	}
}

fn fields(extra: &[(&str, ValueType, bool)]) -> Vec<BlockField> {
	let mut fields = vec![field("k", ValueType::Uint64, false)];
	fields.extend(extra.iter().map(|(name, ty, nullable)| field(name, ty.clone(), *nullable)));
	fields
}

fn config(column: &str) -> Vec<(String, Value)> {
	vec![("column".to_string(), Value::Utf8(column.to_string()))]
}

fn bound() -> Box<dyn BoundBlockEncoding> {
	DeltaEncoding::new().bind(&fields(&[("value", ValueType::Int64, false)]), &config("value")).unwrap()
}

fn batch(keys: Vec<u64>, values: Vec<i64>) -> Vec<ArrayRef> {
	vec![PrimitiveArray::from_iter(keys).into_array(), PrimitiveArray::from_iter(values).into_array()]
}

fn decode_whole(
	bound: &dyn BoundBlockEncoding,
	version: u32,
	stored: Vec<ArrayRef>,
) -> Result<Vec<ArrayRef>, ValueError> {
	let user = fields(&[("value", ValueType::Int64, false)]);
	let names: Vec<&str> = user.iter().map(|field| field.name.as_str()).collect();
	let picked = select_stored("delta", &bound.stored_fields(), &stored, &bound.needs(&names))?;
	let rows = stored.first().map_or(0, |array| array.len());
	bound.decode_range(version, &names, picked, 0..rows)
}

fn primitive(array: &ArrayRef) -> PrimitiveArray {
	array.clone().execute::<PrimitiveArray>(&mut legacy_session().create_execution_ctx()).unwrap()
}

fn int64(batch: &[ArrayRef], index: usize) -> Vec<i64> {
	primitive(&batch[index]).as_slice::<i64>().to_vec()
}

fn uint64(batch: &[ArrayRef], index: usize) -> Vec<u64> {
	primitive(&batch[index]).as_slice::<u64>().to_vec()
}

fn bind_error(user: &[BlockField], column: &str) -> String {
	let diagnostic = DeltaEncoding::new().bind(user, &config(column)).err().expect("bind must fail").diagnostic();
	assert_eq!(diagnostic.code, "BENC_008", "{diagnostic:?}");
	diagnostic.message
}

#[test]
fn delta_round_trips_values_with_overflowing_steps() {
	let user = batch(vec![3, 2, 1], vec![i64::MAX, i64::MIN, 7]);
	let bound = bound();
	let stored = bound.encode(user.clone()).unwrap();
	let decoded = decode_whole(&*bound, 1, stored).unwrap();
	assert_eq!(decoded.len(), user.len());
	assert_eq!(uint64(&decoded, 0), uint64(&user, 0));
	assert_eq!(int64(&decoded, 1), int64(&user, 1));
}

#[test]
fn delta_stores_differences_after_the_first_row() {
	let stored = bound().encode(batch(vec![1, 2, 3], vec![10, 13, 9])).unwrap();
	assert_eq!(int64(&stored, 1), vec![10, 3, -4]);
}

#[test]
fn delta_leaves_every_other_column_untouched() {
	let user = batch(vec![5, 9, 11], vec![10, 13, 9]);
	let stored = bound().encode(user.clone()).unwrap();
	assert_eq!(uint64(&stored, 0), uint64(&user, 0));
}

#[test]
fn delta_rejects_a_version_it_never_wrote() {
	let bound = DeltaEncoding::with_version(1)
		.bind(&fields(&[("value", ValueType::Int64, false)]), &config("value"))
		.unwrap();
	let stored = bound.encode(batch(vec![1], vec![1])).unwrap();
	assert!(decode_whole(&*bound, 2, stored).is_err());
}

#[test]
fn delta_bind_rejects_missing_column_wrong_type_and_optional() {
	let user = fields(&[
		("value", ValueType::Int64, false),
		("f", ValueType::Float64, false),
		("o", ValueType::Int64, true),
	]);
	for column in ["nope", "f", "o"] {
		let message = bind_error(&user, column);
		assert!(message.contains(&format!("`{column}`")), "{message}");
	}
	assert!(DeltaEncoding::new().bind(&user, &config("value")).is_ok());
}

#[test]
fn delta_bind_rejects_a_user_column_named_like_its_stored_column() {
	let user = fields(&[("value", ValueType::Int64, false), ("value_delta", ValueType::Int64, false)]);
	let message = bind_error(&user, "value");
	assert!(message.contains("value_delta"), "{message}");
}

#[test]
fn delta_stores_the_column_as_column_delta() {
	let bound = bound();
	let names: Vec<String> = bound.stored_fields().iter().map(|f| f.name.clone()).collect();
	assert_eq!(names, vec!["k", "value_delta"]);
	let stored = bound.encode(batch(vec![1, 2, 3], vec![10, 13, 9])).unwrap();
	assert_eq!(stored.len(), names.len());
}

#[test]
fn delta_range_decode_from_row_zero_matches_the_whole_block() {
	// A prefix sum needs every row from the block start, so the encoding must declare a whole-block lookback.
	let bound = bound();
	assert_eq!(bound.lookback(), Lookback::Chunk);
	let user = batch(vec![5, 4, 3, 2, 1], vec![10, -3, 7, i64::MAX, 2]);
	let stored = bound.encode(user.clone()).unwrap();
	let names = ["k", "value"];
	let picked = select_stored("delta", &bound.stored_fields(), &stored, &bound.needs(&names)).unwrap();
	for a in 0..5 {
		for b in a + 1..=5 {
			let window: Vec<ArrayRef> = picked.iter().map(|array| array.slice(0..b).unwrap()).collect();
			let decoded = bound.decode_range(1, &names, window, a..b).unwrap();
			assert_eq!(uint64(&decoded, 0), uint64(&user, 0)[a..b].to_vec(), "keys of window {a}..{b}");
			assert_eq!(int64(&decoded, 1), int64(&user, 1)[a..b].to_vec(), "values of window {a}..{b}");
		}
	}
}
