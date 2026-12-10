// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{internal_error, value::rows::typed_column};
use reifydb_value::fragment::Fragment;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		digest::Digest,
		duration::Duration,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

const ACCURACY: u32 = 10_000;

fn digest_type(inner: ValueType, accuracy: u32) -> ValueType {
	ValueType::Digest {
		inner: Box::new(inner),
		accuracy,
	}
}

fn float_digest(values: impl IntoIterator<Item = f64>) -> Digest {
	let mut digest = Digest::new(ValueType::Float64, ACCURACY).unwrap();
	for value in values {
		digest.add_value(&Value::float64(value)).unwrap();
	}
	digest
}

fn duration_digest(millis: impl IntoIterator<Item = i64>) -> Digest {
	let mut digest = Digest::new(ValueType::Duration, ACCURACY).unwrap();
	for ms in millis {
		digest.add_value(&Value::Duration(Duration::from_milliseconds(ms).unwrap())).unwrap();
	}
	digest
}

fn digest_value(digest: &Digest) -> Value {
	Value::Digest(Box::new(digest.clone()))
}

fn column_of(ty: ValueType, rows: &[Option<Digest>]) -> Result<(FieldType, Vec<Value>), ValueError> {
	let values = rows
		.iter()
		.map(|row| match row {
			Some(digest) => digest_value(digest),
			None => Value::none(),
		})
		.collect();
	typed_column(Some(TypeSpec::bare(ty)), values, &|| Fragment::internal("none"), |_, declared, found| {
		internal_error!("cannot push a {} into a {} column", found, declared)
	})
}

fn rows() -> Vec<Option<Digest>> {
	vec![Some(float_digest([1.0, 2.0, 3.0])), None, Some(float_digest([])), Some(float_digest([-4.0, 1e6]))]
}

fn expected(rows: &[Option<Digest>]) -> Vec<Value> {
	rows.iter()
		.map(|row| match row {
			Some(digest) => digest_value(digest),
			None => Value::none_of(digest_type(ValueType::Float64, ACCURACY)),
		})
		.collect()
}

#[test]
fn push_keeps_every_digest_and_none_with_the_column_type() {
	// A digest column that loses its inner type or accuracy can no longer be merged or encoded.
	let rows = rows();
	let (field_type, values) = column_of(digest_type(ValueType::Float64, ACCURACY), &rows).unwrap();

	assert_eq!(values, expected(&rows));
	assert_eq!((field_type.value_type, field_type.optional), (digest_type(ValueType::Float64, ACCURACY), true));
	assert!(!matches!(values[0], Value::None { .. })
		&& matches!(values[1], Value::None { .. })
		&& !matches!(values[2], Value::None { .. }));
}

#[test]
fn extend_refuses_a_digest_column_with_another_accuracy_or_inner_type() {
	// Mixing params in one column would make a later merge combine incompatible buckets.
	let mut coarse = Digest::new(ValueType::Float64, 50_000).unwrap();
	coarse.add_value(&Value::float64(1.0)).unwrap();
	let other_accuracy =
		column_of(digest_type(ValueType::Float64, ACCURACY), &[Some(float_digest([1.0])), Some(coarse)]);
	assert!(other_accuracy.is_err());

	let other_inner = column_of(
		digest_type(ValueType::Float64, ACCURACY),
		&[Some(float_digest([1.0])), Some(duration_digest([1]))],
	);
	assert!(other_inner.is_err());
}

#[test]
fn a_digest_pushed_into_a_column_with_other_params_panics_with_both_types() {
	// Storing it silently would keep a digest the column type misdescribes, so the refusal must name both types.
	let err = column_of(digest_type(ValueType::Float64, ACCURACY), &[Some(duration_digest([1]))]).unwrap_err();
	let wanted = format!(
		"cannot push a {} into a {} column",
		digest_type(ValueType::Duration, ACCURACY),
		digest_type(ValueType::Float64, ACCURACY)
	);
	assert!(err.message.contains(&wanted), "{}", err.message);
}
