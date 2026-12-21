// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	panic::{AssertUnwindSafe, catch_unwind},
	slice::from_ref,
};

use reifydb_codec::row::shape::{
	RowFamily, RowShape, RowShapeField, fingerprint::compute_fingerprint, id::RowShapeId,
	registered::RegisteredRowShape,
};
use reifydb_value::value::{
	Value, constraint::TypeConstraint, digest::Digest, duration::Duration, value_type::ValueType,
};

fn digest_type(inner: ValueType, accuracy: u32) -> ValueType {
	ValueType::digest(inner, accuracy)
}

fn option(ty: ValueType) -> TypeConstraint {
	TypeConstraint::optional_of(ty)
}

fn bare(ty: ValueType) -> TypeConstraint {
	TypeConstraint::of(ty)
}

fn digest_of(inner: ValueType, accuracy: u32, values: impl IntoIterator<Item = Value>) -> Digest {
	let mut digest = Digest::new(inner, accuracy).unwrap();
	for value in values {
		digest.add_value(&value).unwrap();
	}
	digest
}

fn spread_values(inner: &ValueType, count: i32) -> Vec<Value> {
	(0..count)
		.map(|i| {
			let sign = if i % 2 == 0 {
				1.0
			} else {
				-1.0
			};
			let magnitude = 1.03f64.powi(i % 400);
			match inner {
				ValueType::Float64 => Value::float64(sign * magnitude),
				ValueType::Int32 => Value::Int32((sign * magnitude * 1_000.0) as i32),
				ValueType::Duration => Value::Duration(
					Duration::from_milliseconds((sign * magnitude * 10.0) as i64).unwrap(),
				),
				other => panic!("no spread for {other}"),
			}
		})
		.collect()
}

fn shape_of(types: &[ValueType]) -> RowShape {
	shape_of_constraints(&types.iter().cloned().map(bare).collect::<Vec<_>>())
}

fn shape_of_constraints(constraints: &[TypeConstraint]) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		constraints.iter().enumerate().map(|(i, tc)| RowShapeField::new(format!("c{i}"), tc.clone())).collect(),
	)
}

fn write_row(shape: &RowShape, values: &[Value]) -> Vec<u8> {
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_values(&mut row, values).expect("test row value must encode");
	row.to_vec()
}

fn panic_message(run: impl FnOnce()) -> String {
	let payload = catch_unwind(AssertUnwindSafe(run)).expect_err("the read was expected to panic");
	match (payload.downcast_ref::<String>(), payload.downcast_ref::<&str>()) {
		(Some(message), _) => message.clone(),
		(None, Some(message)) => message.to_string(),
		(None, None) => panic!("panic payload is not a string"),
	}
}

fn digest_slot(shape: &RowShape, row: &[u8], index: usize) -> (usize, usize) {
	let at = shape.fields()[index].offset as usize;
	let offset = u32::from_le_bytes(row[at..at + 4].try_into().unwrap()) as usize;
	let length = u32::from_le_bytes(row[at + 4..at + 8].try_into().unwrap()) as usize;
	(shape.dynamic_section_start() + offset, length)
}

#[test]
fn digest_fields_round_trip_for_each_inner_type_accuracy_and_size() {
	// Every stored digest must read back equal, so a percentile from a table matches the one that was written.
	for inner in [ValueType::Float64, ValueType::Int32, ValueType::Duration] {
		for accuracy in [1_000, 10_000, 12_345, 100_000] {
			let shape = shape_of(&[digest_type(inner.clone(), accuracy)]);
			let empty = Digest::new(inner.clone(), accuracy).unwrap();
			let small = digest_of(inner.clone(), accuracy, spread_values(&inner, 3));
			let large = digest_of(inner.clone(), accuracy, spread_values(&inner, 4_000));
			assert!(
				large.bucket_count() > 50,
				"{inner} at {accuracy} ppm built only {} buckets",
				large.bucket_count()
			);
			for digest in [empty, small, large] {
				let value = Value::Digest(Box::new(digest));
				let row = write_row(&shape, from_ref(&value));
				assert_eq!(shape.get_value(&row, 0), value, "{inner} at {accuracy} ppm");
			}
		}
	}
}

#[test]
fn a_digest_field_stores_the_canonical_bytes_behind_an_offset_and_length_slot() {
	// Without the canonical bytes verbatim, stored digests would depend on a second encoding that is not versioned.
	let digest = digest_of(ValueType::Float64, 10_000, [1.0, 2.0, 2.0, -3.5].map(Value::float64));
	let shape = shape_of(&[ValueType::Int32, digest_type(ValueType::Float64, 10_000)]);
	let row = write_row(&shape, &[Value::Int32(7), Value::Digest(Box::new(digest.clone()))]);

	assert_eq!(shape.fields()[1].size, 8, "a digest slot must be the 8-byte offset and length pair");
	let (start, length) = digest_slot(&shape, &row, 1);
	assert_eq!(start, shape.dynamic_section_start(), "the only dynamic field must start the dynamic section");
	assert_eq!(&row[start..start + length], digest.encode().as_slice());
	assert_eq!(row.len(), shape.total_static_size() + digest.encode().len());
}

#[test]
fn two_digest_columns_next_to_fixed_size_columns_survive_every_rewrite() {
	// A digest missing from the dynamic reference arms leaves a stale offset when a neighbour grows or shrinks.
	let first_type = bare(digest_type(ValueType::Float64, 10_000));
	let second_type = option(digest_type(ValueType::Duration, 50_000));
	let shape = shape_of_constraints(&[
		bare(ValueType::Int64),
		first_type,
		bare(ValueType::Utf8),
		bare(ValueType::Float64),
		second_type,
		bare(ValueType::Bool),
	]);
	let first = digest_of(ValueType::Float64, 10_000, spread_values(&ValueType::Float64, 50));
	let second = digest_of(ValueType::Duration, 50_000, spread_values(&ValueType::Duration, 20));
	let values = vec![
		Value::Int64(-9),
		Value::Digest(Box::new(first)),
		Value::Utf8("between".to_string()),
		Value::float64(2.5),
		Value::Digest(Box::new(second.clone())),
		Value::Bool(true),
	];
	let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_values(&mut row, &values).expect("test row value must encode");
	let read_all = |bytes: &[u8]| (0..shape.field_count()).map(|i| shape.get_value(bytes, i)).collect::<Vec<_>>();
	assert_eq!(read_all(&row), values);

	let mut expected = values.clone();
	let grown = digest_of(ValueType::Float64, 10_000, spread_values(&ValueType::Float64, 3_000));
	expected[1] = Value::Digest(Box::new(grown));
	shape.set_value(&mut row, 1, &expected[1]).expect("test row value must encode");
	assert_eq!(read_all(&row), expected, "growing the first digest moved its neighbours");

	expected[1] = Value::Digest(Box::new(Digest::new(ValueType::Float64, 10_000).unwrap()));
	shape.set_value(&mut row, 1, &expected[1]).expect("test row value must encode");
	assert_eq!(read_all(&row), expected, "shrinking the first digest moved its neighbours");

	expected[2] = Value::Utf8("a much longer string between the two digests".to_string());
	shape.set_value(&mut row, 2, &expected[2]).expect("test row value must encode");
	assert_eq!(read_all(&row), expected, "growing the string lost a digest");

	shape.set_value(&mut row, 1, &Value::none()).expect("test row value must encode");
	assert!(matches!(shape.get_value(&row, 1), Value::None { .. }));
	assert_eq!(shape.get_value(&row, 4), Value::Digest(Box::new(second.clone())));
	assert_eq!(shape.get_value(&row, 2), expected[2]);

	shape.set_value(&mut row, 4, &Value::none_of(digest_type(ValueType::Duration, 50_000)))
		.expect("test row value must encode");
	assert!(matches!(shape.get_value(&row, 4), Value::None { .. }));
	assert_eq!(shape.get_value(&row, 2), expected[2]);
	assert_eq!(row.len(), shape.total_static_size() + "a much longer string between the two digests".len());
}

#[test]
fn a_none_digest_reads_back_as_none_and_holds_no_dynamic_bytes() {
	let shape = shape_of_constraints(&[option(digest_type(ValueType::Int32, 1_000)), bare(ValueType::Int32)]);
	let row = write_row(&shape, &[Value::none_of(digest_type(ValueType::Int32, 1_000)), Value::Int32(3)]);
	assert!(matches!(shape.get_value(&row, 0), Value::None { .. }));
	assert_eq!(shape.get_value(&row, 1), Value::Int32(3));
	assert_eq!(row.len(), shape.total_static_size(), "a none digest must not leave bytes behind");
}

#[test]
fn a_corrupt_digest_payload_panics_naming_the_column() {
	// A silently skipped digest would drop every value it holds from the percentile.
	let digest = digest_of(ValueType::Float64, 10_000, [1.0, 2.0].map(Value::float64));
	let shape = shape_of(&[ValueType::Int32, digest_type(ValueType::Float64, 10_000)]);
	let row = write_row(&shape, &[Value::Int32(1), Value::Digest(Box::new(digest))]);
	let (start, length) = digest_slot(&shape, &row, 1);

	let mut unknown_version = row.clone();
	unknown_version[start] = 9;
	let message = panic_message(|| {
		shape.get_value(&unknown_version, 1);
	});
	assert!(message.contains("corrupt digest in column \"c1\""), "{message}");
	assert!(message.contains("version 9"), "{message}");

	let mut truncated = row.clone();
	truncated.truncate(start + length - 1);
	let at = shape.fields()[1].offset as usize;
	truncated[at + 4..at + 8].copy_from_slice(&((length - 1) as u32).to_le_bytes());
	let message = panic_message(|| {
		shape.get_value(&truncated, 1);
	});
	assert!(message.contains("corrupt digest in column \"c1\""), "{message}");

	let mut out_of_row = row.clone();
	out_of_row[at + 4..at + 8].copy_from_slice(&((length + 100) as u32).to_le_bytes());
	let message = panic_message(|| {
		shape.get_value(&out_of_row, 1);
	});
	assert!(message.contains("corrupt digest in column \"c1\""), "{message}");
}

#[test]
fn a_stored_digest_of_another_accuracy_or_inner_type_panics_naming_the_column() {
	// A digest read under the wrong accuracy would merge into another digest and return wrong percentiles.
	let declared = shape_of(&[digest_type(ValueType::Float64, 10_000)]);
	for (inner, accuracy) in [(ValueType::Float64, 20_000), (ValueType::Int32, 10_000)] {
		let writer = shape_of(&[digest_type(inner.clone(), accuracy)]);
		let digest = digest_of(inner.clone(), accuracy, spread_values(&inner, 4));
		let row = write_row(&writer, &[Value::Digest(Box::new(digest))]);
		let message = panic_message(|| {
			declared.get_value(&row, 0);
		});
		assert!(message.contains("column \"c0\""), "{message}");
		assert!(message.contains(&digest_type(inner.clone(), accuracy).to_string()), "{message}");
	}
}

#[test]
fn writing_a_digest_of_another_type_into_a_digest_field_panics_naming_the_column() {
	// Writing it would store bytes that every later read rejects as corrupt.
	let shape = shape_of(&[ValueType::Int32, digest_type(ValueType::Duration, 10_000)]);
	let wrong = digest_of(ValueType::Duration, 20_000, spread_values(&ValueType::Duration, 2));
	let message = panic_message(|| {
		write_row(&shape, &[Value::Int32(1), Value::Digest(Box::new(wrong))]);
	});
	assert!(message.contains("column \"c1\""), "{message}");
	assert!(message.contains("Digest(Duration, 0.02)"), "{message}");
}

#[test]
fn a_digest_field_fingerprint_is_stable_and_tracks_inner_type_and_accuracy() {
	// Two digest types sharing a fingerprint would reuse one stored shape and misread each other's rows.
	let fingerprint = |tc: TypeConstraint| compute_fingerprint(RowFamily::Table, &[RowShapeField::new("d", tc)]);
	let base = fingerprint(bare(digest_type(ValueType::Float64, 10_000)));
	assert_eq!(base, fingerprint(bare(digest_type(ValueType::Float64, 10_000))));
	for other in [
		bare(digest_type(ValueType::Float64, 10_001)),
		bare(digest_type(ValueType::Float32, 10_000)),
		bare(digest_type(ValueType::Int32, 10_000)),
		option(digest_type(ValueType::Float64, 10_000)),
		bare(ValueType::Blob),
	] {
		assert_ne!(
			base,
			fingerprint(other.clone()),
			"{other:?} shares a fingerprint with Digest(Float64, 0.01)"
		);
	}
}
