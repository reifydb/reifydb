// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShapeField, fingerprint::compute_fingerprint};
use reifydb_value::value::{
	constraint::{Constraint, TypeConstraint, bytes::FieldBytes, precision::Precision, scale::Scale},
	value_type::ValueType,
};

fn make_field(name: &str, field_type: ValueType) -> RowShapeField {
	RowShapeField {
		name: name.to_string(),
		constraint: TypeConstraint::unconstrained(field_type),
		offset: 0,
		size: 0,
	}
}

fn make_constrained_field(name: &str, constraint: TypeConstraint) -> RowShapeField {
	RowShapeField {
		name: name.to_string(),
		constraint,
		offset: 0,
		size: 0,
	}
}

#[test]
fn test_fingerprint_deterministic() {
	let fields1 = vec![make_field("a", ValueType::Int32), make_field("b", ValueType::Utf8)];

	let fields2 = vec![make_field("a", ValueType::Int32), make_field("b", ValueType::Utf8)];

	assert_eq!(compute_fingerprint(RowFamily::Table, &fields1), compute_fingerprint(RowFamily::Table, &fields2));
}

#[test]
fn test_fingerprint_different_names() {
	let fields1 = vec![make_field("a", ValueType::Int32)];
	let fields2 = vec![make_field("b", ValueType::Int32)];

	assert_ne!(compute_fingerprint(RowFamily::Table, &fields1), compute_fingerprint(RowFamily::Table, &fields2));
}

#[test]
fn test_fingerprint_different_types() {
	let fields1 = vec![make_field("a", ValueType::Int32)];
	let fields2 = vec![make_field("a", ValueType::Int64)];

	assert_ne!(compute_fingerprint(RowFamily::Table, &fields1), compute_fingerprint(RowFamily::Table, &fields2));
}

#[test]
fn test_fingerprint_different_order() {
	let fields1 = vec![make_field("a", ValueType::Int32), make_field("b", ValueType::Utf8)];

	let fields2 = vec![make_field("b", ValueType::Utf8), make_field("a", ValueType::Int32)];

	assert_ne!(compute_fingerprint(RowFamily::Table, &fields1), compute_fingerprint(RowFamily::Table, &fields2));
}

#[test]
fn test_fingerprint_empty_shape() {
	let fields: Vec<RowShapeField> = vec![];
	// Should not panic and should produce a valid hash
	let fp = compute_fingerprint(RowFamily::Table, &fields);
	assert_ne!(*fp, 0);
}

#[test]
fn test_fingerprint_utf8_constrained_vs_unconstrained() {
	let unconstrained = vec![make_field("text", ValueType::Utf8)];
	let constrained = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(255))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &unconstrained),
		compute_fingerprint(RowFamily::Table, &constrained),
		"Utf8 unconstrained should differ from Utf8(255)"
	);
}

#[test]
fn test_fingerprint_utf8_same_constraint_deterministic() {
	let fields1 = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(100))),
	)];
	let fields2 = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(100))),
	)];

	assert_eq!(
		compute_fingerprint(RowFamily::Table, &fields1),
		compute_fingerprint(RowFamily::Table, &fields2),
		"Utf8(100) should produce same fingerprint"
	);
}

#[test]
fn test_fingerprint_utf8_different_bytes_max() {
	let small = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(50))),
	)];
	let large = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(500))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &small),
		compute_fingerprint(RowFamily::Table, &large),
		"Utf8(50) should differ from Utf8(500)"
	);
}

#[test]
fn test_fingerprint_blob_constrained_vs_unconstrained() {
	let unconstrained = vec![make_field("data", ValueType::Blob)];
	let constrained = vec![make_constrained_field(
		"data",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(1024))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &unconstrained),
		compute_fingerprint(RowFamily::Table, &constrained),
		"Blob unconstrained should differ from Blob(1024)"
	);
}

#[test]
fn test_fingerprint_blob_same_constraint_deterministic() {
	let fields1 = vec![make_constrained_field(
		"data",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(4096))),
	)];
	let fields2 = vec![make_constrained_field(
		"data",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(4096))),
	)];

	assert_eq!(
		compute_fingerprint(RowFamily::Table, &fields1),
		compute_fingerprint(RowFamily::Table, &fields2),
		"Blob(4096) should produce same fingerprint"
	);
}

#[test]
fn test_fingerprint_blob_different_bytes_max() {
	let small = vec![make_constrained_field(
		"data",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(256))),
	)];
	let large = vec![make_constrained_field(
		"data",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(65536))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &small),
		compute_fingerprint(RowFamily::Table, &large),
		"Blob(256) should differ from Blob(65536)"
	);
}

#[test]
fn test_fingerprint_decimal_constrained_vs_unconstrained() {
	let unconstrained = vec![make_field("amount", ValueType::DECIMAL)];
	let constrained = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(2))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &unconstrained),
		compute_fingerprint(RowFamily::Table, &constrained),
		"Decimal unconstrained should differ from Decimal(10,2)"
	);
}

#[test]
fn test_fingerprint_decimal_same_constraint_deterministic() {
	let fields1 = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(18), Scale::new(6))),
	)];
	let fields2 = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(18), Scale::new(6))),
	)];

	assert_eq!(
		compute_fingerprint(RowFamily::Table, &fields1),
		compute_fingerprint(RowFamily::Table, &fields2),
		"Decimal(18,6) should produce same fingerprint"
	);
}

#[test]
fn test_fingerprint_decimal_different_precision() {
	let low_precision = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(5), Scale::new(2))),
	)];
	let high_precision = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(38), Scale::new(2))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &low_precision),
		compute_fingerprint(RowFamily::Table, &high_precision),
		"Decimal(5,2) should differ from Decimal(38,2)"
	);
}

#[test]
fn test_fingerprint_decimal_different_scale() {
	let low_scale = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(0))),
	)];
	let high_scale = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(8))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &low_scale),
		compute_fingerprint(RowFamily::Table, &high_scale),
		"Decimal(10,0) should differ from Decimal(10,8)"
	);
}

#[test]
fn test_fingerprint_decimal_different_precision_and_scale() {
	let fields1 = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(2))),
	)];
	let fields2 = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(15), Scale::new(4))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &fields1),
		compute_fingerprint(RowFamily::Table, &fields2),
		"Decimal(10,2) should differ from Decimal(15,4)"
	);
}

#[test]
fn test_fingerprint_different_types_same_bytes_max() {
	// The same parameter value on a different base type must never collide, or a column retype goes unnoticed.
	let utf8 = vec![make_constrained_field(
		"field",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(100))),
	)];
	let blob = vec![make_constrained_field(
		"field",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(100))),
	)];
	let decimal = vec![make_constrained_field(
		"field",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(38), Scale::new(0))),
	)];

	let fp_utf8 = compute_fingerprint(RowFamily::Table, &utf8);
	let fp_blob = compute_fingerprint(RowFamily::Table, &blob);
	let fp_decimal = compute_fingerprint(RowFamily::Table, &decimal);

	assert_ne!(fp_utf8, fp_blob, "Utf8(100) should differ from Blob(100)");
	assert_ne!(fp_utf8, fp_decimal, "Utf8(100) should differ from Decimal(38, 0)");
	assert_ne!(fp_blob, fp_decimal, "Blob(100) should differ from Decimal(38, 0)");
}

#[test]
fn test_fingerprint_multiple_constrained_fields() {
	let fields1 = vec![
		make_constrained_field(
			"name",
			TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(255))),
		),
		make_constrained_field(
			"price",
			TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(2))),
		),
		make_constrained_field(
			"data",
			TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(1024))),
		),
	];

	let fields2 = vec![
		make_constrained_field(
			"name",
			TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(255))),
		),
		make_constrained_field(
			"price",
			TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(2))),
		),
		make_constrained_field(
			"data",
			TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(1024))),
		),
	];

	assert_eq!(
		compute_fingerprint(RowFamily::Table, &fields1),
		compute_fingerprint(RowFamily::Table, &fields2),
		"Identical multi-field constrained shapes should produce same fingerprint"
	);
}

#[test]
fn test_fingerprint_multiple_fields_one_constraint_differs() {
	let fields1 = vec![
		make_constrained_field(
			"name",
			TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(255))),
		),
		make_constrained_field(
			"price",
			TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(2))),
		),
	];

	let fields2 = vec![
		make_constrained_field(
			"name",
			TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(255))),
		),
		make_constrained_field(
			"price",
			TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(4))),
		),
	];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &fields1),
		compute_fingerprint(RowFamily::Table, &fields2),
		"Shapes differing only in one constraint should have different fingerprints"
	);
}

#[test]
fn test_fingerprint_mixed_constrained_and_unconstrained() {
	let fields1 = vec![
		make_field("id", ValueType::Int64),
		make_constrained_field(
			"name",
			TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(100))),
		),
		make_field("active", ValueType::Bool),
	];

	let fields2 = vec![
		make_field("id", ValueType::Int64),
		make_field("name", ValueType::Utf8), // Unconstrained
		make_field("active", ValueType::Bool),
	];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &fields1),
		compute_fingerprint(RowFamily::Table, &fields2),
		"Mixed constrained/unconstrained should differ from all unconstrained"
	);
}

#[test]
fn test_fingerprint_bytes_max_edge_values() {
	let value_min = vec![make_constrained_field(
		"data",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(1))),
	)];
	let value_max = vec![make_constrained_field(
		"data",
		TypeConstraint::with_constraint(ValueType::Blob, Constraint::BytesMax(FieldBytes::new(u32::MAX))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &value_min),
		compute_fingerprint(RowFamily::Table, &value_max),
		"Blob(1) should differ from Blob(MAX)"
	);
}

#[test]
fn test_fingerprint_decimal_edge_precision_scale() {
	let precision_min = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(1), Scale::new(0))),
	)];
	let precision_max = vec![make_constrained_field(
		"amount",
		TypeConstraint::unconstrained(ValueType::decimal(Precision::new(76), Scale::new(76))),
	)];

	assert_ne!(
		compute_fingerprint(RowFamily::Table, &precision_min),
		compute_fingerprint(RowFamily::Table, &precision_max),
		"Decimal(1,0) should differ from Decimal(76,76)"
	);
}

#[test]
fn test_fingerprint_adjacent_bytes_max_values() {
	// Test that even adjacent values produce different fingerprints
	let value_99 = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(99))),
	)];
	let value_100 = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(100))),
	)];
	let value_101 = vec![make_constrained_field(
		"text",
		TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(101))),
	)];

	let fp_99 = compute_fingerprint(RowFamily::Table, &value_99);
	let fp_100 = compute_fingerprint(RowFamily::Table, &value_100);
	let fp_101 = compute_fingerprint(RowFamily::Table, &value_101);

	assert_ne!(fp_99, fp_100, "Utf8(99) should differ from Utf8(100)");
	assert_ne!(fp_100, fp_101, "Utf8(100) should differ from Utf8(101)");
	assert_ne!(fp_99, fp_101, "Utf8(99) should differ from Utf8(101)");
}

#[test]
fn the_family_changes_the_fingerprint_so_two_kinds_cannot_share_a_shape() {
	// Without this the registry hands a series the table shape whenever their field lists match.
	let fields = vec![make_field("id", ValueType::Int32)];
	let families = [
		RowFamily::Catalog,
		RowFamily::Table,
		RowFamily::Series,
		RowFamily::RingBuffer,
		RowFamily::Queue,
		RowFamily::QueueAttempt,
		RowFamily::QueueDeduplication,
	];

	for (i, left) in families.iter().enumerate() {
		for right in families.iter().skip(i + 1) {
			assert_ne!(
				compute_fingerprint(*left, &fields),
				compute_fingerprint(*right, &fields),
				"{left:?} and {right:?} share a fingerprint"
			);
		}
	}
}

#[test]
fn the_same_family_and_fields_still_fingerprint_identically() {
	// Shape reuse across objects of one kind is what keeps the registry from growing per object.
	let fields = vec![make_field("id", ValueType::Int32)];

	assert_eq!(compute_fingerprint(RowFamily::Table, &fields), compute_fingerprint(RowFamily::Table, &fields));
}
