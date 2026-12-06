// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::constraint::{bytes::FieldBytes, precision::Precision, scale::Scale};

use super::*;

#[test]
fn plain_types_render_lowercase() {
	let r = NameResolver::empty();
	assert_eq!(
		render_column_type(&TypeConstraint::unconstrained(ValueType::Int32), &r, "s").unwrap().type_text,
		"int32"
	);
	assert_eq!(
		render_column_type(&TypeConstraint::unconstrained(ValueType::Utf8), &r, "s").unwrap().type_text,
		"utf8"
	);
}

#[test]
fn option_wraps_inner() {
	let r = NameResolver::empty();
	let tc = TypeConstraint::unconstrained(ValueType::Option(Box::new(ValueType::Int32)));
	assert_eq!(render_column_type(&tc, &r, "s").unwrap().type_text, "option(int32)");
}

#[test]
fn constrained_utf8_and_decimal() {
	let r = NameResolver::empty();
	let utf8 = TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(255)));
	assert_eq!(render_column_type(&utf8, &r, "s").unwrap().type_text, "utf8(255)");

	let dec = TypeConstraint::unconstrained(ValueType::decimal(Precision::new(10), Scale::new(2)));
	assert_eq!(render_column_type(&dec, &r, "s").unwrap().type_text, "decimal(10,2)");
}

#[test]
fn constrained_option_keeps_the_limit_inside_the_option() {
	let r = NameResolver::empty();
	let utf8 = TypeConstraint::with_constraint(
		ValueType::Option(Box::new(ValueType::Utf8)),
		Constraint::BytesMax(FieldBytes::new(255)),
	);
	assert_eq!(render_column_type(&utf8, &r, "s").unwrap().type_text, "option(utf8(255))");

	let dec = TypeConstraint::unconstrained(ValueType::Option(Box::new(ValueType::decimal(
		Precision::new(10),
		Scale::new(2),
	))));
	assert_eq!(render_column_type(&dec, &r, "s").unwrap().type_text, "option(decimal(10,2))");
}

#[test]
fn family_types_render_the_parameters_they_were_declared_with() {
	let r = NameResolver::empty();
	let render = |ty: ValueType| render_column_type(&TypeConstraint::unconstrained(ty), &r, "s").unwrap().type_text;
	assert_eq!(render(ValueType::DECIMAL), "decimal");
	assert_eq!(render(ValueType::decimal(Precision::new(76), Scale::new(0))), "decimal(76,0)");
}

#[test]
fn unsupported_base_type_fails_loud() {
	let r = NameResolver::empty();
	let tc = TypeConstraint::unconstrained(ValueType::Any);
	assert!(matches!(render_column_type(&tc, &r, "s"), Err(ExportError::UnsupportedType { .. })));
}
