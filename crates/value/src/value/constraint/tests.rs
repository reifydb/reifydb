// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use super::*;
use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
};

#[test]
fn test_unconstrained_type() {
	let tc = TypeConstraint::unconstrained(ValueType::Utf8);
	assert_eq!(tc.base_type, ValueType::Utf8);
	assert_eq!(tc.constraint, None);
	assert!(tc.is_unconstrained());
}

#[test]
fn test_constrained_utf8() {
	let tc = TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(50)));
	assert_eq!(tc.base_type, ValueType::Utf8);
	assert_eq!(tc.constraint, Some(Constraint::BytesMax(FieldBytes::new(50))));
	assert!(!tc.is_unconstrained());
}

#[test]
fn test_constrained_decimal() {
	let tc = TypeConstraint::unconstrained(decimal_10_2());
	assert_eq!(tc.base_type, ValueType::decimal(Precision::new(10), Scale::new(2)));
	assert_eq!(tc.base_type.precision(), Some(Precision::new(10)));
	assert_eq!(tc.base_type.scale(), Some(Scale::new(2)));
	assert_eq!(tc.constraint, None);
}

#[test]
fn test_validate_utf8_within_limit() {
	let tc = TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(10)));
	let mut value = Value::Utf8("hello".to_string());
	assert!(tc.coerce(&mut value).is_ok());
}

#[test]
fn test_validate_utf8_exceeds_limit() {
	let tc = TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(5)));
	let mut value = Value::Utf8("hello world".to_string());
	assert!(tc.coerce(&mut value).is_err());
}

#[test]
fn test_validate_unconstrained() {
	let tc = TypeConstraint::unconstrained(ValueType::Utf8);
	let mut value = Value::Utf8("any length string is fine here".to_string());
	assert!(tc.coerce(&mut value).is_ok());
}

#[test]
fn test_validate_none_rejected_for_non_option() {
	let tc = TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(5)));
	let mut value = Value::none();
	assert!(tc.coerce(&mut value).is_err());
}

#[test]
fn test_validate_none_accepted_for_option() {
	let tc = TypeConstraint::unconstrained(ValueType::Utf8).optional_if(true);
	let mut value = Value::none();
	assert!(tc.coerce(&mut value).is_ok());
}

#[test]
fn test_to_string() {
	let tc1 = TypeConstraint::unconstrained(ValueType::Utf8);
	assert_eq!(tc1.to_string(), "Utf8");

	let tc2 = TypeConstraint::with_constraint(ValueType::Utf8, Constraint::BytesMax(FieldBytes::new(50)));
	assert_eq!(tc2.to_string(), "Utf8(50)");

	let tc3 = TypeConstraint::unconstrained(decimal_10_2());
	assert_eq!(tc3.to_string(), "Decimal(10, 2)");
}

fn decimal_10_2() -> ValueType {
	ValueType::decimal(Precision::new(10), Scale::new(2))
}

fn coerce_decimal(column: ValueType, text: &str) -> Result<Value, ValueError> {
	let mut value = Value::Decimal(Decimal::from_str(text).unwrap());
	TypeConstraint::unconstrained(column).coerce(&mut value)?;
	Ok(value)
}

#[test]
fn a_decimal_write_is_rescaled_to_the_column_scale_never_rounded() {
	assert_eq!(coerce_decimal(decimal_10_2(), "1.2").unwrap().to_string(), "1.20");
	assert_eq!(coerce_decimal(decimal_10_2(), "1.23").unwrap().to_string(), "1.23");
	assert_eq!(coerce_decimal(decimal_10_2(), "1.2300").unwrap().to_string(), "1.23");
	assert_eq!(coerce_decimal(decimal_10_2(), "1.235").unwrap_err().code, "CONSTRAINT_006");
	assert_eq!(coerce_decimal(decimal_10_2(), "-0.001").unwrap_err().code, "CONSTRAINT_006");
	let optional = TypeConstraint::unconstrained(decimal_10_2()).optional_if(true);
	let mut seven = Value::Decimal(Decimal::from_str("7").unwrap());
	optional.coerce(&mut seven).unwrap();
	assert_eq!(seven.to_string(), "7.00");
	let mut too_fine = Value::Decimal(Decimal::from_str("7.001").unwrap());
	assert_eq!(optional.coerce(&mut too_fine).unwrap_err().code, "CONSTRAINT_006");
}

#[test]
fn a_decimal_write_counts_precision_at_the_column_scale() {
	assert_eq!(coerce_decimal(decimal_10_2(), "12345678.99").unwrap().to_string(), "12345678.99");
	assert_eq!(coerce_decimal(decimal_10_2(), "123456789.9").unwrap_err().code, "CONSTRAINT_005");
	assert_eq!(coerce_decimal(decimal_10_2(), "123456789").unwrap_err().code, "CONSTRAINT_005");
	let widest = ValueType::decimal(Precision::MAX, Scale::new(10));
	assert_eq!(coerce_decimal(widest, &"9".repeat(67)).unwrap_err().code, "CONSTRAINT_005");
}

#[test]
fn decimal_writes_are_bounded_by_the_declared_precision() {
	let decimal_3_0 = ValueType::decimal(Precision::new(3), Scale::new(0));
	assert_eq!(coerce_decimal(decimal_3_0.clone(), "-999").unwrap().to_string(), "-999");
	assert_eq!(coerce_decimal(decimal_3_0, "-1000").unwrap_err().code, "CONSTRAINT_005");
	let widest = ValueType::decimal(Precision::MAX, Scale::new(0));
	assert!(coerce_decimal(widest, &"9".repeat(76)).is_ok());
}
