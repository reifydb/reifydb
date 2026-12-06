// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use super::*;
use crate::value::{Value, decimal::Decimal};

#[test]
fn bare_names_are_the_widest_defaults() {
	assert_eq!(ValueType::from_str("decimal"), Ok(ValueType::decimal(Precision::new(76), Scale::new(10))));
	assert_eq!(ValueType::DECIMAL.to_string(), "Decimal");
	assert_eq!(ValueType::decimal(Precision::new(10), Scale::new(2)).to_string(), "Decimal(10, 2)");
	assert_eq!(ValueType::decimal(Precision::new(76), Scale::new(2)).to_string(), "Decimal(76, 2)");
}

#[test]
fn every_displayed_type_parses_back_to_itself() {
	let types = vec![
		ValueType::Int32,
		ValueType::DECIMAL,
		ValueType::decimal(Precision::new(10), Scale::new(2)),
		ValueType::Option(Box::new(ValueType::Utf8)),
		ValueType::Option(Box::new(ValueType::decimal(Precision::new(12), Scale::new(4)))),
		ValueType::List(Box::new(ValueType::Option(Box::new(ValueType::Int64)))),
		ValueType::Enum("color".to_string()),
		ValueType::Tuple(vec![ValueType::Int8, ValueType::decimal(Precision::new(5), Scale::new(1))]),
		ValueType::Tuple(Vec::new()),
		ValueType::Record(vec![
			("a".to_string(), ValueType::Utf8),
			("b".to_string(), ValueType::List(Box::new(ValueType::Uint16))),
		]),
		ValueType::Record(Vec::new()),
		ValueType::Digest {
			inner: Box::new(ValueType::Float64),
			accuracy: 5_000_000,
		},
		ValueType::Digest {
			inner: Box::new(ValueType::Float64),
			accuracy: 950_000,
		},
	];
	for ty in types {
		assert_eq!(ValueType::from_str(&ty.to_string()), Ok(ty.clone()), "{ty}");
	}
}

#[test]
fn a_malformed_composite_is_rejected_not_guessed() {
	assert_eq!(ValueType::from_str("Option(Int32, Int64)"), Err(()));
	assert_eq!(ValueType::from_str("Decimal(10)"), Err(()));
	assert_eq!(ValueType::from_str("Decimal(10, x)"), Err(()));
	assert_eq!(ValueType::from_str("Digest(Float64, 0.1234567)"), Err(()));
	assert_eq!(ValueType::from_str("Utf8(32)"), Err(()));
}

#[test]
fn width_switches_from_sixteen_to_thirty_two_bytes_past_precision_thirty_eight() {
	assert_eq!(ValueType::decimal(Precision::new(38), Scale::new(2)).size(), 16);
	assert_eq!(ValueType::decimal(Precision::new(39), Scale::new(2)).size(), 32);
	assert_eq!(ValueType::Option(Box::new(ValueType::DECIMAL)).size(), 32);
}

#[test]
fn precision_and_scale_are_read_from_the_family_only() {
	assert_eq!(ValueType::DECIMAL.precision(), Some(Precision::MAX));
	assert_eq!(ValueType::DECIMAL.scale(), Some(Scale::new(10)));
	assert_eq!(ValueType::Int128.precision(), None);
	assert_eq!(ValueType::Float64.scale(), None);
}

#[test]
fn a_value_type_keeps_the_decimal_scale_and_the_widest_precision() {
	let decimal = Decimal::from_str("1.50").unwrap();
	assert_eq!(ValueType::from(&Value::Decimal(decimal)), ValueType::decimal(Precision::MAX, Scale::new(2)));
}
