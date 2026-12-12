// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::value::{
	decimal::Decimal,
	value_type::{
		interned::{TypeEntry, TypeRef},
		type_spec::TypeSpec,
	},
};

#[test]
fn test_deterministic() {
	let a = Partition::of(&[Value::Utf8("us".to_string())]);
	let b = Partition::of(&[Value::Utf8("us".to_string())]);
	assert_eq!(a, b, "same values must hash to the same partition");
}

#[test]
fn test_distinct_values_distinct_partition() {
	let us = Partition::of(&[Value::Utf8("us".to_string())]);
	let eu = Partition::of(&[Value::Utf8("eu".to_string())]);
	assert_ne!(us, eu, "different values should (overwhelmingly) hash differently");
}

#[test]
fn test_multi_column() {
	let a = Partition::of(&[Value::Utf8("us".to_string()), Value::Uint64(1)]);
	let b = Partition::of(&[Value::Utf8("us".to_string()), Value::Uint64(2)]);
	assert_ne!(a, b);
}

#[test]
fn equal_decimals_of_different_precision_share_a_partition() {
	// Decimal equality ignores precision, so a precision in the hash would split one partition into many.
	let narrow = Decimal::parse("1.5").unwrap().fits(2, 1).unwrap();
	let wide = Decimal::parse("1.5").unwrap().fits(20, 1).unwrap();
	assert_ne!(narrow.precision(), wide.precision());
	assert_eq!(Value::Decimal(narrow.clone()), Value::Decimal(wide.clone()));
	assert_eq!(Partition::of(&[Value::Decimal(narrow)]), Partition::of(&[Value::Decimal(wide)]));
}

#[test]
fn equal_lists_and_records_of_decimals_of_different_precision_share_a_partition() {
	// Composite equality ignores the type ref and nested precision, so either in the hash would split one
	// partition.
	let decimal =
		|text: &str, precision: u8| Value::Decimal(Decimal::parse(text).unwrap().fits(precision, 1).unwrap());
	let spec = |value: &Value| TypeSpec::bare(value.get_type());
	let list = |item: Value| {
		let element = TypeRef::of(TypeEntry::Spec(spec(&item)));
		Value::List(vec![item], element)
	};
	let record = |item: Value| {
		let fields = TypeRef::of(TypeEntry::Fields(vec![("a".to_string(), spec(&item))]));
		Value::Record(vec![("a".to_string(), item)], fields)
	};
	let tuple = |item: Value| {
		let elements = TypeRef::of(TypeEntry::Elements(vec![spec(&item)]));
		Value::Tuple(vec![item], elements)
	};
	let (narrow, wide) = (decimal("1.5", 2), decimal("1.5", 20));
	assert_ne!(narrow.get_type(), wide.get_type());
	let wraps: [&dyn Fn(Value) -> Value; 3] = [&list, &record, &tuple];
	for wrap in wraps {
		let (left, right) = (wrap(narrow.clone()), wrap(wide.clone()));
		assert_eq!(left, right);
		assert_eq!(Partition::of(&[left]), Partition::of(&[right]));
		assert_ne!(
			Partition::of(&[wrap(narrow.clone())]),
			Partition::of(&[wrap(decimal("2.5", 2))]),
			"distinct nested decimals must still hash apart"
		);
	}
}
