// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, slice::from_ref};

use reifydb_catalog_impl::testing_catalog;
use reifydb_model::partition::partition_of_values;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_expression::reference::VariableExpression;
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_value::{
	fragment::Fragment,
	value::value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;

const TEXTS: [&str; 9] = ["", "a", "ab", "abc", "ab\u{0}", "b", "\u{e9}t\u{e9}", "\u{1f600}", "zz"];

const INTS: [i64; 9] = [i64::MIN, -1_000, -1, 0, 1, 2, 1_000, i64::MAX - 1, i64::MAX];

fn texts() -> Vec<Value> {
	TEXTS.iter().map(|text| Value::utf8(*text)).collect()
}

fn ints() -> Vec<Value> {
	INTS.iter().map(|int| Value::Int64(*int)).collect()
}

fn bounds(value: &Value) -> [(Bound<Value>, Bound<Value>); 4] {
	[
		(Bound::Included(value.clone()), Bound::Unbounded),
		(Bound::Excluded(value.clone()), Bound::Unbounded),
		(Bound::Unbounded, Bound::Included(value.clone())),
		(Bound::Unbounded, Bound::Excluded(value.clone())),
	]
}

fn satisfies(value: &Value, lower: &Bound<Value>, upper: &Bound<Value>) -> bool {
	let above = match lower {
		Bound::Included(bound) => value.cmp(bound) != Ordering::Less,
		Bound::Excluded(bound) => value.cmp(bound) == Ordering::Greater,
		Bound::Unbounded => true,
	};
	let below = match upper {
		Bound::Included(bound) => value.cmp(bound) != Ordering::Greater,
		Bound::Excluded(bound) => value.cmp(bound) == Ordering::Less,
		Bound::Unbounded => true,
	};
	above && below
}

fn holds(span: &Option<PartitionSpan>, partition: &Partition) -> bool {
	span.as_ref().is_some_and(|span| span.contains(partition))
}

fn assert_exact(values: Vec<Value>, ty: ValueType) {
	for bound in &values {
		for (lower, upper) in bounds(bound) {
			let span = span_of(&[], &lower, &upper).unwrap();
			for value in &values {
				let partition = partition_of_values(&[value.clone()], &[ty.clone()]).unwrap();
				assert_eq!(
					holds(&span, &partition),
					satisfies(value, &lower, &upper),
					"{value:?} against {lower:?} .. {upper:?}"
				);
			}
		}
	}
}

#[test]
fn a_one_column_span_holds_exactly_the_values_its_bounds_admit() {
	// A value bound must flip to the descending bytes with exact edges, otherwise a pruned scan loses or adds rows.
	assert_exact(texts(), ValueType::Utf8);
	assert_exact(ints(), ValueType::Int64);
}

#[test]
fn a_range_after_a_prefix_holds_every_trailing_value_of_an_admitted_value() {
	// A value bound must include every partition whose ranged column equals it, whatever columns follow.
	let types = [ValueType::Utf8, ValueType::Int64, ValueType::Utf8];
	let prefix = Value::utf8("ab");
	for bound in ints() {
		for (lower, upper) in bounds(&bound) {
			let span = span_of(from_ref(&prefix), &lower, &upper).unwrap();
			for first in texts() {
				for int in ints() {
					for last in texts().into_iter().chain([Value::none_of(ValueType::Utf8)]) {
						let row = [first.clone(), int.clone(), last];
						let partition = partition_of_values(&row, &types).unwrap();
						let expected = first == prefix && satisfies(&int, &lower, &upper);
						assert_eq!(
							holds(&span, &partition),
							expected,
							"{row:?} vs {lower:?} .. {upper:?}"
						);
					}
				}
			}
		}
	}
}

#[test]
fn a_prefix_never_holds_a_partition_whose_first_value_only_starts_with_it() {
	// The self-delimiting encoding must keep "ab" apart from "abc" and "ab\0", otherwise a prefix reads foreign
	// rows.
	let types = [ValueType::Utf8, ValueType::Int64];
	let span = span_of(&[Value::utf8("ab")], &Bound::Unbounded, &Bound::Unbounded).unwrap();
	for first in texts() {
		let partition = partition_of_values(&[first.clone(), Value::Int64(1)], &types).unwrap();
		assert_eq!(holds(&span, &partition), first == Value::utf8("ab"), "{first:?}");
	}
}

#[test]
fn bounds_that_cross_give_no_span() {
	// A lower bound above the upper bound must select nothing, otherwise an empty range scans every partition.
	let crossed = span_of(&[], &Bound::Included(Value::Int64(5)), &Bound::Included(Value::Int64(4))).unwrap();
	assert_eq!(crossed, None);
	let touching = span_of(&[], &Bound::Excluded(Value::Int64(5)), &Bound::Excluded(Value::Int64(5))).unwrap();
	assert_eq!(touching, None);
	let single = span_of(&[], &Bound::Included(Value::Int64(5)), &Bound::Included(Value::Int64(5))).unwrap();
	let only = partition_of_values(&[Value::Int64(5)], &[ValueType::Int64]).unwrap();
	assert!(holds(&single, &only));
	for other in [4, 6] {
		let partition = partition_of_values(&[Value::Int64(other)], &[ValueType::Int64]).unwrap();
		assert!(!holds(&single, &partition), "{other}");
	}
}

fn variable(name: &str, ty: ValueType) -> PartitionKey {
	PartitionKey::Variable {
		variable: VariableExpression {
			fragment: Fragment::internal(name),
		},
		ty,
	}
}

fn chosen(keys: Vec<PartitionKey>, values: Vec<(&str, Value)>) -> Option<ChosenSpan> {
	let mut symbols = SymbolTable::new();
	for (name, value) in values {
		symbols.set(name.to_string(), Variable::scalar(value), false).expect("a fresh name");
	}
	let mut admin = create_test_admin_transaction();
	choose_span(&[PartitionKey::Prefix(keys)], &testing_catalog(), &mut Transaction::Admin(&mut admin), &symbols)
		.unwrap()
}

fn range(start: Bound<PartitionKey>, end: Bound<PartitionKey>) -> PartitionKey {
	PartitionKey::Range {
		start: start.map(Box::new),
		end: end.map(Box::new),
	}
}

#[test]
fn a_parameter_bound_resolves_like_a_constant() {
	// A parameter must bound the span exactly as the same constant does, otherwise prepared reads prune
	// differently.
	let constant =
		chosen(vec![range(Bound::Excluded(PartitionKey::Constant(Value::Int32(3))), Bound::Unbounded)], vec![]);
	let parameter = chosen(
		vec![range(Bound::Excluded(variable("1", ValueType::Int32)), Bound::Unbounded)],
		vec![("1", Value::Int64(3))],
	);
	assert!(matches!(constant, Some(ChosenSpan::Within(_))), "{constant:?}");
	assert_eq!(constant, parameter);
}

#[test]
fn an_unreadable_bound_never_narrows_its_side() {
	// A none or mistyped parameter must leave its side open, otherwise rows on that side are lost.
	for value in [Value::none(), Value::utf8("3"), Value::Int64(5_000_000_000)] {
		let only = chosen(
			vec![range(Bound::Excluded(variable("1", ValueType::Int32)), Bound::Unbounded)],
			vec![("1", value.clone())],
		);
		assert_eq!(only, Some(ChosenSpan::All), "{value:?}");
	}
	let prefix = chosen(
		vec![
			variable("1", ValueType::Utf8),
			range(Bound::Excluded(variable("2", ValueType::Int32)), Bound::Unbounded),
		],
		vec![("1", Value::utf8("ab")), ("2", Value::none())],
	);
	let expected = PartitionSpan::prefixed(&partition_of_exact_values(&[Value::utf8("ab")]).unwrap());
	assert_eq!(prefix, Some(ChosenSpan::Within(expected)));
}

#[test]
fn an_unknown_leading_value_drops_the_range_behind_it() {
	// A range belongs to the column after the prefix, so it must never be applied without the prefix before it.
	let dropped = chosen(
		vec![
			variable("1", ValueType::Utf8),
			range(Bound::Excluded(PartitionKey::Constant(Value::Int32(3))), Bound::Unbounded),
		],
		vec![],
	);
	assert_eq!(dropped, Some(ChosenSpan::All));
}

#[test]
fn an_in_prefix_covers_every_listed_value_and_an_empty_list_reads_nothing() {
	// Every listed prefix must lie inside the chosen span, otherwise an in filter loses the rows of one value.
	let listed = chosen(
		vec![PartitionKey::In(vec![
			PartitionKey::Constant(Value::utf8("b")),
			PartitionKey::Constant(Value::utf8("ab")),
		])],
		vec![],
	);
	let Some(ChosenSpan::Within(span)) = listed else {
		panic!("an in prefix must choose a span, got {listed:?}");
	};
	let types = [ValueType::Utf8, ValueType::Int64];
	for first in texts() {
		let partition = partition_of_values(&[first.clone(), Value::Int64(0)], &types).unwrap();
		if first == Value::utf8("b") || first == Value::utf8("ab") {
			assert!(span.contains(&partition), "{first:?}");
		}
	}
	let empty = chosen(
		vec![PartitionKey::InList {
			variable: VariableExpression {
				fragment: Fragment::internal("1"),
			},
			ty: ValueType::Utf8,
		}],
		vec![("1", Value::list(vec![Value::none()], TypeSpec::bare(ValueType::Utf8)))],
	);
	assert_eq!(empty, Some(ChosenSpan::Nothing));
}

#[test]
fn keys_without_a_prefix_are_left_to_the_equality_paths() {
	// Only a prefix may take the span path, otherwise an equality key is resolved twice with different rules.
	let mut admin = create_test_admin_transaction();
	let keys = [PartitionKey::Constant(Value::Int32(3))];
	let chosen = choose_span(&keys, &testing_catalog(), &mut Transaction::Admin(&mut admin), &SymbolTable::new())
		.unwrap();
	assert_eq!(chosen, None);
}
