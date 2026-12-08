// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{expression::reference::VariableExpression, interface::catalog::series::TimestampPrecision};
use reifydb_evaluate::stack::Variable;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::query::QueryTransaction;
use reifydb_value::{
	fragment::Fragment,
	value::{datetime::DateTime, value_type::ValueType},
};

use super::*;

fn bound(text: &str) -> SeriesBound {
	SeriesBound::Variable(VariableExpression {
		fragment: Fragment::internal(text),
	})
}

fn symbols(values: Vec<(&str, Value)>) -> SymbolTable {
	let mut symbols = SymbolTable::new();
	for (name, value) in values {
		symbols.set(name.to_string(), Variable::scalar(value), false).expect("a fresh name");
	}
	symbols
}

fn ranged(
	starts: &[SeriesBound],
	ends: &[SeriesBound],
	partition_keys: Option<&[PartitionKey]>,
	key: &SeriesKey,
	layout: ScanLayout,
	symbols: &SymbolTable,
) -> Option<SeriesRange> {
	let admin = create_test_admin_transaction();
	let mut query = QueryTransaction::new(
		admin.multi.begin_query(admin.multi.generate_transaction_id()).unwrap(),
		admin.single.clone(),
		Arc::new(TransactionContext::system(admin.context().runtime.clone())),
	);
	query.layout = layout;
	choose_series_range(
		starts,
		ends,
		partition_keys,
		key,
		&Catalog::testing(),
		&mut Transaction::Query(&mut query),
		symbols,
	)
	.unwrap()
}

fn integer_key() -> SeriesKey {
	SeriesKey::Integer {
		column: "ts".to_string(),
	}
}

fn range(start: Option<u64>, end: Option<u64>) -> Option<SeriesRange> {
	Some(SeriesRange {
		partition: None,
		start,
		end,
		nothing: false,
	})
}

#[test]
fn variable_bounds_narrow_to_a_start_and_an_exclusive_end() {
	let values = symbols(vec![("1", Value::Int32(3)), ("2", Value::Uint64(9))]);
	let chosen = ranged(&[bound("$1")], &[bound("$2")], None, &integer_key(), ScanLayout::Row, &values);

	assert_eq!(chosen, range(Some(3), Some(10)));
}

#[test]
fn the_tightest_of_several_bounds_wins() {
	let values = symbols(vec![("1", Value::Int32(3)), ("2", Value::Int32(20))]);
	let chosen = ranged(
		&[bound("$1"), SeriesBound::Constant(5)],
		&[bound("$2"), SeriesBound::Constant(30)],
		None,
		&integer_key(),
		ScanLayout::Row,
		&values,
	);

	assert_eq!(chosen, range(Some(5), Some(21)));
}

#[test]
fn a_bound_that_is_not_a_key_value_is_dropped() {
	let starts = [bound("$1")];
	for value in [Value::Int32(-1), Value::Utf8("3".to_string()), Value::none(), Value::float64(3.0)] {
		let chosen = ranged(
			&starts,
			&[],
			None,
			&integer_key(),
			ScanLayout::Row,
			&symbols(vec![("1", value.clone())]),
		);
		assert_eq!(chosen, range(None, None), "{value:?}");
	}
	let end_max = ranged(
		&[],
		&[bound("$1")],
		None,
		&integer_key(),
		ScanLayout::Row,
		&symbols(vec![("1", Value::Uint64(u64::MAX))]),
	);
	assert_eq!(end_max, range(None, None));
}

#[test]
fn a_datetime_bound_floors_to_the_key_precision() {
	let key = SeriesKey::DateTime {
		column: "ts".to_string(),
		precision: TimestampPrecision::Second,
	};
	let at = DateTime::from_nanos(1_500_000_000);
	let values = symbols(vec![("1", Value::DateTime(at)), ("2", Value::Int32(1))]);

	let chosen = ranged(&[bound("$1")], &[bound("$1")], None, &key, ScanLayout::Row, &values);
	assert_eq!(chosen, range(Some(1), Some(2)));

	let integer_on_datetime = ranged(&[bound("$2")], &[], None, &key, ScanLayout::Row, &values);
	assert_eq!(integer_on_datetime, range(None, None));
}

#[test]
fn an_unresolved_partition_and_a_column_layout_keep_the_planned_scan() {
	let keys = [PartitionKey::Variable {
		variable: VariableExpression {
			fragment: Fragment::internal("$9"),
		},
		ty: ValueType::Utf8,
	}];
	let values = symbols(vec![("1", Value::Int32(3))]);

	assert_eq!(ranged(&[bound("$1")], &[], Some(&keys), &integer_key(), ScanLayout::Row, &values), None);
	assert_eq!(ranged(&[bound("$1")], &[], None, &integer_key(), ScanLayout::Column, &values), None);
}
