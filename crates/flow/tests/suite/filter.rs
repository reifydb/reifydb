// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow::{
	context::FlowContext,
	operator::filter::FilterOperator,
	txn::{Find, Resolve},
};
use reifydb_model::{
	common::CommitVersion,
	interface::{
		catalog::{dictionary::Dictionary, flow::OperatorId, id::object::NamespaceId},
		change::{Change, Diff},
	},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner};
use reifydb_testing::flow::rows::{layout_of, row_values, rows_of};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::common::NoDictionaries;

fn filter(layout: &RowLayout, condition: &str) -> FilterOperator {
	FilterOperator::new(
		Some(layout.clone()),
		OperatorId(1),
		parse_expression(condition).unwrap(),
		Routines::empty(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		Arc::new(FlowContext::default()),
	)
	.unwrap()
}

fn insert(rows: Vec<Row>) -> Change {
	Change::from_flow(
		OperatorId(0),
		CommitVersion(1).into(),
		vec![Diff::insert(rows)],
		DateTime::from_epoch_millis(0).unwrap(),
	)
}

fn inserted(layout: &RowLayout, change: &Change, column: &str) -> Vec<String> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => row_values(layout, post, column).iter().map(Value::to_string).collect::<Vec<_>>(),
			_ => panic!("a filter over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_filter_drops_none_and_false_and_rejects_a_non_boolean() {
	// None and false must drop a row, and between must answer per row over a nullable column.
	let layout = layout_of(&[("a", TypeSpec::optional(ValueType::Int32))]);
	let rows = rows_of(
		&layout,
		vec![
			vec![("a", Value::Int32(1))],
			vec![(
				"a",
				Value::None {
					inner: ValueType::Int32,
				},
			)],
			vec![("a", Value::Int32(5))],
		],
	);

	let out = filter(&layout, "a between 2 and 10").apply(&mut NoDictionaries, insert(rows.clone())).unwrap();
	assert_eq!(inserted(&layout, &out, "a"), vec!["5"]);

	let error = filter(&layout, "a").apply(&mut NoDictionaries, insert(rows)).unwrap_err();
	assert_eq!(error.code, "INTERNAL_ERROR");
}

#[test]
fn a_type_mismatch_builds_the_filter_and_fails_every_apply_even_on_all_none() {
	// The error must come back on every apply, otherwise a later batch passes rows through a broken filter.
	let layout = layout_of(&[("a", TypeSpec::optional(ValueType::Int32))]);
	let mut operator = filter(&layout, "a > 'x'");
	let none = || {
		vec![(
			"a",
			Value::None {
				inner: ValueType::Int32,
			},
		)]
	};
	let rows = rows_of(&layout, vec![none(), none()]);

	let first = operator.apply(&mut NoDictionaries, insert(rows.clone())).unwrap_err();
	let second = operator.apply(&mut NoDictionaries, insert(rows)).unwrap_err();

	assert_eq!(first, second);
	assert!(first.code.starts_with("OPERATOR_02"), "{}", first.code);
}

#[test]
fn an_empty_change_passes_a_broken_filter_without_an_error() {
	// A change without rows must never lower, otherwise an empty batch fails a flow that passes today.
	let layout = layout_of(&[("a", TypeSpec::bare(ValueType::Int32))]);
	let mut operator = filter(&layout, "a > 'x'");
	let rows = rows_of(&layout, Vec::new());

	let out = operator.apply(&mut NoDictionaries, insert(rows)).unwrap();

	assert!(out.diffs.is_empty());
}

#[test]
fn a_later_batch_with_moved_columns_reads_the_right_column() {
	// A moved column must be read by name, never by position, otherwise the wrong row passes.
	let first_layout =
		layout_of(&[("a", TypeSpec::bare(ValueType::Int32)), ("b", TypeSpec::bare(ValueType::Int32))]);
	let mut operator = filter(&first_layout, "a > 1");
	let first = rows_of(&first_layout, vec![vec![("a", Value::Int32(2)), ("b", Value::Int32(0))]]);
	let moved_layout =
		layout_of(&[("b", TypeSpec::bare(ValueType::Int32)), ("a", TypeSpec::bare(ValueType::Int32))]);
	let mut moved_operator = filter(&moved_layout, "a > 1");
	let moved = rows_of(
		&moved_layout,
		vec![
			vec![("b", Value::Int32(0)), ("a", Value::Int32(5))],
			vec![("b", Value::Int32(5)), ("a", Value::Int32(0))],
		],
	);

	assert_eq!(
		inserted(&first_layout, &operator.apply(&mut NoDictionaries, insert(first)).unwrap(), "a"),
		vec!["2"]
	);
	assert_eq!(
		inserted(&moved_layout, &moved_operator.apply(&mut NoDictionaries, insert(moved)).unwrap(), "a"),
		vec!["5"]
	);
}

struct Symbols(HashMap<u32, Value>);

impl Resolve for Symbols {
	fn dictionary(&mut self, _id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		Ok(Some(symbols()))
	}

	fn resolve(
		&mut self,
		_dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		Ok(ids.iter().map(|id| self.0.get(&(id.to_u128() as u32)).cloned()).collect())
	}
}

impl Find for Symbols {
	fn find(
		&mut self,
		_dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		Ok(values
			.iter()
			.map(|value| {
				self.0.iter()
					.find(|(_, entry)| *entry == value)
					.map(|(id, _)| DictionaryEntryId::U32(*id))
			})
			.collect())
	}
}

struct Counted {
	symbols: Symbols,
	resolves: usize,
}

impl Resolve for Counted {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		self.symbols.dictionary(id)
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		self.resolves += 1;
		self.symbols.resolve(dictionary, ids)
	}
}

impl Find for Counted {
	fn find(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		self.symbols.find(dictionary, values)
	}
}

fn symbols() -> Dictionary {
	Dictionary {
		id: DictionaryId(7),
		namespace: NamespaceId(1),
		name: "symbols".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint32,
	}
}

fn symbol_layout() -> RowLayout {
	RowLayout::overlay([(
		"sym".to_string(),
		FieldType {
			value_type: ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
			optional: true,
			bytes_max: None,
			dictionary_id: Some(DictionaryId(7)),
			sumtype: None,
			none_only: false,
		},
	)])
	.unwrap()
}

fn symbol(id: u32) -> Value {
	Value::dictionary_id(DictionaryEntryId::U32(id), TypeSpec::optional(ValueType::Utf8))
}

fn symbol_rows(layout: &RowLayout, values: Vec<Value>) -> Vec<Row> {
	rows_of(layout, values.into_iter().map(|value| vec![("sym", value)]).collect())
}

fn passed(layout: &RowLayout, change: &Change) -> Vec<Value> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => row_values(layout, post, "sym"),
			_ => panic!("a filter over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn an_equal_against_a_literal_the_dictionary_lacks_passes_no_row() {
	// An absent literal must never match a stored id or a none cell, otherwise a row passes on an id no entry owns.
	let layout = symbol_layout();
	let mut dictionary = Symbols(HashMap::from([(1, Value::Utf8("AAPL".to_string()))]));
	let rows = symbol_rows(
		&layout,
		vec![symbol(1), Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))],
	);

	let out = filter(&layout, "sym == 'ZZZ'").apply(&mut dictionary, insert(rows)).unwrap();

	assert_eq!(passed(&layout, &out), Vec::<Value>::new());
}

#[test]
fn a_not_equal_against_a_literal_the_dictionary_lacks_passes_only_the_present_row() {
	// A none cell must stay none under an absent literal and drop, while a present entry must pass.
	let layout = symbol_layout();
	let mut dictionary = Symbols(HashMap::from([(1, Value::Utf8("AAPL".to_string()))]));
	let rows = symbol_rows(
		&layout,
		vec![symbol(1), Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))],
	);

	let out = filter(&layout, "sym != 'ZZZ'").apply(&mut dictionary, insert(rows)).unwrap();

	assert_eq!(passed(&layout, &out), vec![symbol(1)]);
}

#[test]
fn a_not_in_over_only_absent_literals_passes_only_the_present_row() {
	// A none cell must stay none under a not in over absent literals and drop, while a present entry must pass.
	let layout = symbol_layout();
	let mut dictionary = Symbols(HashMap::from([(1, Value::Utf8("AAPL".to_string()))]));
	let rows = symbol_rows(
		&layout,
		vec![symbol(1), Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))],
	);

	let out = filter(&layout, "sym not in ['ZZZ']").apply(&mut dictionary, insert(rows)).unwrap();

	assert_eq!(passed(&layout, &out), vec![symbol(1)]);
}

#[test]
fn a_literal_interned_between_batches_matches_in_the_later_batch() {
	// A binding cached while the literal was absent must never answer for the batch where it exists.
	let layout = symbol_layout();
	let mut operator = filter(&layout, "sym == 'MSFT'");
	let mut dictionary = Counted {
		symbols: Symbols(HashMap::from([(1, Value::Utf8("AAPL".to_string()))])),
		resolves: 0,
	};

	let first_rows = symbol_rows(
		&layout,
		vec![symbol(1), Value::none_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))],
	);
	let first = operator.apply(&mut dictionary, insert(first_rows)).unwrap();
	dictionary.symbols.0.insert(2, Value::Utf8("MSFT".to_string()));
	let before = dictionary.resolves;
	let second_rows = symbol_rows(&layout, vec![symbol(1), symbol(2)]);
	let second = operator.apply(&mut dictionary, insert(second_rows)).unwrap();

	assert_eq!(passed(&layout, &first), Vec::<Value>::new());
	assert_eq!(passed(&layout, &second), vec![symbol(2)]);
	assert_eq!(dictionary.resolves - before, 0, "a bound compare must not decode rows");
}
