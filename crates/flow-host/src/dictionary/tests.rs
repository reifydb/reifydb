// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::change::{Change, Diff},
};
use reifydb_sdk::flow::port::{DiffDictionaries, PortColumn};
use reifydb_testing::sdk::builders::{TestChangeBuilder, operator_values_layout};
use reifydb_value::{
	error::ValueError,
	value::{Value, constraint::TypeConstraint, dictionary::DictionaryEntryId, value_type::ValueType},
};

use super::diff_dictionaries;
use crate::tests::{Fixture, MINTS, OPERATOR, at, emitted, layout, mint_cell, mint_id_type};

fn mint_layout() -> RowLayout {
	layout(&[("total", ValueType::Int64, false, None), ("mint", mint_id_type(), true, Some(MINTS))])
}

fn row(cell: Value) -> Row {
	emitted([Value::Int64(1), cell], 1)
}

fn change(diffs: Vec<Diff>) -> Change {
	Change::from_flow(OPERATOR, ChangeVersion::from(CommitVersion(1)), diffs, at(0))
}

fn resolve(
	input: &[PortColumn],
	layout: &RowLayout,
	diffs: impl FnOnce(&[DictionaryEntryId]) -> Vec<Diff>,
) -> (Vec<DictionaryEntryId>, Result<Vec<DiffDictionaries>, ValueError>) {
	let mut fixture = Fixture::new();
	let ids = fixture.dictionary(&[Value::utf8("usdc"), Value::utf8("sol")]);
	let change = change(diffs(&ids));
	let resolved = diff_dictionaries(&mut fixture.host(), input, layout, &change);
	(ids, resolved)
}

#[test]
fn each_side_of_each_diff_carries_the_values_of_its_own_ids() {
	// A swapped side or a lost diff gives the guest no value for an id it holds; a none cell has no id to resolve.
	let none = || row(Value::none_of(mint_id_type()));
	let (ids, resolved) = resolve(&[], &mint_layout(), |ids| {
		vec![
			Diff::update(vec![row(mint_cell(ids[0])), none()], vec![row(mint_cell(ids[1])), none()]),
			Diff::remove(vec![row(mint_cell(ids[1]))]),
		]
	});
	let usdc = HashMap::from([(1, HashMap::from([(ids[0], Value::utf8("usdc"))]))]);
	let sol = HashMap::from([(1, HashMap::from([(ids[1], Value::utf8("sol"))]))]);
	assert_eq!(
		resolved.unwrap(),
		vec![
			DiffDictionaries {
				pre: usdc,
				post: sol.clone(),
			},
			DiffDictionaries {
				pre: sol,
				post: HashMap::new(),
			},
		]
	);
}

#[test]
fn a_column_the_guest_reads_as_ids_is_not_resolved() {
	// Resolving it anyway costs a store read per batch for values nobody looks at.
	let reads_ids = PortColumn {
		name: "mint".to_string(),
		type_constraint: TypeConstraint::optional_of(mint_id_type()),
		description: String::new(),
		dictionary_of: None,
	};
	let (_, resolved) =
		resolve(&[reads_ids], &mint_layout(), |ids| vec![Diff::insert(vec![row(mint_cell(ids[0]))])]);
	assert_eq!(resolved.unwrap()[0].post, HashMap::new());
}

#[test]
fn an_id_the_dictionary_does_not_hold_has_no_entry() {
	// A made-up value would be stored as if it were real; the guest view turns a missing entry into an error.
	let (_, resolved) = resolve(&[], &mint_layout(), |_| {
		vec![Diff::insert(vec![row(mint_cell(DictionaryEntryId::U32(9_999)))])]
	});
	assert_eq!(resolved.unwrap()[0].post, HashMap::from([(1, HashMap::new())]));
}

#[test]
fn ids_inside_stored_base_rows_are_resolved_through_the_column_slot() {
	// Table rows keep their cells in the base bytes, not in the overlay the bare rows use.
	let mut fixture = Fixture::new();
	let ids = fixture.dictionary(&[Value::utf8("usdc")]);
	let values = vec![Value::Int64(1), mint_cell(ids[0])];
	let change = TestChangeBuilder::new().insert_row(1u64, values).build();
	let stored = operator_values_layout([ValueType::Int64, mint_id_type()]).unwrap();
	let mut columns = stored.columns().to_vec();
	columns[1].field_type.dictionary_id = Some(MINTS);
	assert!(matches!(columns[1].slot, RowSlot::Base { .. }), "precondition: the column lives in the base");

	let resolved = diff_dictionaries(&mut fixture.host(), &[], &RowLayout::new(columns), &change).unwrap();
	assert_eq!(resolved[0].post[&1][&ids[0]], Value::utf8("usdc"));
}

#[test]
fn a_row_that_does_not_hold_the_id_column_is_an_error_and_never_a_panic() {
	let short = emitted([], 1).overlay()[..1].to_vec();
	let (_, missing) =
		resolve(&[], &mint_layout(), |_| vec![Diff::insert(vec![Row::new(Vec::new().into(), short.into())])]);
	assert!(missing.unwrap_err().to_string().contains("carries no cell for column mint"));

	let (_, wrong) = resolve(&[], &mint_layout(), |_| vec![Diff::insert(vec![row(Value::utf8("usdc"))])]);
	assert!(wrong.unwrap_err().to_string().contains("cannot read column mint"));
}
