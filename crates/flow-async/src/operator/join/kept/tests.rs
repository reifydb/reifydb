// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{
	row::JoinPick,
	sort::{SortDirection, SortKey},
};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_rql_expression::{
	Expression,
	constant::AccessObjectExpression,
	identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		dictionary::DictionaryId,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use super::kept_dictionary_columns;

const SYMS: DictionaryId = DictionaryId(1);
const OTHER: DictionaryId = DictionaryId(2);

fn side(columns: &[(&str, Option<DictionaryId>)]) -> RowLayout {
	RowLayout::overlay(columns.iter().map(|(name, dictionary)| {
		let value_type = match dictionary {
			Some(_) => ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
			None => ValueType::Utf8,
		};
		(
			name.to_string(),
			FieldType {
				value_type,
				optional: false,
				bytes_max: None,
				dictionary_id: *dictionary,
				sumtype: None,
				none_only: false,
			},
		)
	}))
	.unwrap()
}

fn kept(
	left: &[(&str, Option<DictionaryId>)],
	right: &[(&str, Option<DictionaryId>)],
	keys: (&str, &str),
	pick: Option<JoinPick>,
) -> (Vec<String>, Vec<String>) {
	let parse = |keys: &str| -> Vec<Expression> {
		keys.split(", ").flat_map(|key| parse_expression(key).unwrap()).collect()
	};
	let (left_keys, right_keys) = (parse(keys.0), parse(keys.1));
	let (l, r) =
		kept_dictionary_columns(&side(left), &side(right), &left_keys, &right_keys, pick.as_ref()).unwrap();
	let names = |kept: HashMap<String, DictionaryId>| {
		let mut names: Vec<String> = kept.into_keys().collect();
		names.sort();
		names
	};
	(names(l), names(r))
}

fn owned(names: &[&str]) -> Vec<String> {
	names.iter().map(|name| name.to_string()).collect()
}

#[test]
fn a_key_pair_of_one_dictionary_keeps_its_ids_and_payload_ids_always_stay() {
	let out = kept(
		&[("k", Some(SYMS)), ("p", Some(SYMS))],
		&[("k", Some(SYMS)), ("q", Some(OTHER))],
		("k", "k"),
		None,
	);
	assert_eq!(out, (owned(&["k", "p"]), owned(&["k", "q"])));
}

#[test]
fn a_qualified_key_pair_of_one_dictionary_keeps_its_ids() {
	let qualified = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Alias(Fragment::internal("bt")),
			name: Fragment::internal("mint"),
		},
	});
	let left_keys = parse_expression("mint").unwrap();
	let (l, r) = kept_dictionary_columns(
		&side(&[("mint", Some(SYMS))]),
		&side(&[("mint", Some(SYMS))]),
		&left_keys,
		&[qualified],
		None,
	)
	.unwrap();
	assert_eq!(
		(l.into_keys().collect::<Vec<_>>(), r.into_keys().collect::<Vec<_>>()),
		(owned(&["mint"]), owned(&["mint"]))
	);
}

#[test]
fn keys_that_cannot_hash_alike_are_decoded_on_both_sides() {
	let two_dictionaries = kept(&[("k", Some(SYMS))], &[("k", Some(OTHER))], ("k", "k"), None);
	assert_eq!(two_dictionaries, (owned(&[]), owned(&[])));
	let id_against_text = kept(&[("k", Some(SYMS)), ("p", Some(SYMS))], &[("k", None)], ("k", "k"), None);
	assert_eq!(id_against_text, (owned(&["p"]), owned(&[])));
}

#[test]
fn a_computed_key_decodes_every_id_column_of_its_side() {
	let out = kept(&[("k", Some(SYMS)), ("p", Some(SYMS))], &[("k", Some(SYMS))], ("k == p", "k"), None);
	assert_eq!(out, (owned(&[]), owned(&[])));
}

#[test]
fn releasing_a_column_for_one_pair_releases_its_partner_in_every_other_pair() {
	let out = kept(&[("a", Some(SYMS))], &[("x", Some(SYMS)), ("y", None)], ("a, a", "x, y"), None);
	assert_eq!(out, (owned(&[]), owned(&[])));
}

#[test]
fn a_pick_column_is_decoded_so_the_pick_orders_by_text() {
	let pick = JoinPick {
		keys: vec![SortKey {
			column: Fragment::internal("p"),
			direction: SortDirection::Desc,
		}],
	};
	let out = kept(&[("k", Some(SYMS))], &[("k", Some(SYMS)), ("p", Some(SYMS))], ("k", "k"), Some(pick));
	assert_eq!(out, (owned(&["k"]), owned(&["k"])));
}
