// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::partition::PartitionColumn;
use reifydb_rql_syntax::ast::ast::create_object::{AstPartitionColumn, AstPartitionForm};
use reifydb_value::value::{
	constraint::TypeConstraint,
	dictionary::DictionaryId,
	sumtype::SumTypeId,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::{catalog_partition_by, reject_unsupported_partition_columns, reject_value_mode_on_queue};

const MINTS: DictionaryId = DictionaryId(7);

fn check(column: ValueType, partition_by: &[&str]) -> Result<(), String> {
	check_constraint(TypeConstraint::of(column), partition_by)
}

fn check_constraint(constraint: TypeConstraint, partition_by: &[&str]) -> Result<(), String> {
	let partition_by: Vec<AstPartitionColumn> = partition_by.iter().map(|name| bare(name)).collect();
	reject_unsupported_partition_columns([("c", &constraint, false)].into_iter(), &partition_by)
		.map_err(|err| err.diagnostic().code)
}

fn refused() -> Result<(), String> {
	Err("PART_005".to_string())
}

#[test]
fn every_unsupported_top_level_type_is_refused() {
	// A type missing from the refused set would reach the key encoder, which must never see it.
	for ty in [ValueType::digest(ValueType::Int32, 10_000), ValueType::Any, ValueType::enum_named("test::Status")] {
		assert_eq!(check(ty.clone(), &["c"]), refused(), "{ty}");
	}
}

#[test]
fn a_record_of_supported_types_is_refused() {
	// A record must never reach the key encoder: its field names can begin with the container end byte.
	let record = ValueType::record(vec![("a".to_string(), TypeSpec::bare(ValueType::Utf8))]);
	assert_eq!(check(record, &["c"]), refused());
}

#[test]
fn a_record_inside_a_list_inside_a_tuple_is_refused() {
	// The walk must recurse, otherwise a record two levels down is never seen.
	let record = ValueType::record(vec![("a".to_string(), TypeSpec::bare(ValueType::Int32))]);
	let tuple = ValueType::tuple(vec![TypeSpec::bare(ValueType::list_of(record))]);
	assert_eq!(check(tuple, &["c"]), refused());
}

#[test]
fn a_tuple_holding_an_any_element_is_refused() {
	// Without the walk into elements the any inside must fail only at insert time.
	let tuple = ValueType::tuple(vec![TypeSpec::bare(ValueType::Int32), TypeSpec::bare(ValueType::Any)]);
	assert_eq!(check(tuple, &["c"]), refused());
}

#[test]
fn a_list_inside_a_tuple_holding_a_digest_is_refused() {
	// The walk must recurse, otherwise a refused type two levels down is never seen.
	let list = ValueType::list_of(ValueType::digest(ValueType::Float64, 10_000));
	let tuple = ValueType::tuple(vec![TypeSpec::bare(list)]);
	assert_eq!(check(tuple, &["c"]), refused());
}

#[test]
fn a_tuple_of_supported_types_is_allowed() {
	// The walk must refuse only the unsupported leaves and records, never lists and tuples as such.
	let tuple = ValueType::tuple(vec![
		TypeSpec::bare(ValueType::Utf8),
		TypeSpec::bare(ValueType::list_of(ValueType::Int64)),
	]);
	assert_eq!(check(tuple, &["c"]), Ok(()));
}

#[test]
fn an_unsupported_column_that_is_not_a_partition_column_is_allowed() {
	// The check must look at partition columns only, otherwise every partitioned object loses any and enum columns.
	assert_eq!(check(ValueType::Any, &["other"]), Ok(()));
	assert_eq!(check(ValueType::enum_named("test::Status"), &[]), Ok(()));
}

#[test]
fn a_column_declared_with_an_enum_is_refused() {
	// An enum column is stored as a tag under another name, so partitioning by it must fail at create, never at
	// insert.
	assert_eq!(check_constraint(TypeConstraint::sumtype(SumTypeId(7)), &["c"]), refused());
	assert_eq!(check_constraint(TypeConstraint::sumtype(SumTypeId(7)), &["other"]), Ok(()));
}

fn declared(name: &str, form: AstPartitionForm) -> AstPartitionColumn {
	AstPartitionColumn {
		name: name.to_string(),
		form,
	}
}

fn bare(name: &str) -> AstPartitionColumn {
	declared(name, AstPartitionForm::Bare)
}

fn by_id(name: &str) -> AstPartitionColumn {
	declared(name, AstPartitionForm::Id)
}

fn by_value(name: &str) -> AstPartitionColumn {
	declared(name, AstPartitionForm::Value)
}

fn check_marked(constraint: TypeConstraint, dictionary: bool, declared: AstPartitionColumn) -> Result<(), String> {
	reject_unsupported_partition_columns([("c", &constraint, dictionary)].into_iter(), &[declared])
		.map_err(|err| err.diagnostic().code)
}

fn refusal(constraint: TypeConstraint, dictionary: bool, declared: AstPartitionColumn) -> (String, String) {
	let err = reject_unsupported_partition_columns([("c", &constraint, dictionary)].into_iter(), &[declared])
		.expect_err("the partition column must be refused");
	let diagnostic = err.diagnostic();
	(diagnostic.code, diagnostic.message)
}

fn dictionary_of(decoded: ValueType) -> TypeConstraint {
	TypeConstraint::dictionary(MINTS, ValueType::Uint32, TypeSpec::bare(decoded))
}

#[test]
fn a_dictionary_form_on_a_plain_column_is_refused() {
	// both forms need a dictionary, otherwise `dictionary::value` has nothing to decode and `dictionary::id` no id.
	for ty in [ValueType::Utf8, ValueType::Int32, ValueType::Date] {
		for (declared, form) in [(by_value("c"), "value"), (by_id("c"), "id")] {
			let (code, message) = refusal(TypeConstraint::of(ty.clone()), false, declared);
			assert_eq!(code, "PART_008", "{ty} {form}");
			assert_eq!(
				message,
				format!("cannot key partition column `c` by {form}: it is not a dictionary column"),
				"{ty}"
			);
		}
	}
}

#[test]
fn a_bare_dictionary_column_is_refused_and_names_both_forms() {
	// a bare name must never pick a key on its own, the owner chose that every dictionary column says which.
	for constraint in [TypeConstraint::of(ValueType::Utf8), dictionary_of(ValueType::Utf8)] {
		assert_eq!(
			refusal(constraint, true, bare("c")),
			(
				"PART_010".to_string(),
				"cannot partition by dictionary column `c` without a key form: write dictionary::id(c) or dictionary::value(c)"
					.to_string()
			)
		);
	}
}

#[test]
fn a_bare_plain_column_is_still_allowed() {
	// the bare refusal must fire on dictionary columns only, otherwise every plain partition breaks.
	assert_eq!(check_marked(TypeConstraint::of(ValueType::Utf8), false, bare("c")), Ok(()));
}

#[test]
fn both_dictionary_forms_on_a_dictionary_column_are_allowed() {
	// both ways a dictionary column is declared must pass, otherwise a form works on tables and not on views.
	for declared in [by_value("c"), by_id("c")] {
		assert_eq!(check_marked(TypeConstraint::of(ValueType::Utf8), true, declared.clone()), Ok(()));
		assert_eq!(check_marked(dictionary_of(ValueType::Utf8), true, declared), Ok(()));
	}
}

#[test]
fn a_value_form_checks_the_decoded_type_and_an_id_form_the_id_type() {
	// the decoded value is what a value key encodes, so a refused type must never hide behind its id.
	let digest = dictionary_of(ValueType::digest(ValueType::Int32, 10_000));
	assert_eq!(check_marked(digest.clone(), true, by_value("c")), refused());
	assert_eq!(check_marked(dictionary_of(ValueType::Any), true, by_value("c")), refused());
	assert_eq!(check_marked(digest, true, by_id("c")), Ok(()));
}

#[test]
fn a_dictionary_form_on_a_column_outside_the_partition_is_not_looked_at() {
	// the check walks partition columns only, otherwise a plain column next to a dictionary one is refused.
	let plain = TypeConstraint::of(ValueType::Utf8);
	let refused = reject_unsupported_partition_columns(
		[("mint", &plain, true), ("other", &plain, false), ("pool", &plain, true)].into_iter(),
		&[by_value("mint"), by_id("pool")],
	);
	assert!(refused.is_ok());
}

#[test]
fn a_value_form_on_a_queue_partition_is_refused_and_an_id_form_is_not() {
	// a queue places an item from its stored row alone, so a value key must never reach it.
	let refused = reject_value_mode_on_queue(&[bare("kind"), by_value("mint")])
		.map_err(|err| err.diagnostic())
		.map_err(|diagnostic| (diagnostic.code, diagnostic.message));

	assert_eq!(
		refused,
		Err((
			"PART_009".to_string(),
			"cannot key partition column `mint` by value: a queue keys its partitions by the stored value"
				.to_string()
		))
	);
	assert!(reject_value_mode_on_queue(&[bare("kind"), by_id("mint")]).is_ok());
}

#[test]
fn the_catalog_keeps_two_modes_and_never_the_bare_form() {
	// bare and id must both store the entry id, otherwise a plain column and an id column key differently.
	assert_eq!(
		catalog_partition_by(&[bare("day"), by_id("pool"), by_value("mint")]),
		vec![PartitionColumn::stored("day"), PartitionColumn::stored("pool"), PartitionColumn::value("mint")]
	);
}
