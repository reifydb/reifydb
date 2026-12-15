// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	constraint::TypeConstraint,
	sumtype::SumTypeId,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::reject_unsupported_partition_columns;

fn check(column: ValueType, partition_by: &[&str]) -> Result<(), String> {
	check_constraint(TypeConstraint::of(column), partition_by)
}

fn check_constraint(constraint: TypeConstraint, partition_by: &[&str]) -> Result<(), String> {
	let partition_by: Vec<String> = partition_by.iter().map(|name| name.to_string()).collect();
	reject_unsupported_partition_columns([("c", &constraint)].into_iter(), &partition_by)
		.map_err(|err| err.diagnostic().code)
}

fn refused() -> Result<(), String> {
	Err("PART_005".to_string())
}

#[test]
fn every_unsupported_top_level_type_is_refused() {
	// A type missing from the refused set would reach the key encoder, which must never see it.
	for ty in [ValueType::digest(ValueType::Int32, 10_000), ValueType::Any, ValueType::enum_named("test::Status")] {
		assert_eq!(check(ty, &["c"]), refused(), "{ty}");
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
