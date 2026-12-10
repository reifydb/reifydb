// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

#[derive(Debug, Clone)]
pub struct OperatorColumn {
	pub name: &'static str,
	pub type_constraint: TypeConstraint,
	pub description: &'static str,
	pub dictionary_of: Option<&'static str>,
	pub optional: bool,
}

pub(crate) fn declared_constraint(column: &OperatorColumn) -> TypeConstraint {
	let declared = column.type_constraint.get_type();
	if !column.optional || declared.is_option() {
		return column.type_constraint.clone();
	}
	let declared = ValueType::Option(Box::new(declared));
	match column.type_constraint.constraint() {
		Some(constraint) => TypeConstraint::with_constraint(declared, constraint.clone()),
		None => TypeConstraint::unconstrained(declared),
	}
}

pub(crate) fn reads_entry_ids(columns: &[OperatorColumn], name: &str) -> bool {
	columns.iter().any(|column| column.name == name && column.type_constraint.get_type() == ValueType::DictionaryId)
}
