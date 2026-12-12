// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		identity::IdentityKind,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::vm::instruction::result::result_rows;

pub(crate) fn populate_symbols(symbols: &mut SymbolTable, params: &Params) -> Result<(), ValueError> {
	match params {
		Params::Ordinal(values) => {
			for (index, value) in values.iter().enumerate() {
				let param_name = (index + 1).to_string();
				symbols.set(param_name, Variable::scalar(value.clone()), false)?;
			}
		}
		Params::Named(map) => {
			for (name, value) in map.iter() {
				symbols.set(name.clone(), Variable::scalar(value.clone()), false)?;
			}
		}
		Params::None => {}
	}
	Ok(())
}

pub(crate) fn populate_identity(
	symbols: &mut SymbolTable,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
) -> Result<(), ValueError> {
	let identity = tx.identity();
	let attributes = catalog.list_identity_attributes(tx)?;
	if let Some(kind) = identity.sentinel_kind() {
		let name = match kind {
			IdentityKind::Root | IdentityKind::System => Value::Utf8(kind.as_str().to_string()),
			_ => Value::none_of(ValueType::Utf8),
		};
		let mut fields = vec![
			("id".to_string(), Value::IdentityId(identity)),
			("name".to_string(), name),
			("roles".to_string(), Value::list(vec![], TypeSpec::bare(ValueType::Utf8))),
			("kind".to_string(), Value::Utf8(kind.as_str().to_string())),
		];
		for attribute in &attributes {
			fields.push((attribute.name.clone(), Value::none_of(attribute.value_type.clone())));
		}
		symbols.set("identity".to_string(), identity_rows(fields)?, false)?;
		return Ok(());
	}
	if let Some(user) = catalog.find_identity(tx, identity)? {
		let roles = catalog.find_role_names_for_identity(tx, identity)?;
		let role_values: Vec<Value> = roles.into_iter().map(Value::Utf8).collect();
		let values = catalog.find_identity_attribute_values(tx, identity)?;
		let kind = user.resolved_kind();
		let mut fields = vec![
			("id".to_string(), Value::IdentityId(identity)),
			("name".to_string(), Value::Utf8(user.name)),
			("roles".to_string(), Value::list(role_values, TypeSpec::bare(ValueType::Utf8))),
			("kind".to_string(), Value::Utf8(kind.as_str().to_string())),
		];
		for attribute in &attributes {
			let value = values
				.iter()
				.find(|v| v.attribute == attribute.id)
				.map(|v| v.value.clone())
				.unwrap_or_else(|| Value::none_of(attribute.value_type.clone()));
			fields.push((attribute.name.clone(), value));
		}
		symbols.set("identity".to_string(), identity_rows(fields)?, false)?;
	}
	Ok(())
}

fn identity_rows(fields: Vec<(String, Value)>) -> Result<Variable, ValueError> {
	let (names, values): (Vec<String>, Vec<Value>) = fields.into_iter().unzip();
	let names: Vec<&str> = names.iter().map(String::as_str).collect();
	result_rows(&names, vec![values])
}
