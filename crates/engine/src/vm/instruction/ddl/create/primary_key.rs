// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::primary_key::PrimaryKeyToCreate;
use reifydb_core::{
	error::diagnostic::{
		catalog::{primary_key_invalid_type, table_not_found},
		query::column_not_found,
	},
	interface::catalog::object::ObjectId,
};
use reifydb_rql_compiler::nodes::create::CreatePrimaryKeyNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	return_error,
	value::{Value, constraint::Constraint, value_type::ValueType},
};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_primary_key(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreatePrimaryKeyNode,
) -> Result<Variable, ValueError> {
	let namespace_id = plan.namespace.def().id();
	let table_name = plan.table.text();

	let Some(table) =
		services.catalog.find_table_by_name(&mut Transaction::Admin(txn), namespace_id, table_name)?
	else {
		return_error!(table_not_found(plan.table.clone(), plan.namespace.name(), table_name));
	};

	let table_columns = services.catalog.list_columns(&mut Transaction::Admin(txn), table.id)?;

	let mut column_ids = Vec::new();
	for pk_column in &plan.columns {
		let column_name = pk_column.column.text();

		let tag_name = format!("{column_name}_tag");
		let Some(column) = table_columns.iter().find(|col| col.name == column_name).or_else(|| {
			table_columns.iter().find(|col| {
				col.name == tag_name
					&& matches!(col.constraint.constraint(), Some(Constraint::SumType(_)))
			})
		}) else {
			return_error!(column_not_found(pk_column.column.clone()));
		};

		if let Some(Constraint::SumType(id)) = column.constraint.constraint() {
			let sumtype = services.catalog.get_sumtype(&mut Transaction::Admin(txn), *id)?;
			let namespace =
				services.catalog.get_namespace(&mut Transaction::Admin(txn), sumtype.namespace)?;
			let ty = ValueType::enum_named(format!("{}::{}", namespace.name(), sumtype.name));
			return_error!(primary_key_invalid_type(pk_column.column.clone(), column_name, ty));
		}

		let ty = column.constraint.get_type();
		if column.dictionary_id.is_some()
			|| column.constraint.is_optional()
			|| matches!(
				ty,
				ValueType::Decimal { .. }
					| ValueType::Utf8 | ValueType::Blob | ValueType::Any
					| ValueType::List(_) | ValueType::Record(_)
					| ValueType::Tuple(_) | ValueType::Digest { .. }
			) {
			return_error!(primary_key_invalid_type(pk_column.column.clone(), &column.name, ty));
		}

		column_ids.push(column.id);
	}

	services.catalog.create_primary_key(
		txn,
		PrimaryKeyToCreate {
			object: ObjectId::Table(table.id),
			column_ids,
		},
	)?;

	result_rows(
		&["operation", "namespace", "table"],
		vec![vec![
			Value::Utf8("CREATE PRIMARY KEY".to_string()),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(table.name),
		]],
	)
}
