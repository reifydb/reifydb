// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::drop::DropDictionaryNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::find_column_dependents;
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_dictionary(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropDictionaryNode,
) -> Result<Variable, ValueError> {
	let Some(dictionary_id) = plan.dictionary_id else {
		return result_rows(
			&["namespace", "dictionary", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.dictionary_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_dictionary(&mut Transaction::Admin(txn), dictionary_id)?;

	let columns = services.catalog.list_columns_all(&mut Transaction::Admin(txn))?;
	let dependents = find_column_dependents(&services.catalog, txn, &columns, |info| {
		(info.column.dictionary_id == Some(dictionary_id)).then(String::new)
	})?;
	if !dependents.is_empty() {
		let dependents_str = dependents.join(", ");
		return Err(CatalogError::InUse {
			kind: CatalogObjectKind::Dictionary,
			namespace: plan.namespace_name.text().to_string(),
			name: Some(plan.dictionary_name.text().to_string()),
			dependents: dependents_str,
			fragment: plan.dictionary_name.clone(),
		}
		.into());
	}

	services.catalog.drop_dictionary(txn, def)?;

	result_rows(
		&["namespace", "dictionary", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.dictionary_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
