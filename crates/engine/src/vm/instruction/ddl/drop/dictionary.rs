// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::kind::CatalogObjectKind;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropDictionaryNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::{Target, find_column_dependents, refuse_if_in_use};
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
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::Dictionary,
			namespace: plan.namespace_name.text(),
			name: Some(&plan.dictionary_name),
			fragment: &plan.dictionary_name,
		},
		dependents,
	)?;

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
