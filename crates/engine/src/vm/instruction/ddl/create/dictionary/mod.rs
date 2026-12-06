// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::catalog::dictionary::DictionaryToCreate;
use reifydb_core::{interface::catalog::change::CatalogTrackDictionaryChangeOperations, value::batch::single_row};
use reifydb_rql::nodes::create::CreateDictionaryNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn create_dictionary(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateDictionaryNode,
) -> Result<RecordBatch, ValueError> {
	if let Some(existing) = services.catalog.find_dictionary_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.dictionary.text(),
	)? && plan.if_not_exists
	{
		return single_row([
			("id", Value::Uint64(existing.id.0)),
			("namespace", Value::Utf8(plan.namespace.name().to_string())),
			("dictionary", Value::Utf8(plan.dictionary.text().to_string())),
			("created", Value::Boolean(false)),
		]);
	}

	let result = services.catalog.create_dictionary(
		txn,
		DictionaryToCreate {
			name: plan.dictionary.clone(),
			namespace: plan.namespace.id(),
			value_type: plan.value_type,
			id_type: plan.id_type,
		},
	)?;
	let id = result.id;
	txn.track_dictionary_created(result)?;

	single_row([
		("id", Value::Uint64(id.0)),
		("namespace", Value::Utf8(plan.namespace.name().to_string())),
		("dictionary", Value::Utf8(plan.dictionary.text().to_string())),
		("created", Value::Boolean(true)),
	])
}

#[cfg(test)]
pub mod tests;
