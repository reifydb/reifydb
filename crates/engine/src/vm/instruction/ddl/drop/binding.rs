// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::drop::DropBindingNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn drop_binding(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropBindingNode,
) -> Result<RecordBatch, ValueError> {
	let binding = services.catalog.find_binding_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.name.text(),
	)?;

	let Some(binding) = binding else {
		if plan.if_exists {
			return single_row([
				("namespace", Value::Utf8(plan.namespace.name().to_string())),
				("binding", Value::Utf8(plan.name.text().to_string())),
				("dropped", Value::Boolean(false)),
			]);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Binding,
			namespace: plan.namespace.name().to_string(),
			name: plan.name.text().to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	};

	services.catalog.drop_binding(txn, binding.id)?;

	single_row([
		("namespace", Value::Utf8(plan.namespace.name().to_string())),
		("binding", Value::Utf8(plan.name.text().to_string())),
		("dropped", Value::Boolean(true)),
	])
}
