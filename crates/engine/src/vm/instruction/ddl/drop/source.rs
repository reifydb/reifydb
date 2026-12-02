// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::drop::DropSourceNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn drop_source(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropSourceNode,
) -> Result<RecordBatch, ValueError> {
	let source = services.catalog.find_source_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.name.text(),
	)?;

	let Some(source) = source else {
		if plan.if_exists {
			return single_row([
				("namespace", Value::Utf8(plan.namespace.name().to_string())),
				("source", Value::Utf8(plan.name.text().to_string())),
				("dropped", Value::Boolean(false)),
			]);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Source,
			namespace: plan.namespace.name().to_string(),
			name: plan.name.text().to_string(),
			fragment: plan.name.clone(),
		}
		.into());
	};

	services.catalog.drop_source(txn, source)?;

	single_row([
		("namespace", Value::Utf8(plan.namespace.name().to_string())),
		("source", Value::Utf8(plan.name.text().to_string())),
		("dropped", Value::Boolean(true)),
	])
}
