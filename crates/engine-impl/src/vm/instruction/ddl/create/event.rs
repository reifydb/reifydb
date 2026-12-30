// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{catalog::sumtype::SumTypeToCreate, error::kind::CatalogObjectKind};
use reifydb_model::interface::catalog::sumtype::SumTypeKind;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateEventNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use super::sumtype::number_variants;
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_event(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateEventNode,
) -> Result<Variable, ValueError> {
	let variants = number_variants(CatalogObjectKind::Event, &plan.name, &plan.variants)?;

	let result = services.catalog.create_sumtype(
		txn,
		SumTypeToCreate {
			name: plan.name.clone(),
			namespace: plan.namespace.id(),
			variants,
			kind: SumTypeKind::Event,
		},
	)?;

	result_rows(
		&["id", "namespace", "event", "created"],
		vec![vec![
			Value::Uint64(result.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
