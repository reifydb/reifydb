// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::relationship::RelationshipToCreate;
use reifydb_model::interface::catalog::relationship::RelationshipJunction as CoreRelationshipJunction;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateRelationshipNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_relationship(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateRelationshipNode,
) -> Result<Variable, ValueError> {
	let rel = services.catalog.create_relationship(
		txn,
		RelationshipToCreate {
			name: plan.name.clone(),
			namespace: plan.namespace,
			source: plan.source,
			source_column: plan.source_column,
			target: plan.target,
			target_column: plan.target_column,
			junction: plan.junction.map(|j| CoreRelationshipJunction {
				object: j.object,
				source_column: j.source_column,
				target_column: j.target_column,
			}),
			cardinality: plan.cardinality,
		},
	)?;

	result_rows(
		&["id", "namespace_id", "name", "cardinality", "created"],
		vec![vec![
			Value::Uint64(rel.id.0),
			Value::Uint64(rel.namespace.0),
			Value::Utf8(rel.name),
			Value::Utf8(rel.cardinality.as_str().to_string()),
			Value::Bool(true),
		]],
	)
}
