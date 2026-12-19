// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::sumtype::SumTypeToCreate;
use reifydb_core::interface::catalog::sumtype::{Field, SumTypeKind, Variant};
use reifydb_rql_compiler::nodes::create::CreateEventNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_event(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateEventNode,
) -> Result<Variable, ValueError> {
	let mut variants = Vec::with_capacity(plan.variants.len());
	for (tag, variant) in plan.variants.iter().enumerate() {
		let mut fields = Vec::with_capacity(variant.columns.len());
		for col in &variant.columns {
			fields.push(Field {
				name: col.name.to_lowercase(),
				field_type: col.column_type.clone(),
			});
		}
		variants.push(Variant {
			tag: tag as u8,
			name: variant.name.to_lowercase(),
			fields,
		});
	}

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
