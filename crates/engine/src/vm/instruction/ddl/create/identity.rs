// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::LazyLock};

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::interface::{catalog::identity::IdentityAttribute, evaluate::TargetColumn};
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	stack::{SymbolTable, Variable},
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::nodes::security::{CreateIdentityNode, IdentityAttributeAssignment};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		identity::IdentityId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::vm::{exec::constant::evaluate_for_write, instruction::result::result_rows, services::Services};

pub(crate) fn create_identity(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateIdentityNode,
	params: &Params,
) -> Result<Variable, ValueError> {
	let name = plan.name.text();

	let resolved = resolve_attribute_assignments(services, txn, &plan.attributes, params)?;

	let identity = services.catalog.create_identity(
		txn,
		name,
		plan.kind,
		&services.runtime_context.clock,
		&services.runtime_context.rng,
	)?;

	for (attribute, value) in resolved {
		services.catalog.set_identity_attribute_value(txn, identity.id, &attribute, value)?;
	}

	build_created_result(name)
}

fn build_created_result(name: &str) -> Result<Variable, ValueError> {
	result_rows(&["identity", "created"], vec![vec![Value::Utf8(name.to_string()), Value::Bool(true)]])
}

pub(crate) fn resolve_attribute_assignments(
	services: &Services,
	txn: &mut AdminTransaction,
	assignments: &[IdentityAttributeAssignment],
	params: &Params,
) -> Result<Vec<(IdentityAttribute, Value)>, ValueError> {
	let mut resolver = AttributeResolver {
		services,
		params,
		seen: HashSet::new(),
		resolved: Vec::with_capacity(assignments.len()),
	};
	for assignment in assignments {
		resolver.resolve(txn, assignment)?;
	}
	Ok(resolver.resolved)
}

struct AttributeResolver<'a> {
	services: &'a Services,
	params: &'a Params,
	seen: HashSet<String>,
	resolved: Vec<(IdentityAttribute, Value)>,
}

impl AttributeResolver<'_> {
	fn resolve(
		&mut self,
		transaction: &mut AdminTransaction,
		assignment: &IdentityAttributeAssignment,
	) -> Result<(), ValueError> {
		self.refuse_repeated(assignment)?;
		let attribute = self.read_attribute(transaction, assignment)?;
		let context = transaction.context();
		let value = evaluate_attribute_value(
			self.services,
			&attribute,
			assignment,
			self.params,
			context.identity.current,
			&context.statement,
		)?;
		self.resolved.push((attribute, value));
		Ok(())
	}

	fn refuse_repeated(&mut self, assignment: &IdentityAttributeAssignment) -> Result<(), ValueError> {
		let key = assignment.name.text();
		if self.seen.insert(key.to_string()) {
			return Ok(());
		}
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::IdentityAttribute,
			namespace: "system".to_string(),
			name: key.to_string(),
			fragment: assignment.name.clone(),
		}
		.into())
	}

	fn read_attribute(
		&self,
		transaction: &mut AdminTransaction,
		assignment: &IdentityAttributeAssignment,
	) -> Result<IdentityAttribute, ValueError> {
		let key = assignment.name.text();
		let found = self
			.services
			.catalog
			.find_identity_attribute_by_name(&mut Transaction::Admin(transaction), key)?;
		let Some(attribute) = found else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::IdentityAttribute,
				namespace: "system".to_string(),
				name: key.to_string(),
				fragment: assignment.name.clone(),
			}
			.into());
		};
		Ok(attribute)
	}
}

fn evaluate_attribute_value(
	services: &Services,
	attribute: &IdentityAttribute,
	assignment: &IdentityAttributeAssignment,
	params: &Params,
	identity: IdentityId,
	statement: &StatementContext,
) -> Result<Value, ValueError> {
	let value = evaluate_body_value(
		services,
		attribute.value_type.clone(),
		&assignment.value,
		params,
		identity,
		statement,
	)?;
	if value.is_none() {
		return Err(CatalogError::IdentityAttributeValueNone {
			name: assignment.name.text().to_string(),
			expected: attribute.value_type.clone(),
			fragment: assignment.value.full_fragment_owned(),
		}
		.into());
	}
	if value.get_type() != attribute.value_type {
		return Err(CatalogError::IdentityAttributeValueInvalid {
			name: assignment.name.text().to_string(),
			expected: attribute.value_type.clone(),
			actual: value.get_type(),
			fragment: assignment.value.full_fragment_owned(),
		}
		.into());
	}
	Ok(value)
}

pub(crate) fn evaluate_body_value(
	services: &Services,
	target: ValueType,
	value: &Expression,
	params: &Params,
	identity: IdentityId,
	statement: &StatementContext,
) -> Result<Value, ValueError> {
	static EMPTY_SYMBOL_TABLE: LazyLock<SymbolTable> = LazyLock::new(SymbolTable::new);

	let base = EvalContext {
		params,
		symbols: &EMPTY_SYMBOL_TABLE,
		routines: &services.routines,
		runtime_context: &services.runtime_context,
		statement,
		identity,
		target: None,
		take: None,
	};
	let mut eval_ctx = base.with_eval_empty();
	eval_ctx.target = Some(TargetColumn::Partial {
		source_name: None,
		column_name: None,
		column_type: TypeSpec::bare(target),
		properties: vec![],
	});
	evaluate_for_write(value, &eval_ctx)
}
