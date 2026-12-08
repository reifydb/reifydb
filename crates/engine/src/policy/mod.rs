// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	expression::Expression,
	interface::catalog::policy::{CallableOp, DataOp, PolicyTargetType, SessionOp},
	value::batch::empty_batch,
};
use reifydb_evaluate::{
	expression::context::EvalContext,
	stack::SymbolTable,
	tree::row::{RowExpr, overlay_row},
};
use reifydb_policy::{
	enforce::{
		CompiledWritePolicies, PolicyTarget, compile_write_policies, enforce_identity_policy,
		enforce_session_policy,
	},
	evaluate::PolicyEvaluator as PolicyEvaluatorTrait,
};
use reifydb_routine_abi::value_call::split_batch;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::{Transaction, deny_default::DenyDefault};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId, value_type::ValueType},
};

use crate::vm::services::Services;

pub struct PolicyEvaluator<'a> {
	services: &'a Arc<Services>,
	symbols: &'a SymbolTable,
}

impl<'a> PolicyEvaluator<'a> {
	pub fn new(services: &'a Arc<Services>, symbols: &'a SymbolTable) -> Self {
		Self {
			services,
			symbols,
		}
	}

	pub fn compile_write_policies(
		&self,
		tx: &mut Transaction<'_>,
		target_namespace: &str,
		target_object: &str,
		operation: DataOp,
		target_type: PolicyTargetType,
	) -> Result<Option<CompiledWritePolicies>, ValueError> {
		let target = PolicyTarget {
			namespace: target_namespace,
			object: target_object,
			operation: operation.as_str(),
			target_type,
		};
		compile_write_policies(&self.services.catalog, tx, &target)
	}

	pub(crate) fn bind_rows<'c>(
		&self,
		compiled: &'c CompiledWritePolicies,
		layout: &RowLayout,
		identity: IdentityId,
		row_dependent: bool,
	) -> RowPolicies<'c> {
		let statement = StatementContext {
			time: self.services.runtime_context.clock.now(),
		};
		let ctx = EvalContext {
			params: &Params::None,
			symbols: self.symbols,
			routines: &self.services.routines,
			runtime_context: &self.services.runtime_context,
			statement: &statement,
			identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		let conditions = compiled
			.conditions()
			.filter(|(_, _, reads_row)| !row_dependent || *reads_row)
			.map(|(name, expr, _)| (name, RowExpr::bind(expr, layout, &ctx)))
			.collect();
		RowPolicies {
			compiled,
			conditions,
			statement,
		}
	}

	pub fn enforce_session_policy(
		&self,
		tx: &mut Transaction<'_>,
		session_type: SessionOp,
		deny: DenyDefault,
	) -> Result<(), ValueError> {
		enforce_session_policy(&self.services.catalog, tx, session_type.as_str(), deny, self)
	}

	pub fn enforce_identity_policy(
		&self,
		tx: &mut Transaction<'_>,
		identity: IdentityId,
		target_namespace: &str,
		target_object: &str,
		operation: CallableOp,
		target_type: PolicyTargetType,
	) -> Result<(), ValueError> {
		let target = PolicyTarget {
			namespace: target_namespace,
			object: target_object,
			operation: operation.as_str(),
			target_type,
		};
		enforce_identity_policy(&self.services.catalog, tx, identity, &target, self)
	}
}

impl PolicyEvaluatorTrait for PolicyEvaluator<'_> {
	fn evaluate_condition(
		&self,
		expr: &Expression,
		batch: &RecordBatch,
		row_count: usize,
		identity: IdentityId,
	) -> Result<bool, ValueError> {
		let statement = StatementContext {
			time: self.services.runtime_context.clock.now(),
		};
		let ctx = EvalContext {
			params: &Params::None,
			symbols: self.symbols,
			routines: &self.services.routines,
			runtime_context: &self.services.runtime_context,
			statement: &statement,
			identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		let (layout, rows) = match batch.num_columns() {
			0 => (RowLayout::empty(), (0..row_count).map(|_| overlay_row([])).collect()),
			_ => split_batch(batch)?,
		};
		let condition = RowExpr::bind(expr, &layout, &ctx)?;
		let answers = rows
			.iter()
			.map(|row| condition.eval(row, &statement))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let is_bool = condition
			.field_type()?
			.value_type
			.is_some_and(|value_type| value_type.inner_type() == &ValueType::Bool);
		Ok(is_bool && answers.iter().all(|answer| matches!(answer, Value::Bool(true))))
	}
}

pub(crate) struct RowPolicies<'c> {
	compiled: &'c CompiledWritePolicies,
	conditions: Vec<(&'c str, Result<RowExpr, ValueError>)>,
	statement: StatementContext,
}

impl RowPolicies<'_> {
	pub(crate) fn enforce(&self, row: &Row) -> Result<(), ValueError> {
		for (name, condition) in &self.conditions {
			let condition = match condition {
				Ok(condition) => condition,
				Err(error) => return Err(ValueError(Box::new(error.0.as_ref().clone()))),
			};
			if !matches!(condition.eval(row, &self.statement)?, Value::Bool(true)) {
				return Err(self.compiled.denied(name));
			}
		}
		Ok(())
	}
}
