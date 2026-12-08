// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::view::Row;
use reifydb_core::{
	expression::Expression,
	interface::catalog::policy::{CallableOp, DataOp, PolicyTargetType, SessionOp},
	value::batch::empty_batch,
};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable, tree::ResolvedExpr};
use reifydb_policy::{
	enforce::{
		CompiledWritePolicies, PolicyTarget, compile_write_policies, enforce_identity_policy,
		enforce_session_policy,
	},
	evaluate::PolicyEvaluator as PolicyEvaluatorTrait,
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::{Transaction, deny_default::DenyDefault};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		identity::IdentityId,
	},
};

use crate::vm::{
	services::Services,
	volcano::layout::{RowExpr, RowLayout},
};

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
		let lowered = ResolvedExpr::new(expr.clone(), "policy");

		let statement = StatementContext {
			time: self.services.runtime_context.clock.now(),
		};
		let base = EvalContext {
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
		let eval_ctx = base.with_eval(batch.clone(), row_count);

		let result = lowered.evaluate(&eval_ctx)?;
		let view = ColumnView::try_from(&result)?;

		let denied = match &view.data {
			ViewData::Bool(container) => {
				(0..row_count).any(|i| !(view.is_defined(i) && container.value(i)))
			}
			_ => true,
		};

		Ok(!denied)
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
