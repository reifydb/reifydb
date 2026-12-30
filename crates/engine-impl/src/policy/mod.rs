// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::interface::catalog::policy::{
	CallableOp, DataOp, DurableSubscriptionOp, PolicyTargetType, SessionOp,
};
use reifydb_policy::{
	enforce::{
		CompiledPolicies, PolicyTarget, compile_write_policies, enforce_identity_policy, enforce_session_policy,
	},
	evaluate::PolicyEvaluator as PolicyEvaluatorTrait,
};
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	stack::SymbolTable,
	tree::row::{RowExpr, overlay_row},
};
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction_api::transaction::{Transaction, deny_default::DenyDefault};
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
	) -> Result<Option<CompiledPolicies>, ValueError> {
		let operation = operation.as_str();
		let target = PolicyTarget {
			namespace: target_namespace,
			object: target_object,
			operation,
			target_type,
		};
		compile_write_policies(&self.services.policies, &self.services.catalog, tx, &target)
	}

	pub(crate) fn bind_rows<'c>(
		&self,
		compiled: &'c CompiledPolicies,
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
		let operation = session_type.as_str();
		enforce_session_policy(&self.services.policies, &self.services.catalog, tx, operation, deny, self)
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
		let operation = operation.as_str();
		let target = PolicyTarget {
			namespace: target_namespace,
			object: target_object,
			operation,
			target_type,
		};
		enforce_identity_policy(&self.services.policies, &self.services.catalog, tx, identity, &target, self)
	}

	pub fn enforce_durable_subscription_policy(
		&self,
		tx: &mut Transaction<'_>,
		identity: IdentityId,
		target_namespace: &str,
		target_object: &str,
		operation: DurableSubscriptionOp,
	) -> Result<(), ValueError> {
		let target = PolicyTarget {
			namespace: target_namespace,
			object: target_object,
			operation: operation.as_str(),
			target_type: PolicyTargetType::DurableSubscription,
		};
		enforce_identity_policy(&self.services.policies, &self.services.catalog, tx, identity, &target, self)
	}
}

impl PolicyEvaluatorTrait for PolicyEvaluator<'_> {
	fn evaluate_condition(&self, expr: &Expression, identity: IdentityId) -> Result<bool, ValueError> {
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
			target: None,
			take: None,
		};
		let condition = RowExpr::bind(expr, &RowLayout::empty(), &ctx)?;
		let answer = condition.eval(&overlay_row([]), &statement)?;
		let is_bool = condition.field_type()?.value_type == ValueType::Bool;
		Ok(is_bool && matches!(answer, Value::Bool(true)))
	}
}

pub(crate) struct RowPolicies<'c> {
	compiled: &'c CompiledPolicies,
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
