// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::Iter, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::policy::{Policy, PolicyOperation, PolicyTargetType};
use reifydb_rql_expression::Expression;
use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_syntax::ast::{ast::Ast, parse};
use reifydb_transaction_api::transaction::{Transaction, deny_default::DenyDefault};
use reifydb_value::{error::ValueError, reifydb_assertions, value::identity::IdentityId};
use tracing::instrument;

use crate::{cache::PolicyCache, error::PolicyError, evaluate::PolicyEvaluator};

pub struct PolicyTarget<'a> {
	pub namespace: &'a str,
	pub object: &'a str,
	pub operation: &'static str,
	pub target_type: PolicyTargetType,
}

#[derive(Clone)]
pub struct CompiledPolicies(Arc<PolicySet>);

struct PolicySet {
	conditions: Vec<CompiledCondition>,
	operation: String,
	target_name: String,
	matched: usize,
}

struct CompiledCondition {
	policy_name: String,
	expr: Expression,
	reads_row: bool,
}

pub struct Conditions<'policies> {
	conditions: Iter<'policies, CompiledCondition>,
}

impl<'policies> Iterator for Conditions<'policies> {
	type Item = (&'policies str, &'policies Expression, bool);

	fn next(&mut self) -> Option<(&'policies str, &'policies Expression, bool)> {
		self.conditions
			.next()
			.map(|condition| (condition.policy_name.as_str(), &condition.expr, condition.reads_row))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.conditions.size_hint()
	}
}

impl CompiledPolicies {
	pub(crate) fn compile(
		policies: &[(Policy, PolicyOperation)],
		target: &PolicyTarget<'_>,
	) -> Result<Self, ValueError> {
		let mut conditions = Vec::new();
		for_each_policy_condition(policies, |policy, condition_expr| {
			conditions.push(CompiledCondition {
				policy_name: policy.name.as_deref().unwrap_or("<unnamed>").to_string(),
				reads_row: reads_row(condition_expr),
				expr: condition_expr.clone(),
			});
			Ok(())
		})?;
		Ok(Self(Arc::new(PolicySet {
			conditions,
			operation: target.operation.to_string(),
			target_name: format!("{}::{}", target.namespace, target.object),
			matched: policies.len(),
		})))
	}

	pub fn is_empty(&self) -> bool {
		self.0.matched == 0
	}

	pub fn reads_row(&self) -> bool {
		self.0.conditions.iter().any(|condition| condition.reads_row)
	}

	pub fn conditions(&self) -> Conditions<'_> {
		Conditions {
			conditions: self.0.conditions.iter(),
		}
	}

	pub fn denied(&self, policy_name: &str) -> ValueError {
		PolicyError::PolicyDenied {
			policy_name: policy_name.to_string(),
			operation: self.0.operation.clone(),
			target: self.0.target_name.clone(),
		}
		.into()
	}
}

#[instrument(name = "policy::compile_write", level = "trace", skip_all)]
pub fn compile_write_policies(
	cache: &PolicyCache,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	target: &PolicyTarget<'_>,
) -> Result<Option<CompiledPolicies>, ValueError> {
	if tx.identity().is_privileged() {
		return Ok(None);
	}
	let entry = cache.get_or_compile(catalog, tx, target)?;
	if entry.is_empty() {
		return Err(no_policy_error(target));
	}
	Ok(Some(entry))
}

fn reads_row(expr: &Expression) -> bool {
	match expr {
		Expression::Column(_)
		| Expression::AccessSource(_)
		| Expression::Call(_)
		| Expression::Map(_)
		| Expression::Extend(_) => true,
		Expression::Constant(_)
		| Expression::LiftedLiteral(_)
		| Expression::Parameter(_)
		| Expression::Variable(_) => false,
		Expression::Alias(e) => reads_row(&e.expression),
		Expression::Cast(e) => reads_row(&e.expression),
		Expression::Prefix(e) => reads_row(&e.expression),
		Expression::IsVariant(e) => reads_row(&e.expression),
		Expression::FieldAccess(e) => reads_row(&e.object),
		Expression::Add(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Div(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Rem(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Mul(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Sub(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::GreaterThan(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::GreaterThanEqual(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::LessThan(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::LessThanEqual(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Equal(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::NotEqual(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::And(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Or(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Xor(e) => reads_row(&e.left) || reads_row(&e.right),
		Expression::Between(e) => reads_row(&e.value) || reads_row(&e.lower) || reads_row(&e.upper),
		Expression::In(e) => reads_row(&e.value) || reads_row(&e.list),
		Expression::Contains(e) => reads_row(&e.value) || reads_row(&e.list),
		Expression::Tuple(e) => e.expressions.iter().any(reads_row),
		Expression::List(e) => e.expressions.items().iter().any(reads_row),
		Expression::Record(e) => e.fields.iter().any(|(_, field)| reads_row(field)),
		Expression::If(e) => {
			reads_row(&e.condition)
				|| reads_row(&e.then_expr) || e
				.else_ifs
				.iter()
				.any(|branch| reads_row(&branch.condition) || reads_row(&branch.then_expr))
				|| e.else_expr.as_deref().is_some_and(reads_row)
		}
	}
}

pub fn enforce_session_policy(
	cache: &PolicyCache,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	session_type: &'static str,
	deny: DenyDefault,
	evaluator: &impl PolicyEvaluator,
) -> Result<(), ValueError> {
	if tx.identity().is_privileged() {
		return Ok(());
	}
	let identity = tx.identity();
	let target = PolicyTarget {
		namespace: "",
		object: "",
		operation: session_type,
		target_type: PolicyTargetType::Session,
	};
	let entry = cache.get_or_compile(catalog, tx, &target)?;
	if entry.is_empty() {
		return session_empty_outcome(session_type, deny);
	}
	evaluate_session_policies(&entry, session_type, identity, evaluator)
}

#[inline]
fn session_empty_outcome(session_type: &str, deny: DenyDefault) -> Result<(), ValueError> {
	if deny.denies() {
		Err(PolicyError::SessionDenied {
			session_type: session_type.to_string(),
		}
		.into())
	} else {
		Ok(())
	}
}

#[inline]
fn evaluate_session_policies(
	entry: &CompiledPolicies,
	session_type: &'static str,
	identity: IdentityId,
	evaluator: &impl PolicyEvaluator,
) -> Result<(), ValueError> {
	reifydb_assertions! {
		let count = entry.0.matched;
		assert!(
			count > 0,
			"enforce_session_policy reached per-condition evaluation with no resolved policies; \
			 a loop over no conditions returns Ok and would bypass the default-deny decision, \
			 silently admitting the session (policies={count})"
		);
	}
	for (_, condition_expr, _) in entry.conditions() {
		if !evaluator.evaluate_condition(condition_expr, identity)? {
			return Err(PolicyError::SessionDenied {
				session_type: session_type.to_string(),
			}
			.into());
		}
	}
	Ok(())
}

pub fn enforce_identity_policy(
	cache: &PolicyCache,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	identity: IdentityId,
	target: &PolicyTarget<'_>,
	evaluator: &impl PolicyEvaluator,
) -> Result<(), ValueError> {
	if identity.is_privileged() {
		return Ok(());
	}
	let entry = cache.get_or_compile(catalog, tx, target)?;
	if entry.is_empty() {
		return Err(no_policy_error(target));
	}
	evaluate_identity_policies(&entry, identity, evaluator)
}

#[inline]
fn evaluate_identity_policies(
	entry: &CompiledPolicies,
	identity: IdentityId,
	evaluator: &impl PolicyEvaluator,
) -> Result<(), ValueError> {
	reifydb_assertions! {
		let count = entry.0.matched;
		assert!(
			count > 0,
			"enforce_identity_policy reached per-condition evaluation with no resolved policies; \
			 a loop over no conditions returns Ok and would silently admit the identity past \
			 policy enforcement (policies={count})"
		);
	}
	for (policy_name, condition_expr, _) in entry.conditions() {
		if !evaluator.evaluate_condition(condition_expr, identity)? {
			return Err(entry.denied(policy_name));
		}
	}
	Ok(())
}

#[inline]
fn no_policy_error(target: &PolicyTarget<'_>) -> ValueError {
	PolicyError::NoPolicyined {
		operation: target.operation.to_string(),
		target: format!("{}::{}", target.namespace, target.object),
		target_type: target.target_type.as_str().to_string(),
	}
	.into()
}

fn for_each_policy_condition<F>(policies: &[(Policy, PolicyOperation)], mut on_condition: F) -> Result<(), ValueError>
where
	F: FnMut(&Policy, &Expression) -> Result<(), ValueError>,
{
	for (policy, op) in policies {
		let body_source: Arc<str> = Arc::from(op.body_source.as_str());
		let statements = parse(&body_source)?;
		for stmt in statements {
			for node in stmt.nodes {
				let Some(condition_expr) = compile_policy_condition(node)? else {
					continue;
				};
				on_condition(policy, &condition_expr)?;
			}
		}
	}
	Ok(())
}

#[inline]
fn compile_policy_condition(node: Ast) -> Result<Option<Expression>, ValueError> {
	let expr = match node {
		Ast::Require(req) => ExpressionCompiler::compile(*req.body)?,
		Ast::Filter(filter) => ExpressionCompiler::compile(*filter.node)?,
		_ => return Ok(None),
	};
	Ok(Some(expr))
}

#[cfg(test)]
mod tests;
