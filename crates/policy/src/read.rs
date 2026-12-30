// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::{
	catalog::policy::{DataOp, Policy, PolicyOperation, PolicyTargetType},
	resolved::object::ResolvedObject,
};
use reifydb_rql_expression::{Expression, constant::ConstantExpression};
use reifydb_rql_plan::{
	compile::RqlCompiler,
	logical::{FilterNode, LogicalPlan, PlanTarget, ScanPolicy},
};
use reifydb_rql_syntax::{
	ast::parse,
	token::{token::TokenKind, tokenize},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{error::PolicyError, scope_matches, walk::Walk};

pub(crate) fn inject_read(
	step: LogicalPlan,
	source: &ResolvedObject,
	result: &mut Vec<LogicalPlan>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<(), ValueError> {
	match walk {
		Walk::Privileged => {
			result.push(stamp_scan(step, ScanPolicy::Privileged));
			return Ok(());
		}
		Walk::Body {
			operation,
		} => {
			return Err(PolicyError::BodyReadsObject {
				operation: operation.to_string(),
			}
			.into());
		}
		Walk::Caller
		| Walk::Creator {
			..
		} => {}
	}
	let target_type = policy_target_type_for_scan(source);
	let target_ns = source.namespace().unwrap().name().to_string();
	let target_obj = source.name().to_string();

	result.push(stamp_scan(step, ScanPolicy::Applied));

	let policies = catalog.list_all_policies(tx)?;
	let mut found_policy = false;
	for policy in &policies {
		if !policy_matches_scan(policy, target_type, &target_ns, &target_obj) {
			continue;
		}
		let ops = catalog.list_policy_operations(tx, policy.id)?;
		for op in &ops {
			if !is_from_op_with_body(op) {
				continue;
			}
			if let Walk::Creator {
				object,
			} = walk && body_reads_identity(&op.body_source)?
			{
				return Err(PolicyError::CreatorIdentityNotImplemented {
					object: object.to_string(),
				}
				.into());
			}
			compile_and_push_from_op(op, result, compiler, tx)?;
			found_policy = true;
		}
	}
	if !found_policy {
		result.push(deny_filter_default());
	}
	Ok(())
}

#[inline]
fn policy_target_type_for_scan(source: &ResolvedObject) -> PolicyTargetType {
	match source {
		ResolvedObject::Table(_) | ResolvedObject::TableVirtual(_) => PolicyTargetType::Table,
		ResolvedObject::View(_) | ResolvedObject::DeferredView(_) | ResolvedObject::TransactionalView(_) => {
			PolicyTargetType::View
		}
		ResolvedObject::RingBuffer(_) => PolicyTargetType::RingBuffer,
		ResolvedObject::Series(_) => PolicyTargetType::Series,
		ResolvedObject::Queue(_) => PolicyTargetType::Queue,
		ResolvedObject::Dictionary(_) => PolicyTargetType::Dictionary,
	}
}

#[inline]
pub(crate) fn policy_matches_scan(
	policy: &Policy,
	target_type: PolicyTargetType,
	target_ns: &str,
	target_obj: &str,
) -> bool {
	policy.enabled
		&& policy.target_type == target_type
		&& scope_matches(policy, target_ns, target_obj)
		&& !(policy.target_namespace.is_none() && (target_ns == "system" || target_ns.starts_with("system::")))
}

#[inline]
pub(crate) fn is_from_op_with_body(op: &PolicyOperation) -> bool {
	DataOp::parse(&op.operation) == Some(DataOp::From) && !op.body_source.is_empty()
}

fn compile_and_push_from_op(
	op: &PolicyOperation,
	result: &mut Vec<LogicalPlan>,
	compiler: &dyn RqlCompiler,
	tx: &mut Transaction<'_>,
) -> Result<(), ValueError> {
	let statements = parse(&Arc::from(op.body_source.as_str()))?;
	for stmt in statements {
		let logical = compiler.compile_logical(tx, stmt, PlanTarget::Flow)?;
		for logical_step in logical {
			push_policy_step(result, logical_step);
		}
	}
	Ok(())
}

fn body_reads_identity(body_source: &str) -> Result<bool, ValueError> {
	let tokens = tokenize(Arc::from(body_source))?;
	Ok(tokens.as_slice().iter().any(|token| token.kind == TokenKind::Variable && tokens.text(token) == "$identity"))
}

#[inline]
fn deny_filter_default() -> LogicalPlan {
	LogicalPlan::Filter(FilterNode {
		condition: Expression::Constant(ConstantExpression::Bool {
			fragment: Fragment::internal("false"),
		}),
	})
}

fn stamp_scan(step: LogicalPlan, policy: ScanPolicy) -> LogicalPlan {
	match step {
		LogicalPlan::SourceScan(mut scan) => {
			scan.policy = policy;
			LogicalPlan::SourceScan(scan)
		}
		LogicalPlan::ReturningScan(mut image) => {
			image.policy = policy;
			LogicalPlan::ReturningScan(image)
		}
		other => unreachable!("stamp_scan called with {other:?}"),
	}
}

fn push_policy_step(result: &mut Vec<LogicalPlan>, step: LogicalPlan) {
	match step {
		LogicalPlan::Pipeline(p) => {
			for s in p.steps {
				result.push(s);
			}
		}
		other => {
			result.push(other);
		}
	}
}
