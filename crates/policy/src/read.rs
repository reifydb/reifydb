// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::{Bump, collections::Vec as BumpVec};
use reifydb_catalog::catalog::Catalog;
use reifydb_core::interface::{
	catalog::policy::{DataOp, Policy, PolicyOperation, PolicyTargetType},
	resolved::object::ResolvedObject,
};
use reifydb_rql_compiler::plan::logical::{FilterNode, LogicalPlan, ScanPolicy, compile_logical};
use reifydb_rql_expression::{Expression, constant::ConstantExpression};
use reifydb_rql_syntax::{
	ast::parse_str,
	bump::Sources,
	token::{token::TokenKind, tokenize},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{error::PolicyError, scope_matches, walk::Walk};

pub(crate) fn inject_read<'a>(
	step: LogicalPlan<'a>,
	source: &ResolvedObject,
	result: &mut BumpVec<'a, LogicalPlan<'a>>,
	bump: &'a Bump,
	sources: &'a Sources,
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
			} = walk && body_reads_identity(bump, &op.body_source)?
			{
				return Err(PolicyError::CreatorIdentityNotImplemented {
					object: object.to_string(),
				}
				.into());
			}
			compile_and_push_from_op(op, result, bump, sources, catalog, tx)?;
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
fn policy_matches_scan(policy: &Policy, target_type: PolicyTargetType, target_ns: &str, target_obj: &str) -> bool {
	policy.enabled && policy.target_type == target_type && scope_matches(policy, target_ns, target_obj)
}

#[inline]
fn is_from_op_with_body(op: &PolicyOperation) -> bool {
	DataOp::parse(&op.operation) == Some(DataOp::From) && !op.body_source.is_empty()
}

fn compile_and_push_from_op<'a>(
	op: &PolicyOperation,
	result: &mut BumpVec<'a, LogicalPlan<'a>>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
) -> Result<(), ValueError> {
	let statements = parse_str(bump, sources.add(&op.body_source))?;
	for stmt in statements {
		let logical = compile_logical(bump, catalog, tx, stmt)?;
		for logical_step in logical {
			push_policy_step(result, logical_step);
		}
	}
	Ok(())
}

fn body_reads_identity(bump: &Bump, body_source: &str) -> Result<bool, ValueError> {
	let source: Arc<str> = Arc::from(body_source);
	let tokens = tokenize(bump, &source)?;
	Ok(tokens.iter().any(|token| token.kind == TokenKind::Variable && token.fragment.text() == "$identity"))
}

#[inline]
fn deny_filter_default<'a>() -> LogicalPlan<'a> {
	LogicalPlan::Filter(FilterNode {
		condition: Expression::Constant(ConstantExpression::Bool {
			fragment: Fragment::internal("false"),
		}),
		rql: String::new(),
	})
}

fn stamp_scan(step: LogicalPlan<'_>, policy: ScanPolicy) -> LogicalPlan<'_> {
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

fn push_policy_step<'a>(result: &mut BumpVec<'a, LogicalPlan<'a>>, step: LogicalPlan<'a>) {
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
