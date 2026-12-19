// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use bumpalo::{Bump, collections::Vec as BumpVec};
use reifydb_catalog::catalog::Catalog;
use reifydb_rql_compiler::plan::logical::{
	AppendNode, AppendSourcePlan, AssignValue, ElseIfBranch, LetValue, LogicalPlan, PipelineNode,
	function::ReturnValue,
};
use reifydb_rql_syntax::bump::{BumpBox, Sources};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::read::inject_read;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Walk<'o> {
	Caller,
	Privileged,
	Body {
		operation: &'o str,
	},
	Creator {
		object: &'static str,
	},
}

impl Walk<'_> {
	fn as_creator(self, object: &'static str) -> Self {
		match self {
			Walk::Caller => Walk::Creator {
				object,
			},
			other => other,
		}
	}
}

pub(crate) fn inject_plans<'a>(
	plans: BumpVec<'a, LogicalPlan<'a>>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<BumpVec<'a, LogicalPlan<'a>>, ValueError> {
	let mut result = BumpVec::with_capacity_in(plans.len() + 4, bump);
	for plan in plans {
		match plan {
			scan @ LogicalPlan::SourceScan(_) => {
				inject_scan_with_policies(scan, &mut result, bump, sources, catalog, tx, walk)?
			}
			image @ LogicalPlan::ReturningScan(_) => {
				inject_returning_scan_with_policies(image, &mut result, bump, sources, catalog, tx, walk)?
			}
			other => result.push(inject_plan(other, bump, sources, catalog, tx, walk)?),
		}
	}
	Ok(result)
}

fn inject_plan<'a>(
	plan: LogicalPlan<'a>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<LogicalPlan<'a>, ValueError> {
	match plan {
		scan @ LogicalPlan::SourceScan(_) => {
			let mut steps = BumpVec::with_capacity_in(4, bump);
			inject_scan_with_policies(scan, &mut steps, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::Pipeline(PipelineNode {
				steps,
			}))
		}
		LogicalPlan::Pipeline(pipeline) => {
			let steps = inject_plans(pipeline.steps, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::Pipeline(PipelineNode {
				steps,
			}))
		}
		LogicalPlan::Declare(mut node) => {
			node.value = match node.value {
				LetValue::Statement(plans) => {
					LetValue::Statement(inject_plans(plans, bump, sources, catalog, tx, walk)?)
				}
				value => value,
			};
			Ok(LogicalPlan::Declare(node))
		}
		LogicalPlan::Assign(mut node) => {
			node.value = match node.value {
				AssignValue::Statement(plans) => {
					AssignValue::Statement(inject_plans(plans, bump, sources, catalog, tx, walk)?)
				}
				value => value,
			};
			Ok(LogicalPlan::Assign(node))
		}
		LogicalPlan::Append(AppendNode::IntoVariable {
			target,
			source: AppendSourcePlan::Statement(plans),
		}) => Ok(LogicalPlan::Append(AppendNode::IntoVariable {
			target,
			source: AppendSourcePlan::Statement(inject_plans(plans, bump, sources, catalog, tx, walk)?),
		})),
		LogicalPlan::Append(AppendNode::Query {
			fragment,
			with,
		}) => Ok(LogicalPlan::Append(AppendNode::Query {
			fragment,
			with: inject_plans(with, bump, sources, catalog, tx, walk)?,
		})),
		LogicalPlan::Conditional(mut node) => {
			node.then_branch = inject_bodies(node.then_branch, bump, sources, catalog, tx, walk)?;
			node.else_ifs = node
				.else_ifs
				.into_iter()
				.map(|branch| {
					Ok(ElseIfBranch {
						condition: branch.condition,
						then_branch: inject_bodies(
							branch.then_branch,
							bump,
							sources,
							catalog,
							tx,
							walk,
						)?,
					})
				})
				.collect::<Result<_, ValueError>>()?;
			node.else_branch = node
				.else_branch
				.map(|branch| inject_bodies(branch, bump, sources, catalog, tx, walk))
				.transpose()?;
			Ok(LogicalPlan::Conditional(node))
		}
		LogicalPlan::Loop(mut node) => {
			node.body = inject_bodies(node.body, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::Loop(node))
		}
		LogicalPlan::While(mut node) => {
			node.body = inject_bodies(node.body, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::While(node))
		}
		LogicalPlan::For(mut node) => {
			node.iterable = inject_plans(node.iterable, bump, sources, catalog, tx, walk)?;
			node.body = inject_bodies(node.body, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::For(node))
		}
		LogicalPlan::DefineFunction(mut node) => {
			node.body = inject_bodies(node.body, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::DefineFunction(node))
		}
		LogicalPlan::DefineClosure(mut node) => {
			node.body = inject_bodies(node.body, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::DefineClosure(node))
		}
		LogicalPlan::Return(mut node) => {
			node.value = match node.value {
				Some(ReturnValue::Statement(plans)) => {
					Some(ReturnValue::Statement(inject_plans(plans, bump, sources, catalog, tx, walk)?))
				}
				value => value,
			};
			Ok(LogicalPlan::Return(node))
		}
		LogicalPlan::JoinInner(mut node) => {
			node.subquery = inject_plans(node.subquery, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::JoinInner(node))
		}
		LogicalPlan::JoinLeft(mut node) => {
			node.subquery = inject_plans(node.subquery, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::JoinLeft(node))
		}
		LogicalPlan::JoinNatural(mut node) => {
			node.subquery = inject_plans(node.subquery, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::JoinNatural(node))
		}
		LogicalPlan::Lookup(mut node) => {
			node.subquery = inject_plans(node.subquery, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::Lookup(node))
		}
		LogicalPlan::InsertTable(mut node) => {
			node.source = inject_boxed(node.source, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertTable(node))
		}
		LogicalPlan::InsertRingBuffer(mut node) => {
			node.source = inject_boxed(node.source, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertRingBuffer(node))
		}
		LogicalPlan::InsertQueue(mut node) => {
			node.source = inject_boxed(node.source, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertQueue(node))
		}
		LogicalPlan::InsertDictionary(mut node) => {
			node.source = inject_boxed(node.source, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertDictionary(node))
		}
		LogicalPlan::InsertSeries(mut node) => {
			node.source = inject_boxed(node.source, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertSeries(node))
		}
		LogicalPlan::ReturningScan(image) => {
			let mut steps = BumpVec::with_capacity_in(4, bump);
			inject_returning_scan_with_policies(
				LogicalPlan::ReturningScan(image),
				&mut steps,
				bump,
				sources,
				catalog,
				tx,
				walk,
			)?;
			Ok(LogicalPlan::Pipeline(PipelineNode {
				steps,
			}))
		}
		LogicalPlan::Returning(mut node) => {
			node.post = inject_plans(node.post, bump, sources, catalog, tx, walk)?;
			node.pre = inject_returning(node.pre, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::Returning(node))
		}
		LogicalPlan::Update(mut node) => {
			node.input = inject_boxed(node.input, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::Update(node))
		}
		LogicalPlan::UpdateRingBuffer(mut node) => {
			node.input = inject_boxed(node.input, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::UpdateRingBuffer(node))
		}
		LogicalPlan::UpdateSeries(mut node) => {
			node.input = inject_boxed(node.input, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::UpdateSeries(node))
		}
		LogicalPlan::DeleteTable(mut node) => {
			node.input = inject_boxed(node.input, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::DeleteTable(node))
		}
		LogicalPlan::DeleteRingBuffer(mut node) => {
			node.input = inject_boxed(node.input, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::DeleteRingBuffer(node))
		}
		LogicalPlan::DeleteSeries(mut node) => {
			node.input = inject_boxed(node.input, bump, sources, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::DeleteSeries(node))
		}
		LogicalPlan::CreateDeferredView(mut node) => {
			let walk = walk.as_creator("deferred view");
			node.as_clause = inject_plans(node.as_clause, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::CreateDeferredView(node))
		}
		LogicalPlan::CreateTransactionalView(mut node) => {
			let walk = walk.as_creator("transactional view");
			node.as_clause = inject_plans(node.as_clause, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::CreateTransactionalView(node))
		}
		LogicalPlan::CreateDurableSubscription(mut node) => {
			let walk = walk.as_creator("durable subscription");
			node.as_clause = inject_plans(node.as_clause, bump, sources, catalog, tx, walk)?;
			Ok(LogicalPlan::CreateDurableSubscription(node))
		}
		LogicalPlan::CreateDeferredWindowedViewGroup(mut node) => {
			let walk = walk.as_creator("windowed view group");
			for member in &mut node.members {
				let as_clause = mem::replace(&mut member.as_clause, BumpVec::new_in(bump));
				member.as_clause = inject_plans(as_clause, bump, sources, catalog, tx, walk)?;
			}
			Ok(LogicalPlan::CreateDeferredWindowedViewGroup(node))
		}
		plan @ LogicalPlan::Append(AppendNode::IntoVariable {
			source: AppendSourcePlan::Inline(_),
			..
		}) => Ok(plan),
		plan @ (LogicalPlan::CreateNamespace(_)
		| LogicalPlan::CreateRemoteNamespace(_)
		| LogicalPlan::CreateSequence(_)
		| LogicalPlan::CreateTable(_)
		| LogicalPlan::CreateQueue(_)
		| LogicalPlan::CreateRingBuffer(_)
		| LogicalPlan::CreateDictionary(_)
		| LogicalPlan::CreateSumType(_)
		| LogicalPlan::CreateIndex(_)
		| LogicalPlan::CreatePrimaryKey(_)
		| LogicalPlan::CreateColumnProperty(_)
		| LogicalPlan::CreateProcedure(_)
		| LogicalPlan::CreateTest(_)
		| LogicalPlan::RunTests(_)
		| LogicalPlan::CreateSeries(_)
		| LogicalPlan::CreateEvent(_)
		| LogicalPlan::CreateSource(_)
		| LogicalPlan::CreateSink(_)
		| LogicalPlan::CreateBinding(_)
		| LogicalPlan::CreateRelationship(_)
		| LogicalPlan::CreateMigration(_)
		| LogicalPlan::Migrate(_)
		| LogicalPlan::RollbackMigration(_)
		| LogicalPlan::Dispatch(_)
		| LogicalPlan::DropNamespace(_)
		| LogicalPlan::DropTable(_)
		| LogicalPlan::DropView(_)
		| LogicalPlan::DropQueue(_)
		| LogicalPlan::DropRingBuffer(_)
		| LogicalPlan::DropDictionary(_)
		| LogicalPlan::DropSumType(_)
		| LogicalPlan::DropSeries(_)
		| LogicalPlan::DropSource(_)
		| LogicalPlan::DropSink(_)
		| LogicalPlan::DropWindowedViewGroup(_)
		| LogicalPlan::DropDurableSubscription(_)
		| LogicalPlan::DropProcedure(_)
		| LogicalPlan::DropHandler(_)
		| LogicalPlan::DropTest(_)
		| LogicalPlan::DropBinding(_)
		| LogicalPlan::DropRelationship(_)
		| LogicalPlan::AlterSequence(_)
		| LogicalPlan::AlterTable(_)
		| LogicalPlan::AlterRemoteNamespace(_)
		| LogicalPlan::AlterIdentity(_)
		| LogicalPlan::Break
		| LogicalPlan::Continue
		| LogicalPlan::Aggregate(_)
		| LogicalPlan::Distinct(_)
		| LogicalPlan::Changes(_)
		| LogicalPlan::Assert(_)
		| LogicalPlan::AssertBlock(_)
		| LogicalPlan::Filter(_)
		| LogicalPlan::Gate(_)
		| LogicalPlan::Take(_)
		| LogicalPlan::Order(_)
		| LogicalPlan::Map(_)
		| LogicalPlan::Extend(_)
		| LogicalPlan::Patch(_)
		| LogicalPlan::Apply(_)
		| LogicalPlan::InlineData(_)
		| LogicalPlan::RemoteScan(_)
		| LogicalPlan::Window(_)
		| LogicalPlan::Generator(_)
		| LogicalPlan::VariableSource(_)
		| LogicalPlan::Environment(_)
		| LogicalPlan::Scalar(_)
		| LogicalPlan::CallFunction(_)
		| LogicalPlan::CreateIdentity(_)
		| LogicalPlan::CreateIdentityAttribute(_)
		| LogicalPlan::CreateRole(_)
		| LogicalPlan::Grant(_)
		| LogicalPlan::Revoke(_)
		| LogicalPlan::DropIdentity(_)
		| LogicalPlan::DropIdentityAttribute(_)
		| LogicalPlan::DropRole(_)
		| LogicalPlan::CreateAuthentication(_)
		| LogicalPlan::DropAuthentication(_)
		| LogicalPlan::CreatePolicy(_)
		| LogicalPlan::AlterPolicy(_)
		| LogicalPlan::DropPolicy(_)
		| LogicalPlan::CreateAuthenticationMethod(_)
		| LogicalPlan::AlterAuthenticationMethod(_)
		| LogicalPlan::DropAuthenticationMethod(_)) => Ok(plan),
	}
}

fn inject_returning<'a>(
	returning: Option<BumpVec<'a, LogicalPlan<'a>>>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<Option<BumpVec<'a, LogicalPlan<'a>>>, ValueError> {
	returning.map(|plans| inject_plans(plans, bump, sources, catalog, tx, walk)).transpose()
}

fn inject_returning_scan_with_policies<'a>(
	step: LogicalPlan<'a>,
	result: &mut BumpVec<'a, LogicalPlan<'a>>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<(), ValueError> {
	let LogicalPlan::ReturningScan(image) = step else {
		unreachable!("inject_returning_scan_with_policies called with non-ReturningScan");
	};
	let source = image.source.clone();
	inject_read(LogicalPlan::ReturningScan(image), &source, result, bump, sources, catalog, tx, walk)
}

fn inject_bodies<'a>(
	bodies: Vec<BumpVec<'a, LogicalPlan<'a>>>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<Vec<BumpVec<'a, LogicalPlan<'a>>>, ValueError> {
	bodies.into_iter().map(|plans| inject_plans(plans, bump, sources, catalog, tx, walk)).collect()
}

fn inject_boxed<'a>(
	plan: BumpBox<'a, LogicalPlan<'a>>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<BumpBox<'a, LogicalPlan<'a>>, ValueError> {
	Ok(BumpBox::new_in(inject_plan(BumpBox::into_inner(plan), bump, sources, catalog, tx, walk)?, bump))
}

fn inject_scan_with_policies<'a>(
	step: LogicalPlan<'a>,
	result: &mut BumpVec<'a, LogicalPlan<'a>>,
	bump: &'a Bump,
	sources: &'a Sources,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<(), ValueError> {
	let LogicalPlan::SourceScan(scan) = step else {
		unreachable!("inject_scan_with_policies called with non-SourceScan");
	};
	let source = scan.source.clone();
	inject_read(LogicalPlan::SourceScan(scan), &source, result, bump, sources, catalog, tx, walk)
}
