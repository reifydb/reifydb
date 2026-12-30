// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_rql_plan::{
	compile::RqlCompiler,
	logical::{
		AppendNode, AppendSourcePlan, AssignValue, ElseIfBranch, LetValue, LogicalPlan, PipelineNode,
		UnionNode, function::ReturnValue,
	},
};
use reifydb_transaction_api::transaction::Transaction;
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

pub(crate) fn inject_plans(
	plans: Vec<LogicalPlan>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<Vec<LogicalPlan>, ValueError> {
	let mut result = Vec::with_capacity(plans.len() + 4);
	for plan in plans {
		match plan {
			scan @ LogicalPlan::SourceScan(_) => {
				inject_scan_with_policies(scan, &mut result, compiler, catalog, tx, walk)?
			}
			image @ LogicalPlan::ReturningScan(_) => {
				inject_returning_scan_with_policies(image, &mut result, compiler, catalog, tx, walk)?
			}
			other => result.push(inject_plan(other, compiler, catalog, tx, walk)?),
		}
	}
	Ok(result)
}

fn inject_plan(
	plan: LogicalPlan,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<LogicalPlan, ValueError> {
	match plan {
		scan @ LogicalPlan::SourceScan(_) => {
			let mut steps = Vec::with_capacity(4);
			inject_scan_with_policies(scan, &mut steps, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::Pipeline(PipelineNode {
				steps,
			}))
		}
		LogicalPlan::Pipeline(pipeline) => {
			let steps = inject_plans(pipeline.steps, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::Pipeline(PipelineNode {
				steps,
			}))
		}
		LogicalPlan::Declare(mut node) => {
			node.value = match node.value {
				LetValue::Statement(plans) => {
					LetValue::Statement(inject_plans(plans, compiler, catalog, tx, walk)?)
				}
				value => value,
			};
			Ok(LogicalPlan::Declare(node))
		}
		LogicalPlan::Assign(mut node) => {
			node.value = match node.value {
				AssignValue::Statement(plans) => {
					AssignValue::Statement(inject_plans(plans, compiler, catalog, tx, walk)?)
				}
				value => value,
			};
			Ok(LogicalPlan::Assign(node))
		}
		LogicalPlan::Append(AppendNode {
			target,
			source: AppendSourcePlan::Statement(plans),
		}) => Ok(LogicalPlan::Append(AppendNode {
			target,
			source: AppendSourcePlan::Statement(inject_plans(plans, compiler, catalog, tx, walk)?),
		})),
		LogicalPlan::Union(UnionNode {
			fragment,
			with,
		}) => Ok(LogicalPlan::Union(UnionNode {
			fragment,
			with: inject_plans(with, compiler, catalog, tx, walk)?,
		})),
		LogicalPlan::Conditional(mut node) => {
			node.then_branch = inject_bodies(node.then_branch, compiler, catalog, tx, walk)?;
			node.else_ifs = node
				.else_ifs
				.into_iter()
				.map(|branch| {
					Ok(ElseIfBranch {
						condition: branch.condition,
						then_branch: inject_bodies(
							branch.then_branch,
							compiler,
							catalog,
							tx,
							walk,
						)?,
					})
				})
				.collect::<Result<_, ValueError>>()?;
			node.else_branch = node
				.else_branch
				.map(|branch| inject_bodies(branch, compiler, catalog, tx, walk))
				.transpose()?;
			Ok(LogicalPlan::Conditional(node))
		}
		LogicalPlan::Loop(mut node) => {
			node.body = inject_bodies(node.body, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::Loop(node))
		}
		LogicalPlan::While(mut node) => {
			node.body = inject_bodies(node.body, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::While(node))
		}
		LogicalPlan::For(mut node) => {
			node.iterable = inject_plans(node.iterable, compiler, catalog, tx, walk)?;
			node.body = inject_bodies(node.body, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::For(node))
		}
		LogicalPlan::DefineFunction(mut node) => {
			node.body = inject_bodies(node.body, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::DefineFunction(node))
		}
		LogicalPlan::DefineClosure(mut node) => {
			node.body = inject_bodies(node.body, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::DefineClosure(node))
		}
		LogicalPlan::Return(mut node) => {
			node.value = match node.value {
				Some(ReturnValue::Statement(plans)) => {
					Some(ReturnValue::Statement(inject_plans(plans, compiler, catalog, tx, walk)?))
				}
				value => value,
			};
			Ok(LogicalPlan::Return(node))
		}
		LogicalPlan::JoinInner(mut node) => {
			node.subquery = inject_plans(node.subquery, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::JoinInner(node))
		}
		LogicalPlan::JoinLeft(mut node) => {
			node.subquery = inject_plans(node.subquery, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::JoinLeft(node))
		}
		LogicalPlan::JoinNatural(mut node) => {
			node.subquery = inject_plans(node.subquery, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::JoinNatural(node))
		}
		LogicalPlan::Lookup(mut node) => {
			node.subquery = inject_plans(node.subquery, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::Lookup(node))
		}
		LogicalPlan::InsertTable(mut node) => {
			node.source = inject_boxed(node.source, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertTable(node))
		}
		LogicalPlan::InsertRingBuffer(mut node) => {
			node.source = inject_boxed(node.source, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertRingBuffer(node))
		}
		LogicalPlan::InsertQueue(mut node) => {
			node.source = inject_boxed(node.source, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertQueue(node))
		}
		LogicalPlan::InsertDictionary(mut node) => {
			node.source = inject_boxed(node.source, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertDictionary(node))
		}
		LogicalPlan::InsertSeries(mut node) => {
			node.source = inject_boxed(node.source, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::InsertSeries(node))
		}
		LogicalPlan::ReturningScan(image) => {
			let mut steps = Vec::with_capacity(4);
			inject_returning_scan_with_policies(
				LogicalPlan::ReturningScan(image),
				&mut steps,
				compiler,
				catalog,
				tx,
				walk,
			)?;
			Ok(LogicalPlan::Pipeline(PipelineNode {
				steps,
			}))
		}
		LogicalPlan::Returning(mut node) => {
			node.post = inject_plans(node.post, compiler, catalog, tx, walk)?;
			node.pre = inject_returning(node.pre, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::Returning(node))
		}
		LogicalPlan::Update(mut node) => {
			node.input = inject_boxed(node.input, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::Update(node))
		}
		LogicalPlan::UpdateRingBuffer(mut node) => {
			node.input = inject_boxed(node.input, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::UpdateRingBuffer(node))
		}
		LogicalPlan::UpdateSeries(mut node) => {
			node.input = inject_boxed(node.input, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::UpdateSeries(node))
		}
		LogicalPlan::DeleteTable(mut node) => {
			node.input = inject_boxed(node.input, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::DeleteTable(node))
		}
		LogicalPlan::DeleteRingBuffer(mut node) => {
			node.input = inject_boxed(node.input, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::DeleteRingBuffer(node))
		}
		LogicalPlan::DeleteSeries(mut node) => {
			node.input = inject_boxed(node.input, compiler, catalog, tx, walk)?;
			node.returning = inject_returning(node.returning, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::DeleteSeries(node))
		}
		LogicalPlan::CreateDeferredView(mut node) => {
			let walk = walk.as_creator("deferred view");
			node.as_clause = inject_plans(node.as_clause, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::CreateDeferredView(node))
		}
		LogicalPlan::CreateTransactionalView(mut node) => {
			let walk = walk.as_creator("transactional view");
			node.as_clause = inject_plans(node.as_clause, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::CreateTransactionalView(node))
		}
		LogicalPlan::CreateDurableSubscription(mut node) => {
			let walk = walk.as_creator("durable subscription");
			node.as_clause = inject_plans(node.as_clause, compiler, catalog, tx, walk)?;
			Ok(LogicalPlan::CreateDurableSubscription(node))
		}
		LogicalPlan::CreateDeferredWindowedViewGroup(mut node) => {
			let walk = walk.as_creator("windowed view group");
			for member in &mut node.members {
				let as_clause = mem::replace(&mut member.as_clause, Vec::new());
				member.as_clause = inject_plans(as_clause, compiler, catalog, tx, walk)?;
			}
			Ok(LogicalPlan::CreateDeferredWindowedViewGroup(node))
		}
		plan @ LogicalPlan::Append(AppendNode {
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
		| LogicalPlan::DropPrimaryKey(_)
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

fn inject_returning(
	returning: Option<Vec<LogicalPlan>>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<Option<Vec<LogicalPlan>>, ValueError> {
	returning.map(|plans| inject_plans(plans, compiler, catalog, tx, walk)).transpose()
}

fn inject_returning_scan_with_policies(
	step: LogicalPlan,
	result: &mut Vec<LogicalPlan>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<(), ValueError> {
	let LogicalPlan::ReturningScan(image) = step else {
		unreachable!("inject_returning_scan_with_policies called with non-ReturningScan");
	};
	let source = image.source.clone();
	inject_read(LogicalPlan::ReturningScan(image), &source, result, compiler, catalog, tx, walk)
}

fn inject_bodies(
	bodies: Vec<Vec<LogicalPlan>>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<Vec<Vec<LogicalPlan>>, ValueError> {
	bodies.into_iter().map(|plans| inject_plans(plans, compiler, catalog, tx, walk)).collect()
}

fn inject_boxed(
	plan: Box<LogicalPlan>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<Box<LogicalPlan>, ValueError> {
	Ok(Box::new(inject_plan(*plan, compiler, catalog, tx, walk)?))
}

fn inject_scan_with_policies(
	step: LogicalPlan,
	result: &mut Vec<LogicalPlan>,
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	walk: Walk,
) -> Result<(), ValueError> {
	let LogicalPlan::SourceScan(scan) = step else {
		unreachable!("inject_scan_with_policies called with non-SourceScan");
	};
	let source = scan.source.clone();
	inject_read(LogicalPlan::SourceScan(scan), &source, result, compiler, catalog, tx, walk)
}
