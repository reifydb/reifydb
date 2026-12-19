// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::{
	ast::{
		Ast,
		dml::AstUpdate,
		query::{AstFrom, AstPatch},
	},
	identifier::{
		MaybeQualifiedRingBufferIdentifier, MaybeQualifiedSeriesIdentifier, MaybeQualifiedTableIdentifier,
		UnresolvedObjectIdentifier,
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	error::RqlError,
	expression::ExpressionCompiler,
	plan::{
		logical::{
			Compiler, FilterNode, LogicalPlan, PipelineNode,
			mutate::{
				compile_returning_clause,
				node::{UpdateRingBufferNode, UpdateSeriesNode, UpdateTableNode},
			},
		},
		view_not_writable,
	},
};

impl Compiler {
	pub(crate) fn compile_update(
		&self,
		ast: AstUpdate,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let AstUpdate {
			token,
			target,
			assignments,
			filter,
			take,
			returning,
		} = ast;
		let returning = compile_returning_clause(returning)?;
		let returning = self.compile_returning_pipeline(returning, &target, tx)?;
		let from_plan = self.compile_update_from(token.clone(), target.clone(), tx)?;
		let filter_plan = compile_update_filter(filter)?;
		let patch_plan = self.compile_update_patch(token, assignments)?;
		let take_plan = self.compile_optional_take(take)?;
		let pipeline = self.assemble_update_pipeline(from_plan, filter_plan, take_plan, patch_plan);
		self.wrap_update_target(target, pipeline, returning, tx)
	}

	#[inline]
	fn compile_update_from(
		&self,
		token: Fragment,
		target: UnresolvedObjectIdentifier,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let from_ast = AstFrom::Source {
			token,
			source: target,
			index_name: None,
		};
		self.compile_from(from_ast, tx)
	}

	#[inline]
	fn compile_update_patch(&self, token: Fragment, assignments: Vec<Ast>) -> Result<LogicalPlan, ValueError> {
		let patch_ast = AstPatch {
			token,
			assignments,
			rql: Fragment::None,
		};
		self.compile_patch(patch_ast)
	}

	#[inline]
	pub(crate) fn compile_optional_take(&self, take: Option<Box<Ast>>) -> Result<Option<LogicalPlan>, ValueError> {
		let Some(take_box) = take else {
			return Ok(None);
		};
		let take_ast = match *take_box {
			Ast::Take(t) => t,
			_ => unreachable!("take should always be Ast::Take"),
		};
		Ok(Some(self.compile_take(take_ast)?))
	}

	fn assemble_update_pipeline(
		&self,
		from_plan: LogicalPlan,
		filter_plan: LogicalPlan,
		take_plan: Option<LogicalPlan>,
		patch_plan: LogicalPlan,
	) -> LogicalPlan {
		let capacity = if take_plan.is_some() {
			4
		} else {
			3
		};
		let mut steps = Vec::with_capacity(capacity);
		steps.push(from_plan);
		steps.push(filter_plan);
		if let Some(take) = take_plan {
			steps.push(take);
		}
		steps.push(patch_plan);
		LogicalPlan::Pipeline(PipelineNode {
			steps,
		})
	}

	fn wrap_update_target(
		&self,
		target: UnresolvedObjectIdentifier,
		pipeline: LogicalPlan,
		returning: Option<Vec<LogicalPlan>>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let target_name = target.name.text();
		let name = target.name.clone();
		let namespace = target.namespace;
		let ns_segments: Vec<&str> = namespace.iter().map(|n| n.text()).collect();

		let Some(ns) = self.catalog.find_namespace_by_segments(tx, &ns_segments)? else {
			return Ok(self.update_table_node(name, namespace, pipeline, returning));
		};
		let namespace_id = ns.id();

		if self.catalog.find_queue_by_name(tx, namespace_id, target_name)?.is_some() {
			if let Some(refusal) =
				view_not_writable(&self.catalog, tx, &ns, target_name, "UPDATE", name.to_owned())?
			{
				return Err(refusal);
			}
			return Err(RqlError::QueueImmutable {
				fragment: name.to_owned(),
			}
			.into());
		}

		if self.catalog.find_ringbuffer_by_name(tx, namespace_id, target_name)?.is_some() {
			let mut t = MaybeQualifiedRingBufferIdentifier::new(name);
			if !namespace.is_empty() {
				t = t.with_namespace(namespace);
			}
			return Ok(LogicalPlan::UpdateRingBuffer(UpdateRingBufferNode {
				target: t,
				input: Box::new(pipeline),
				returning,
			}));
		}
		if self.catalog.find_series_by_name(tx, namespace_id, target_name)?.is_some() {
			let mut t = MaybeQualifiedSeriesIdentifier::new(name);
			if !namespace.is_empty() {
				t = t.with_namespace(namespace);
			}
			return Ok(LogicalPlan::UpdateSeries(UpdateSeriesNode {
				target: t,
				input: Box::new(pipeline),
				returning,
			}));
		}
		Ok(self.update_table_node(name, namespace, pipeline, returning))
	}

	#[inline]
	fn update_table_node(
		&self,
		name: Fragment,
		namespace: Vec<Fragment>,
		pipeline: LogicalPlan,
		returning: Option<Vec<LogicalPlan>>,
	) -> LogicalPlan {
		let mut target = MaybeQualifiedTableIdentifier::new(name);
		if !namespace.is_empty() {
			target = target.with_namespace(namespace);
		}
		LogicalPlan::Update(UpdateTableNode {
			target,
			input: Box::new(pipeline),
			returning,
		})
	}
}

#[inline]
fn compile_update_filter(filter: Box<Ast>) -> Result<LogicalPlan, ValueError> {
	let filter_ast = match *filter {
		Ast::Filter(f) => f,
		_ => unreachable!("filter should always be Ast::Filter"),
	};
	Ok(LogicalPlan::Filter(FilterNode {
		condition: ExpressionCompiler::compile(*filter_ast.node)?,
		rql: filter_ast.rql.to_string(),
	}))
}
