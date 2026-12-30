// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod delete;
pub mod dispatch;
pub mod insert;
pub mod update;

use reifydb_model::{interface::resolved::object::ResolvedObject, internal_err};
use reifydb_rql_expression::Expression;
use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::{
	logical::{
		LogicalPlan, MapNode, ScanPolicy,
		returning::{ReturningNode, ReturningScanNode},
	},
	nodes::ImageHalf,
};
use reifydb_rql_syntax::ast::{ast::Ast, identifier::UnresolvedObjectIdentifier};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, reserved::reject_reserved_output_names, resolver, resolver::ResolvedSource};

pub(crate) fn compile_returning_clause(returning: Option<Vec<Ast>>) -> Result<Option<Vec<Expression>>, ValueError> {
	let Some(returning_asts) = returning else {
		return Ok(None);
	};
	let mut exprs = Vec::with_capacity(returning_asts.len());
	for ast_node in returning_asts {
		exprs.push(ExpressionCompiler::compile_projection(ast_node)?);
	}
	reject_reserved_output_names(&exprs)?;
	Ok(Some(exprs))
}

impl Compiler {
	pub(crate) fn compile_returning_pipeline(
		&self,
		returning: Option<Vec<Expression>>,
		target: &UnresolvedObjectIdentifier,
		tx: &mut Transaction<'_>,
	) -> Result<Option<Vec<LogicalPlan>>, ValueError> {
		let Some(expressions) = returning else {
			return Ok(None);
		};
		let source = match resolver::resolve_unresolved_source(&self.catalog, tx, target)? {
			ResolvedSource::Object(source) => source,
			ResolvedSource::Remote {
				remote_name,
				..
			} => return internal_err!("RETURNING on remote object {} has no images", remote_name),
		};
		let names_pre = expressions.iter().any(|expression| {
			expression.exists(
				|node| matches!(node, Expression::Column(column) if column.0.name.text().starts_with("pre_")),
			)
		});
		let pre = names_pre.then(|| self.returning_half(&source, ImageHalf::Pre));
		let mut steps = Vec::with_capacity(2);
		steps.push(LogicalPlan::Returning(ReturningNode {
			post: self.returning_half(&source, ImageHalf::Post),
			pre,
		}));
		steps.push(LogicalPlan::Map(MapNode {
			map: expressions,
		}));
		Ok(Some(steps))
	}

	fn returning_half(&self, source: &ResolvedObject, half: ImageHalf) -> Vec<LogicalPlan> {
		let mut steps = Vec::with_capacity(1);
		steps.push(LogicalPlan::ReturningScan(ReturningScanNode {
			source: source.clone(),
			half,
			policy: ScanPolicy::Pending,
		}));
		steps
	}
}
