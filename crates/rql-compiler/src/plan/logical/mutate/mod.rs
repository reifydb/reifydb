// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod delete;
pub mod dispatch;
pub mod insert;
pub(crate) mod node;
pub mod update;

use bumpalo::collections::Vec as BumpVec;
use reifydb_core::{interface::resolved::object::ResolvedObject, internal_err};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::nodes::ImageHalf;
use reifydb_rql_syntax::ast::{ast::Ast, identifier::UnresolvedObjectIdentifier};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{
		Compiler, LogicalPlan, MapNode, ScanPolicy,
		reserved::reject_reserved_output_names,
		resolver::{self, ResolvedSource},
		returning::{ReturningNode, ReturningScanNode},
	},
};

pub(crate) fn compile_returning_clause<'bump>(
	returning: Option<Vec<Ast<'bump>>>,
) -> Result<Option<Vec<Expression>>, ValueError> {
	let Some(returning_asts) = returning else {
		return Ok(None);
	};
	let mut exprs = Vec::with_capacity(returning_asts.len());
	for ast_node in returning_asts {
		exprs.push(ExpressionCompiler::compile(ast_node)?);
	}
	reject_reserved_output_names(&exprs)?;
	Ok(Some(exprs))
}

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_returning_pipeline(
		&self,
		returning: Option<Vec<Expression>>,
		target: &UnresolvedObjectIdentifier<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<Option<BumpVec<'bump, LogicalPlan<'bump>>>, ValueError> {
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
		let mut steps = BumpVec::with_capacity_in(2, self.bump);
		steps.push(LogicalPlan::Returning(ReturningNode {
			post: self.returning_half(&source, ImageHalf::Post),
			pre,
		}));
		steps.push(LogicalPlan::Map(MapNode {
			map: expressions,
			rql: String::new(),
		}));
		Ok(Some(steps))
	}

	fn returning_half(&self, source: &ResolvedObject, half: ImageHalf) -> BumpVec<'bump, LogicalPlan<'bump>> {
		let mut steps = BumpVec::with_capacity_in(1, self.bump);
		steps.push(LogicalPlan::ReturningScan(ReturningScanNode {
			source: source.clone(),
			half,
			policy: ScanPolicy::Pending,
		}));
		steps
	}
}
