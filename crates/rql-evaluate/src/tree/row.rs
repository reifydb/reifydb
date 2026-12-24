// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_model::internal_error;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::field::FieldType},
};
use smallvec::SmallVec;

use crate::{
	expression::context::EvalContext,
	tree::{Layout, Tree, typed::TypedTree},
};

pub fn overlay_row(values: impl IntoIterator<Item = Value>) -> Row {
	Row::new(SmallVec::new(), values.into_iter().collect())
}

pub fn eval_constant(expression: &Expression, ctx: &EvalContext) -> Result<(FieldType, Value), ValueError> {
	let expr = RowExpr::bind(expression, &RowLayout::empty(), ctx)?;
	Ok((expr.field_type()?, expr.eval(&overlay_row([]), ctx.statement)?))
}

pub struct RowExpr {
	tree: Tree,
	reads: Vec<RowSlot>,
	typed: Option<TypedTree>,
}

impl RowExpr {
	pub fn bind(expression: &Expression, layout: &RowLayout, ctx: &EvalContext) -> Result<Self, ValueError> {
		let tree = Tree::resolve(expression, &Layout::of(layout), ctx)?;
		let reads = tree
			.reads()
			.iter()
			.map(|index| match layout.columns().get(*index) {
				Some(column) => Ok(column.slot),
				None => Err(internal_error!(
					"expression reads column {} of a {} column layout",
					index,
					layout.columns().len()
				)),
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			typed: tree.typed(&reads),
			tree,
			reads,
		})
	}

	pub fn name(&self) -> &str {
		self.tree.name()
	}

	pub fn field_type(&self) -> Result<FieldType, ValueError> {
		self.tree.field_type()
	}

	pub fn eval(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
		if let Some(typed) = &self.typed {
			return typed.eval(row);
		}
		self.tree.eval(&overlay_row(self.reads.iter().map(|slot| row.value(*slot))), statement)
	}
}
