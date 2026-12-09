// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_schema::{Field, FieldRef, Schema};
use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{expression::Expression, internal_error};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::field::{FieldType, from_field, to_field},
	},
};
use smallvec::SmallVec;

use crate::{
	expression::context::EvalContext,
	tree::{Layout, Tree, typed::TypedTree},
};

pub fn bind_layout(layout: &RowLayout) -> Layout {
	let fields: Vec<Field> =
		layout.columns().iter().map(|column| to_field(&column.name, &column.field_type)).collect();
	Layout::of(Arc::new(Schema::new(fields)))
}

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
		let tree = Tree::resolve(expression, &bind_layout(layout), ctx)?;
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
		self.field().name()
	}

	pub fn field_type(&self) -> Result<FieldType, ValueError> {
		from_field(self.field())
	}

	pub fn eval(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
		if let Some(typed) = &self.typed {
			return typed.eval(row);
		}
		self.tree.eval(&overlay_row(self.reads.iter().map(|slot| row.value(*slot))), statement)
	}

	fn field(&self) -> &FieldRef {
		self.tree.field()
	}
}
