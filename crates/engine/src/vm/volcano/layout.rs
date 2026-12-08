// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_schema::{Field, FieldRef, Schema};
use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{expression::Expression, internal_error};
use reifydb_evaluate::{
	expression::context::EvalContext,
	tree::{Layout, Tree, typed::TypedTree},
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::field::{FieldType, from_field, to_field},
	},
};
use smallvec::SmallVec;

pub(crate) static NO_COLUMNS: RowLayout = RowLayout::empty();

pub(crate) fn bind_layout(layout: &RowLayout) -> Layout {
	let fields: Vec<Field> =
		layout.columns().iter().map(|column| to_field(&column.name, &column.field_type)).collect();
	Layout::of(Arc::new(Schema::new(fields)))
}

pub fn overlay_row(values: impl IntoIterator<Item = Value>) -> Row {
	Row::new(SmallVec::new(), values.into_iter().collect())
}

pub(crate) struct RowExpr {
	tree: Tree,
	reads: Vec<RowSlot>,
	typed: Option<TypedTree>,
}

impl RowExpr {
	pub(crate) fn bind(expression: &Expression, layout: &RowLayout, ctx: &EvalContext) -> Result<Self, ValueError> {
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

	pub(crate) fn name(&self) -> &str {
		self.field().name()
	}

	pub(crate) fn field_type(&self) -> Result<FieldType, ValueError> {
		from_field(self.field())
	}

	pub(crate) fn eval(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
		if let Some(typed) = &self.typed {
			return typed.eval(row);
		}
		self.tree.eval(&overlay_row(self.reads.iter().map(|slot| row.value(*slot))), statement)
	}

	fn field(&self) -> &FieldRef {
		self.tree.field()
	}
}
