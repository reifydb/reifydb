// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_schema::{Field, FieldRef, Schema};
use reifydb_codec::row::view::{OVERLAY_INLINE_CAP, Row, RowSlot};
use reifydb_core::{
	expression::{Expression, name::display_label},
	interface::evaluate::TargetColumn,
	internal_error,
	value::column::arith::length_mismatch,
};
use reifydb_evaluate::{
	expression::context::EvalContext,
	stack::SymbolTable,
	tree::{Layout, ResolvedExpr, Tree, typed::TypedTree},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		column_view::ColumnView,
		identity::IdentityId,
		system_columns::SystemColumn,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};
use smallvec::SmallVec;

use crate::vm::volcano::border::collect_batch;

#[derive(Clone, Debug, PartialEq)]
pub struct LayoutColumn {
	pub name: String,
	pub field_type: FieldType,
	pub slot: RowSlot,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowLayout {
	columns: Vec<LayoutColumn>,
}

pub(crate) static NO_COLUMNS: RowLayout = RowLayout::empty();

impl RowLayout {
	pub const fn empty() -> Self {
		Self {
			columns: Vec::new(),
		}
	}

	pub fn new(columns: Vec<LayoutColumn>) -> Self {
		Self {
			columns,
		}
	}

	pub fn overlay(columns: impl IntoIterator<Item = (String, FieldType)>) -> Result<Self, ValueError> {
		let columns = columns
			.into_iter()
			.enumerate()
			.map(|(index, (name, field_type))| {
				Ok(LayoutColumn {
					name,
					field_type,
					slot: RowSlot::Overlay(overlay_index(index)?),
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			columns,
		})
	}

	pub fn columns(&self) -> &[LayoutColumn] {
		&self.columns
	}

	pub fn is_empty(&self) -> bool {
		self.columns.is_empty()
	}

	pub fn position(&self, name: &str) -> Option<usize> {
		self.columns.iter().position(|column| column.name == name)
	}

	pub fn user_columns(&self) -> impl Iterator<Item = &LayoutColumn> {
		self.columns.iter().filter(|column| SystemColumn::from_name(&column.name).is_none())
	}

	pub fn values(&self, row: &Row) -> SmallVec<[Value; OVERLAY_INLINE_CAP]> {
		self.columns.iter().map(|column| row.value(column.slot)).collect()
	}

	pub fn bind_layout(&self) -> Layout {
		let fields: Vec<Field> =
			self.columns.iter().map(|column| to_field(&column.name, &column.field_type)).collect();
		Layout::of(Arc::new(Schema::new(fields)))
	}
}

pub fn overlay_row(values: impl IntoIterator<Item = Value>) -> Row {
	Row::new(SmallVec::new(), values.into_iter().collect())
}

pub(crate) fn overlay_index(index: usize) -> Result<u16, ValueError> {
	u16::try_from(index).map_err(|_| internal_error!("overlay index {} is past what a row slot can name", index))
}

pub(crate) struct RowExpr {
	plan: RowPlan,
	reads: Vec<RowSlot>,
	typed: Option<TypedTree>,
}

enum RowPlan {
	Tree(Tree),
	Nested(Box<Nested>),
}

struct Nested {
	resolved: ResolvedExpr,
	field: FieldRef,
	layout: RowLayout,
	fragment: Fragment,
	target: Option<TargetColumn>,
	params: Params,
	symbols: SymbolTable,
	routines: Routines,
	runtime_context: RuntimeContext,
	identity: IdentityId,
}

impl RowExpr {
	pub(crate) fn bind(expression: &Expression, layout: &RowLayout, ctx: &EvalContext) -> Result<Self, ValueError> {
		let bind_layout = layout.bind_layout();
		let tree = match Tree::resolve(expression, &bind_layout, ctx) {
			Ok(tree) => tree,
			Err(error) => {
				let resolved = ResolvedExpr::new(expression.clone(), "volcano");
				let field = match resolved.bind_field(&bind_layout, ctx) {
					Ok(field) => field,
					Err(_) => return Err(error),
				};
				return Ok(Self {
					reads: layout.columns().iter().map(|column| column.slot).collect(),
					typed: None,
					plan: RowPlan::Nested(Box::new(Nested {
						resolved,
						field,
						layout: RowLayout::overlay(layout.columns().iter().map(|column| {
							(column.name.clone(), column.field_type.clone())
						}))?,
						fragment: display_label(expression),
						target: ctx.target.clone(),
						params: ctx.params.clone(),
						symbols: ctx.symbols.clone(),
						routines: ctx.routines.clone(),
						runtime_context: ctx.runtime_context.clone(),
						identity: ctx.identity,
					})),
				});
			}
		};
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
			plan: RowPlan::Tree(tree),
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
		let read = overlay_row(self.reads.iter().map(|slot| row.value(*slot)));
		match &self.plan {
			RowPlan::Tree(tree) => tree.eval(&read, statement),
			RowPlan::Nested(nested) => nested.eval(read, statement),
		}
	}

	fn field(&self) -> &FieldRef {
		match &self.plan {
			RowPlan::Tree(tree) => tree.field(),
			RowPlan::Nested(nested) => &nested.field,
		}
	}
}

impl Nested {
	fn eval(&self, read: Row, statement: &StatementContext) -> Result<Value, ValueError> {
		let ctx = EvalContext {
			target: self.target.clone(),
			batch: collect_batch(&self.layout, &[read])?,
			row_count: 1,
			take: None,
			params: &self.params,
			symbols: &self.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement,
			identity: self.identity,
		};
		let (field, array) = self.resolved.evaluate(&ctx)?;
		if array.len() != 1 {
			return Err(length_mismatch(array.len(), 1, &self.fragment));
		}
		let (built, declared) = (from_field(&field)?.value_type, from_field(&self.field)?.value_type);
		if built.as_ref().map(ValueType::inner_type) != declared.as_ref().map(ValueType::inner_type) {
			return Err(internal_error!(
				"expression {} built {:?} where its type is {:?}",
				self.field.name(),
				built,
				declared
			));
		}
		Ok(ColumnView::try_from(&(field, array))?.get_value(0))
	}
}
