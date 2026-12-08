// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::view::Row;
use reifydb_core::internal_error;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{error::ValueError, value::column_view::ColumnView};

use crate::{
	expression::context::EvalContext,
	tree::{Kind, Layout, Plan, Ready, ResolvedExpr, Tree, cell::Sink},
};

enum Output<'r> {
	Done((FieldRef, ArrayRef)),
	Rows {
		tree: &'r Tree,
		views: Vec<ColumnView<'r>>,
		sink: Sink,
		statement: &'r StatementContext,
	},
}

fn row_count(ctx: &EvalContext) -> usize {
	let rows = match ctx.batch.num_columns() {
		0 => ctx.row_count,
		_ => ctx.batch.num_rows(),
	};
	match ctx.take {
		Some(take) if take < rows => take,
		_ => rows,
	}
}

impl ResolvedExpr {
	pub fn evaluate_each(
		ctx: &EvalContext,
		expressions: &[&ResolvedExpr],
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let pairs: Vec<(&ResolvedExpr, &EvalContext)> =
			expressions.iter().map(|expression| (*expression, ctx)).collect();
		Self::evaluate_each_in(&pairs)
	}

	pub fn evaluate_each_in(
		pairs: &[(&ResolvedExpr, &EvalContext)],
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let Some((_, first)) = pairs.first() else {
			return Ok(Vec::new());
		};
		let rows = row_count(first);
		if let Some((_, other)) = pairs.iter().find(|(_, ctx)| row_count(ctx) != rows) {
			return Err(internal_error!(
				"expressions evaluated together must share a row count, got {} and {}",
				rows,
				row_count(other)
			));
		}
		let readies: Vec<Arc<Ready>> = pairs.iter().map(|(expression, ctx)| expression.ready(ctx)).collect();
		let mut outputs = Vec::with_capacity(readies.len());
		for (ready, (_, ctx)) in readies.iter().zip(pairs) {
			outputs.push(match &ready.plan {
				Plan::Failed(diagnostic) => return Err(ValueError(diagnostic.clone())),
				Plan::Tree(tree) => match (&tree.root.kind, tree.reads.as_slice()) {
					(Kind::Slot(_), [index]) => {
						let array = ctx.batch.column(*index);
						let array = match rows < array.len() {
							true => array.slice(0, rows),
							false => array.clone(),
						};
						Output::Done((tree.field().clone(), array))
					}
					_ => Output::Rows {
						tree,
						views: tree
							.reads
							.iter()
							.map(|index| {
								ColumnView::try_from((
									ctx.batch.column(*index),
									ctx.batch.schema_ref().field(*index),
								))
							})
							.collect::<Result<Vec<_>, ValueError>>()?,
						sink: Sink::new(&tree.root.shape, rows),
						statement: ctx.statement,
					},
				},
			});
		}
		for index in 0..rows {
			for output in &mut outputs {
				if let Output::Rows {
					tree,
					views,
					sink,
					statement,
				} = output
				{
					let row = Row::new(
						Default::default(),
						views.iter().map(|view| view.get_value(index)).collect(),
					);
					sink.push(tree.eval(&row, statement)?)?;
				}
			}
		}
		let mut columns = Vec::with_capacity(outputs.len());
		for output in outputs {
			columns.push(match output {
				Output::Done(column) => column,
				Output::Rows {
					tree,
					sink,
					..
				} => {
					let column = sink.finish(tree.field());
					if !Arc::ptr_eq(&column.0, tree.field()) {
						return Err(internal_error!(
							"expression {} built {} where its type is {}",
							tree.field().name(),
							column.1.data_type(),
							tree.field().data_type()
						));
					}
					column
				}
			});
		}
		Ok(columns)
	}
}

impl ResolvedExpr {
	pub fn bind_field(&self, layout: &Layout, ctx: &EvalContext) -> Result<FieldRef, ValueError> {
		Ok(Tree::resolve(&self.expression, layout, ctx)?.field().clone())
	}
}
