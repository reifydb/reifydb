// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use reifydb_codec::row::{
	layout::RowLayout,
	view::{OVERLAY_INLINE_CAP, Row, RowSlot},
};
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{BatchChange, Change},
	},
	internal_error,
	value::batch::empty_batch,
};
use reifydb_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_routine_abi::{registry::Routines, value_call::from_batch_change};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	value::{Value, system_columns::SystemColumn},
};
use smallvec::SmallVec;

use crate::{context::FlowContext, error::FlowGraphError};

pub mod append;
pub(crate) mod dictionary;
pub mod extend;
pub mod filter;
pub mod map;
pub mod sink;
pub mod sort;
pub mod source;

const FORWARDED_SYSTEM_COLUMNS: [SystemColumn; 6] = [
	SystemColumn::RowNumbers,
	SystemColumn::CreatedAt,
	SystemColumn::UpdatedAt,
	SystemColumn::Time,
	SystemColumn::CommitVersion,
	SystemColumn::Sequence,
];

pub fn schema_context<'a>(
	parent: Option<&SchemaRef>,
	routines: &'a Routines,
	runtime_context: &'a RuntimeContext,
	ctx: &'a FlowContext,
	statement: &'a StatementContext,
) -> EvalContext<'a> {
	EvalContext {
		params: &ctx.params,
		symbols: &ctx.symbols,
		routines,
		runtime_context,
		statement,
		identity: ctx.identity,
		batch: parent.map(|parent| RecordBatch::new_empty(parent.clone())).unwrap_or_else(empty_batch),
		row_count: 1,
		target: None,
		take: None,
	}
}

pub fn rows_change(change: BatchChange, layout: Option<RowLayout>) -> Result<Change, ValueError> {
	match layout {
		Some(layout) => from_batch_change(change, &layout),
		None if change.diffs.is_empty() => Ok(Change {
			origin: change.origin,
			diffs: Default::default(),
			version: change.version,
			changed_at: change.changed_at,
		}),
		None => Err(internal_error!("rows from {:?} have no output layout", change.origin)),
	}
}

pub(crate) fn schema_input_layout(
	parent: Option<&SchemaRef>,
	system: &[SystemColumn],
) -> Result<Option<RowLayout>, ValueError> {
	match parent {
		Some(schema) => Ok(Some(RowLayout::from_schema(schema)?.with_system_columns(system.iter().copied())?)),
		None => Ok(None),
	}
}

pub(crate) fn forwarded(system: &[SystemColumn]) -> Vec<SystemColumn> {
	system.iter().copied().filter(|column| FORWARDED_SYSTEM_COLUMNS.contains(column)).collect()
}

pub fn first_input(inputs: &[OperatorId]) -> Result<OperatorId, ValueError> {
	inputs.first().copied().ok_or_else(|| ValueError::from(FlowGraphError::MissingInputEdge))
}

pub(crate) fn project_rows(
	layout: &RowLayout,
	rows: &[Row],
	bound: &[Row],
	exprs: &[RowExpr],
	keep_user: bool,
	system: &[SystemColumn],
	statement: &StatementContext,
) -> Result<Vec<Row>, ValueError> {
	let user: Vec<RowSlot> = match keep_user {
		true => layout.user_columns().map(|column| column.slot).collect(),
		false => Vec::new(),
	};
	let stamps: Vec<(Option<RowSlot>, SystemColumn)> = system
		.iter()
		.map(|column| {
			(
				layout.columns()
					.iter()
					.find(|found| found.name == column.name())
					.map(|found| found.slot),
				*column,
			)
		})
		.collect();
	rows.iter()
		.zip(bound)
		.map(|(row, extended)| {
			let mut values: SmallVec<[Value; OVERLAY_INLINE_CAP]> =
				SmallVec::with_capacity(user.len() + exprs.len() + stamps.len());
			values.extend(user.iter().map(|slot| row.value(*slot)));
			for expr in exprs {
				values.push(expr.eval(extended, statement)?);
			}
			values.extend(stamps.iter().map(|(slot, column)| match slot {
				Some(slot) => row.value(*slot),
				None => Value::none_of(column.ty()),
			}));
			Ok(Row::new(SmallVec::new(), values))
		})
		.collect()
}
