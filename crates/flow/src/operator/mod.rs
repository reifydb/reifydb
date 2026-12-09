// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{FieldRef, SchemaRef};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	value::batch::{batch, empty_batch},
};
use reifydb_evaluate::expression::context::EvalContext;
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	value::system_columns::{SystemColumn, is_system_field, keep_system_columns},
};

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

pub(crate) fn forwarded(system: &[SystemColumn]) -> Vec<SystemColumn> {
	system.iter().copied().filter(|column| FORWARDED_SYSTEM_COLUMNS.contains(column)).collect()
}

pub(crate) fn forward_system_columns(batch: &RecordBatch) -> Result<RecordBatch, ValueError> {
	keep_system_columns(batch, &FORWARDED_SYSTEM_COLUMNS)
}

pub fn with_system_columns_of(
	mut columns: Vec<(FieldRef, ArrayRef)>,
	from: &RecordBatch,
) -> Result<RecordBatch, ValueError> {
	columns.extend(from
		.schema_ref()
		.fields()
		.iter()
		.zip(from.columns())
		.filter(|(field, _)| is_system_field(field))
		.map(|(field, array)| (field.clone(), array.clone())));
	batch(columns)
}

pub fn first_input(inputs: &[OperatorId]) -> Result<OperatorId, ValueError> {
	inputs.first().copied().ok_or_else(|| ValueError::from(FlowGraphError::MissingInputEdge))
}
