// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::RowLayout,
	view::{OVERLAY_INLINE_CAP, Row, RowSlot},
};
use reifydb_model::{error::diagnostic::query::condition_not_boolean, interface::catalog::flow::OperatorId};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error,
	error::ValueError,
	value::{Value, system_columns::SystemColumn, value_type::ValueType},
};
use smallvec::SmallVec;

use crate::{context::FlowContext, error::FlowGraphError};

pub mod append;
pub(crate) mod dictionary;
pub mod extend;
pub mod filter;
pub mod map;
pub mod parameters;
pub mod sink;
pub mod sort;
pub mod source;

const FORWARDED_SYSTEM_COLUMNS: [SystemColumn; 4] =
	[SystemColumn::RowNumbers, SystemColumn::Time, SystemColumn::CommitVersion, SystemColumn::Sequence];

pub fn layout_context<'a>(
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
		target: None,
		take: None,
	}
}

pub fn check_expressions(
	typing: Option<&RowLayout>,
	expressions: &[Expression],
	ctx: &EvalContext,
) -> Result<(), ValueError> {
	let Some(typing) = typing else {
		return Ok(());
	};
	for expression in expressions {
		RowExpr::bind(expression, typing, ctx)?.field_type()?;
	}
	Ok(())
}

pub fn check_conditions(
	typing: Option<&RowLayout>,
	conditions: &[Expression],
	ctx: &EvalContext,
) -> Result<(), ValueError> {
	let Some(typing) = typing else {
		return Ok(());
	};
	for condition in conditions {
		let found = RowExpr::bind(condition, typing, ctx)?.field_type()?.value_type;
		if !matches!(found, ValueType::Bool | ValueType::Any) {
			return Err(error!(condition_not_boolean(condition.full_fragment_owned(), found)));
		}
	}
	Ok(())
}

pub(crate) fn parent_input_layout(
	parent: Option<&RowLayout>,
	system: &[SystemColumn],
) -> Result<Option<RowLayout>, ValueError> {
	parent.map(|layout| layout.clone().with_system_columns(system.iter().copied())).transpose()
}

pub(crate) fn typing_layout(
	decoded: Option<&RowLayout>,
	parent: Option<&RowLayout>,
	system: &[SystemColumn],
) -> Result<Option<RowLayout>, ValueError> {
	let decoded = match (decoded, parent) {
		(Some(decoded), _) => Some(decoded.clone()),
		(None, Some(parent)) => Some(source::decoded_types(parent)?),
		(None, None) => None,
	};
	parent_input_layout(decoded.as_ref(), system)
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
