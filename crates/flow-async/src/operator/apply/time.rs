// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow::error::FlowOperatorError;
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::ChangeOrigin},
	internal_err, internal_error,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, row_number::RowNumber, system_columns::SystemColumn},
};

pub(crate) fn refuse_untimed(layout: &RowLayout, rows: &[Row], operator: OperatorId) -> Result<(), ValueError> {
	if rows.is_empty() {
		return Ok(());
	}
	let read = rows_layout(layout, rows)?;
	let slot = |column: SystemColumn| {
		read.columns().iter().find(|found| found.name == column.name()).map(|found| found.slot)
	};
	let (time, number) = (slot(SystemColumn::Time), slot(SystemColumn::RowNumbers));
	for row in rows {
		if matches!(time.map(|slot| row.value(slot)), Some(Value::DateTime(_))) {
			continue;
		}
		let row = match number.map(|slot| row.value(slot)) {
			Some(Value::Uint64(number)) => RowNumber(number),
			other => return internal_err!("an apply output row carries no row number: {:?}", other),
		};
		return Err(FlowOperatorError::RowWithoutTime {
			operator,
			row,
		}
		.into());
	}
	Ok(())
}

pub(crate) fn kept_rows(
	layout: &RowLayout,
	rows: &[Row],
	first_admitted: DateTime,
	sender: &ChangeOrigin,
) -> Result<Vec<usize>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let Some(slot) = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::Time.name())
		.map(|column| column.slot)
	else {
		return match rows.is_empty() {
			true => Ok(Vec::new()),
			false => Err(untimed(&layout, rows, 0, sender)),
		};
	};
	let mut kept = Vec::with_capacity(rows.len());
	for (index, row) in rows.iter().enumerate() {
		match row.value(slot) {
			Value::DateTime(at) if at >= first_admitted => kept.push(index),
			Value::DateTime(_) => {}
			_ => return Err(untimed(&layout, rows, index, sender)),
		}
	}
	Ok(kept)
}

fn untimed(layout: &RowLayout, rows: &[Row], index: usize, sender: &ChangeOrigin) -> ValueError {
	let number = layout
		.columns()
		.iter()
		.find(|column| column.name == SystemColumn::RowNumbers.name())
		.map(|column| rows[index].value(column.slot));
	let row = match number {
		Some(Value::Uint64(number)) => RowNumber(number),
		other => return internal_error!("an apply input row carries no row number: {:?}", other),
	};
	match sender {
		ChangeOrigin::Flow(operator) => FlowOperatorError::RowWithoutTime {
			operator: *operator,
			row,
		}
		.into(),
		ChangeOrigin::Object(source) => {
			internal_error!("source {:?} delivered row {} without #time", source, row)
		}
	}
}
