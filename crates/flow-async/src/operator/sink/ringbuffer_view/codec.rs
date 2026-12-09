// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::RowLayout,
	operator::state::{decode, encode},
	pod::EncodedPodRow,
	ringbuffer::EncodedRingBufferRow,
	view::Row,
};
use reifydb_core::internal_error;
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::{
	error::ValueError,
	value::{Value, system_columns::SystemColumn},
};

use crate::error::FlowAsyncError;

pub(crate) fn encode_u64(value: u64, state: &'static str) -> Result<EncodedPodRow, ValueError> {
	encode(&value).map_err(|e| {
		ValueError::from(FlowAsyncError::Encode {
			state,
			cause: e.to_string(),
		})
	})
}

pub(crate) fn decode_u64(row: &EncodedPodRow, state: &'static str) -> Result<u64, ValueError> {
	decode(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state,
			cause: e.to_string(),
		})
	})
}

pub(crate) fn encode_i64(value: i64, state: &'static str) -> Result<EncodedPodRow, ValueError> {
	encode(&value).map_err(|e| {
		ValueError::from(FlowAsyncError::Encode {
			state,
			cause: e.to_string(),
		})
	})
}

pub(crate) fn decode_i64(row: &EncodedPodRow, state: &'static str) -> Result<i64, ValueError> {
	decode(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state,
			cause: e.to_string(),
		})
	})
}

pub(crate) fn sequence_ordered_runs(layout: &RowLayout, batches: &[Vec<Row>]) -> Result<Vec<Vec<Row>>, ValueError> {
	let mut by_sequence: Vec<Option<Vec<u64>>> = Vec::with_capacity(batches.len());
	for rows in batches {
		by_sequence.push(stamps_of(layout, rows, SystemColumn::Sequence)?);
	}
	let keyed: Vec<Vec<u64>> = match by_sequence.iter().all(Option::is_some) {
		true => by_sequence.into_iter().flatten().collect(),
		false => {
			let mut by_row = Vec::with_capacity(batches.len());
			for rows in batches {
				by_row.push(stamps_of(layout, rows, SystemColumn::RowNumbers)?.ok_or_else(|| {
					internal_error!("system column {} is missing", SystemColumn::RowNumbers.name())
				})?);
			}
			by_row
		}
	};
	let mut rows: Vec<(u64, usize, usize)> = Vec::new();
	for (batch_idx, keys) in keyed.iter().enumerate() {
		rows.extend(keys.iter().enumerate().map(|(row_idx, &key)| (key, batch_idx, row_idx)));
	}
	rows.sort_by_key(|&(key, _, _)| key);
	let mut runs = Vec::new();
	let mut start = 0;
	while start < rows.len() {
		let batch_idx = rows[start].1;
		let end = rows[start..]
			.iter()
			.position(|&(_, idx, _)| idx != batch_idx)
			.map_or(rows.len(), |len| start + len);
		runs.push(rows[start..end]
			.iter()
			.map(|&(_, _, row_idx)| batches[batch_idx][row_idx].clone())
			.collect());
		start = end;
	}
	Ok(runs)
}

fn stamps_of(layout: &RowLayout, rows: &[Row], column: SystemColumn) -> Result<Option<Vec<u64>>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let Some(slot) = layout.columns().iter().find(|found| found.name == column.name()).map(|found| found.slot)
	else {
		return Ok(None);
	};
	Ok(rows.iter()
		.map(|row| match row.value(slot) {
			Value::Uint64(stamp) => Some(stamp),
			_ => None,
		})
		.collect())
}

pub(crate) fn with_sequence(bytes: EncodedBytes, sequence: u64) -> EncodedBytes {
	let mut row = EncodedRingBufferRow::from(bytes).thaw();
	row.set_sequence(sequence);
	row.freeze().into_bytes()
}
