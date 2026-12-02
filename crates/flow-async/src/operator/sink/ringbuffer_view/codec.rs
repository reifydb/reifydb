// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	operator::state::{decode, encode},
	pod::EncodedPodRow,
	ringbuffer::EncodedRingBufferRow,
};
use reifydb_core::value::batch::select::take_rows;
use reifydb_value::{
	error::ValueError,
	value::system_columns::{require_row_numbers, sequences},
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

pub(crate) fn sequence_ordered_runs(batches: &[RecordBatch]) -> Result<Vec<RecordBatch>, ValueError> {
	let mut by_sequence: Vec<Vec<u64>> = Vec::with_capacity(batches.len());
	for batch in batches {
		by_sequence.push(sequences(batch)?.to_vec());
	}
	let keyed = match by_sequence.iter().zip(batches).all(|(keys, batch)| keys.len() == batch.num_rows()) {
		true => by_sequence,
		false => {
			let mut by_row = Vec::with_capacity(batches.len());
			for batch in batches {
				by_row.push(require_row_numbers(batch)?.iter().map(|row| row.0).collect::<Vec<u64>>());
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
		let picks: Vec<usize> = rows[start..end].iter().map(|&(_, _, row_idx)| row_idx).collect();
		runs.push(take_rows(&batches[batch_idx], &picks)?);
		start = end;
	}
	Ok(runs)
}

pub(crate) fn with_sequence(bytes: EncodedBytes, sequence: u64) -> EncodedBytes {
	let mut row = EncodedRingBufferRow::from(bytes).thaw();
	row.set_sequence(sequence);
	row.freeze().into_bytes()
}
