// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use reifydb_codec::row::shape::RowShape;
use reifydb_value::{
	error::ValueError,
	value::{
		row_number::RowNumber,
		system_columns::{created_at, require_row_numbers},
	},
};
use tracing::instrument;

use crate::operator::take::{Kind, Output, TakePlan, TakeRows, TakeState, encode_take_rows, is_timed, row_shape_for};

impl TakePlan {
	#[inline]
	#[instrument(name = "flow::operator::take::insert", level = "trace", skip_all, fields(rows = post.num_rows()))]
	pub(crate) fn apply_insert_diff(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		post: RecordBatch,
		shapes: &mut Option<(SchemaRef, RowShape)>,
	) -> Result<Option<Output>, ValueError> {
		let row_count = post.num_rows();
		if row_count == 0 {
			return Ok(None);
		}
		let schema = row_shape_for(shapes, &post)?;
		let row_numbers = require_row_numbers(&post)?;
		let created = created_at(&post)?;
		let encoded = encode_take_rows(&schema, &post)?;
		let mut output = Output::new(schema, post.clone(), post.clone());
		let mut fresh: Vec<(RowNumber, usize, usize)> = Vec::new();
		let mut pending: HashMap<RowNumber, usize> = HashMap::new();
		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			if let Some(slot) = state.by_row.get_mut(&row_number) {
				slot.1 += 1;
				continue;
			}

			if let Some(slot) = state.candidates_by_row.get_mut(&row_number) {
				slot.1 += 1;
				continue;
			}

			if let Some(&at) = pending.get(&row_number) {
				fresh[at].2 += 1;
				continue;
			}

			pending.insert(row_number, fresh.len());
			fresh.push((row_number, row_idx, 1));
		}
		self.admit_batch(state, rows, fresh, created, &encoded, &mut output)?;
		Ok(Some(output))
	}

	#[inline]
	#[instrument(name = "flow::operator::take::update", level = "trace", skip_all, fields(rows = post.num_rows()))]
	pub(crate) fn apply_update_diff(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		pre: RecordBatch,
		post: RecordBatch,
		shapes: &mut Option<(SchemaRef, RowShape)>,
	) -> Result<Option<Output>, ValueError> {
		let row_count = post.num_rows();
		if row_count == 0 {
			return Ok(None);
		}
		let schema = row_shape_for(shapes, &post)?;
		let row_numbers = require_row_numbers(&post)?;
		let created = created_at(&post)?;
		let encoded = encode_take_rows(&schema, &post)?;
		let mut output = Output::new(schema, pre, post.clone());
		let mut updated: Vec<(RowNumber, usize)> = Vec::new();
		let mut fresh: Vec<(RowNumber, usize, usize)> = Vec::new();
		let mut pending: HashMap<RowNumber, usize> = HashMap::new();

		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			if let Some(slot) = state.by_row.get_mut(&row_number) {
				slot.2 = is_timed(&encoded[row_idx])?;
				updated.push((row_number, row_idx));
				rows.fresh.insert(row_number, encoded[row_idx].clone());
				continue;
			}

			if let Some(slot) = state.candidates_by_row.get_mut(&row_number) {
				slot.2 = is_timed(&encoded[row_idx])?;
				rows.fresh.insert(row_number, encoded[row_idx].clone());
				continue;
			}

			if let Some(&at) = pending.get(&row_number) {
				fresh[at].1 = row_idx;
				continue;
			}

			pending.insert(row_number, fresh.len());
			fresh.push((row_number, row_idx, 1));
		}
		self.admit_batch(state, rows, fresh, created, &encoded, &mut output)?;

		for (row_number, row_idx) in updated {
			output.input(Kind::Update, row_number, row_idx);
		}
		Ok(Some(output))
	}

	#[inline]
	#[instrument(name = "flow::operator::take::remove", level = "trace", skip_all, fields(rows = pre.num_rows()))]
	pub(crate) fn apply_remove_diff(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		pre: RecordBatch,
		shapes: &mut Option<(SchemaRef, RowShape)>,
	) -> Result<Option<Output>, ValueError> {
		let row_count = pre.num_rows();
		if row_count == 0 {
			return Ok(None);
		}
		let schema = row_shape_for(shapes, &pre)?;
		let row_numbers = require_row_numbers(&pre)?;
		let mut output = Output::new(schema, pre.clone(), pre.clone());
		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			if let Some(slot) = state.by_row.get_mut(&row_number) {
				if slot.1 > 1 {
					slot.1 -= 1;
					continue;
				}
				let age = slot.0;
				state.by_row.remove(&row_number);
				state.by_age.remove(&age);
				rows.fresh.remove(&row_number);
				output.input(Kind::Remove, row_number, row_idx);

				if state.by_age.len() < self.limit && !state.candidates_by_age.is_empty() {
					self.promote_one_candidate(state, rows, &mut output);
				}
				continue;
			}

			if let Some(slot) = state.candidates_by_row.get_mut(&row_number) {
				if slot.1 > 1 {
					slot.1 -= 1;
				} else {
					let age = slot.0;
					state.candidates_by_row.remove(&row_number);
					state.candidates_by_age.remove(&age);
					rows.fresh.remove(&row_number);
				}
			}
		}
		Ok(Some(output))
	}
}
