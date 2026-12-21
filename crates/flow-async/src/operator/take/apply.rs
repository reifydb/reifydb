// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::shape::RowShape;
use reifydb_value::{
	error::ValueError,
	value::{row_number::RowNumber, value_type::type_spec::TypeSpec},
};
use tracing::instrument;

use crate::operator::take::{
	Kind, Output, RowAge, TakePlan, TakeRows, TakeState,
	codec::{TakeInput, encode_take_rows, is_timed, row_shape_for},
};

type ShapeCache = Option<(Vec<(String, TypeSpec)>, RowShape)>;

impl TakePlan {
	#[inline]
	#[instrument(name = "flow::operator::take::insert", level = "trace", skip_all, fields(rows = post.len()))]
	pub(crate) fn apply_insert_diff(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		post: TakeInput,
		shapes: &mut ShapeCache,
	) -> Result<Option<Output>, ValueError> {
		let row_count = post.len();
		if row_count == 0 {
			return Ok(None);
		}
		let schema = row_shape_for(shapes, &post);
		let row_numbers = post.row_numbers()?;
		let times = post.times();
		let encoded = encode_take_rows(&schema, &post)?;
		let mut output = Output::new(schema, Arc::clone(&post.rows), Arc::clone(&post.rows));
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
		self.admit_batch(state, rows, fresh, &times, &encoded, &mut output)?;
		Ok(Some(output))
	}

	#[inline]
	#[instrument(name = "flow::operator::take::update", level = "trace", skip_all, fields(rows = post.len()))]
	pub(crate) fn apply_update_diff(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		pre: TakeInput,
		post: TakeInput,
		shapes: &mut ShapeCache,
	) -> Result<Option<Output>, ValueError> {
		let row_count = post.len();
		if row_count == 0 {
			return Ok(None);
		}
		let schema = row_shape_for(shapes, &post);
		let row_numbers = post.row_numbers()?;
		let times = post.times();
		let encoded = encode_take_rows(&schema, &post)?;
		let mut output = Output::new(schema, pre.rows, Arc::clone(&post.rows));
		let mut updated: Vec<(RowNumber, usize)> = Vec::new();
		let mut fresh: Vec<(RowNumber, usize, usize)> = Vec::new();
		let mut pending: HashMap<RowNumber, usize> = HashMap::new();

		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			if state.holds(&row_number) {
				let age = RowAge::of(times.get(row_idx).copied().flatten(), row_number)?;
				if self.rerank_row(state, rows, age, (row_idx, encoded[row_idx].clone()), &mut output)?
				{
					continue;
				}
			}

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
		self.admit_batch(state, rows, fresh, &times, &encoded, &mut output)?;

		for (row_number, row_idx) in updated {
			output.input(Kind::Update, row_number, row_idx);
		}
		Ok(Some(output))
	}

	#[inline]
	#[instrument(name = "flow::operator::take::remove", level = "trace", skip_all, fields(rows = pre.len()))]
	pub(crate) fn apply_remove_diff(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		pre: TakeInput,
		shapes: &mut ShapeCache,
	) -> Result<Option<Output>, ValueError> {
		let row_count = pre.len();
		if row_count == 0 {
			return Ok(None);
		}
		let schema = row_shape_for(shapes, &pre);
		let row_numbers = pre.row_numbers()?;
		let mut output = Output::new(schema, Arc::clone(&pre.rows), Arc::clone(&pre.rows));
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
