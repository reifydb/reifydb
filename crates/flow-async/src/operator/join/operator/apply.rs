// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use arrow_array::RecordBatch;
use reifydb_core::{interface::change::Diff, key::operator::state::group::GroupId};
use reifydb_value::{
	error::ValueError,
	value::{row_number::RowNumber, system_columns::require_row_numbers},
};
use tracing::instrument;

use crate::operator::{
	host::HostContext,
	join::{
		operator::{ForgetMoves, JoinOperator, group_by_key},
		state::{JoinSide, JoinState},
		strategy::{JoinContext, UpdateKeys, hash::JoinRows},
	},
	row_times,
};

impl JoinOperator {
	#[inline]
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::operator::join::insert", level = "trace", skip_all, fields(rows = post.num_rows()))]
	pub(crate) fn apply_join_insert(
		&mut self,
		host: &mut dyn HostContext,
		post: &RecordBatch,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let keys = self.compute_join_keys(post, self.lowered_exprs_of(side))?;

		let (order, groups, undefined) = group_by_key(&keys);
		let mut rows = JoinRows::new(post, side, host.batch_time());

		for key_hash in &order {
			let indices = &groups[key_hash];
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_insert(host, post, indices, key_hash, &mut ctx)?);
		}

		for row_idx in undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_insert_undefined(host, post, row_idx, &mut ctx)?);
		}

		self.arm_batch(host, side, post, &keys)
	}

	#[instrument(name = "flow::operator::join::replace", level = "trace", skip_all, fields(rows = post.num_rows()))]
	pub(crate) fn apply_join_replace(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let side = JoinSide::Right;
		let pre_keys = self.compute_join_keys(pre, self.lowered_exprs_of(side))?;
		let post_keys = self.compute_join_keys(post, self.lowered_exprs_of(side))?;
		let (pre_order, pre_groups, pre_undefined) = group_by_key(&pre_keys);
		let (post_order, post_groups, post_undefined) = group_by_key(&post_keys);
		let mut pre_rows = JoinRows::new(pre, side, host.batch_time());
		let mut post_rows = JoinRows::new(post, side, host.batch_time());

		let mut replaces = Vec::new();
		for key_hash in &pre_order {
			let pre_indices = &pre_groups[key_hash];
			match post_groups.get(key_hash) {
				Some(indices) => replaces.push((*key_hash, pre_indices.clone(), indices.clone())),
				None => {
					let mut ctx = JoinContext {
						side,
						state,
						operator: self,
						rows: &mut pre_rows,
					};
					result.extend(self.strategy.handle_remove(
						host,
						pre,
						pre_indices,
						key_hash,
						&mut ctx,
					)?);
				}
			}
		}
		for row_idx in pre_undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut pre_rows,
			};
			result.extend(self.strategy.handle_remove_undefined(host, pre, row_idx, &mut ctx)?);
		}
		if !replaces.is_empty() {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut post_rows,
			};
			result.extend(self.strategy.handle_right_replaces(host, pre, &replaces, &mut ctx)?);
		}
		self.clear_batch(host, side, pre, &pre_keys)?;

		for key_hash in post_order.iter().filter(|key_hash| !pre_groups.contains_key(*key_hash)) {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut post_rows,
			};
			result.extend(self.strategy.handle_insert(
				host,
				post,
				&post_groups[key_hash],
				key_hash,
				&mut ctx,
			)?);
		}
		for row_idx in post_undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut post_rows,
			};
			result.extend(self.strategy.handle_insert_undefined(host, post, row_idx, &mut ctx)?);
		}
		self.arm_batch(host, side, post, &post_keys)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::operator::join::remove", level = "trace", skip_all, fields(rows = pre.num_rows()))]
	pub(crate) fn apply_join_remove(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let keys = self.compute_join_keys(pre, self.lowered_exprs_of(side))?;

		let (order, groups, undefined) = group_by_key(&keys);
		let mut rows = JoinRows::new(pre, side, host.batch_time());

		for key_hash in &order {
			let indices = &groups[key_hash];
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_remove(host, pre, indices, key_hash, &mut ctx)?);
		}

		for row_idx in undefined {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			result.extend(self.strategy.handle_remove_undefined(host, pre, row_idx, &mut ctx)?);
		}

		self.clear_batch(host, side, pre, &keys)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::operator::join::update", level = "trace", skip_all, fields(rows = post.num_rows()))]
	pub(crate) fn apply_join_update(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pre_keys = self.compute_join_keys(pre, self.lowered_exprs_of(side))?;
		let post_keys = self.compute_join_keys(post, self.lowered_exprs_of(side))?;
		let row_count = post.num_rows();
		let post_times = match self.forget_of(side) {
			Some(_) => row_times(post)?,
			None => Vec::new(),
		};
		let mut rows = JoinRows::new(post, side, host.batch_time());
		let pre_numbers = require_row_numbers(pre)?;
		let post_numbers = require_row_numbers(post)?;
		let mut seen = HashSet::with_capacity(row_count * 2);
		let distinct = (0..row_count).all(|idx| {
			seen.insert(pre_numbers[idx])
				&& (post_numbers[idx] == pre_numbers[idx] || seen.insert(post_numbers[idx]))
		});
		if distinct && self.strategy.rewrites_in_place(side, self.ignores_right_changes()) {
			let store = match side {
				JoinSide::Left => &state.left,
				JoinSide::Right => &state.right,
			};
			let in_place: Vec<(GroupId, RowNumber)> = (0..row_count)
				.filter_map(|idx| match (pre_keys[idx], post_keys[idx]) {
					(Some(pre_key), Some(post_key))
						if pre_key == post_key && pre_numbers[idx] == post_numbers[idx] =>
					{
						Some((store.group_of(&pre_key), pre_numbers[idx]))
					}
					_ => None,
				})
				.collect();
			if !in_place.is_empty() {
				let held = store.held_rows(host, &in_place)?;
				rows.hold(in_place.iter().map(|(_, number)| *number).zip(held).collect());
			}
		}
		let mut moves: ForgetMoves = (Vec::new(), Vec::new());

		for row_idx in 0..row_count {
			let mut ctx = JoinContext {
				side,
				state,
				operator: self,
				rows: &mut rows,
			};
			let renumbered = pre_numbers[row_idx] != post_numbers[row_idx];
			let diffs = match (pre_keys[row_idx], post_keys[row_idx]) {
				(Some(pre_key), Some(post_key)) if !renumbered => {
					let keys = UpdateKeys {
						pre: &pre_key,
						post: &post_key,
					};
					self.strategy.handle_update(host, pre, post, &[row_idx], keys, &mut ctx)?
				}
				(None, None) if !renumbered => self
					.strategy
					.handle_update_both_undefined(host, pre, post, row_idx, &mut ctx)?,
				(pre_key, post_key) => {
					let mut diffs = match pre_key {
						Some(pre_key) => self.strategy.handle_remove(
							host,
							pre,
							&[row_idx],
							&pre_key,
							&mut ctx,
						)?,
						None => self
							.strategy
							.handle_remove_undefined(host, pre, row_idx, &mut ctx)?,
					};
					diffs.extend(match post_key {
						Some(post_key) => self.strategy.handle_insert(
							host,
							post,
							&[row_idx],
							&post_key,
							&mut ctx,
						)?,
						None => self
							.strategy
							.handle_insert_undefined(host, post, row_idx, &mut ctx)?,
					});
					diffs
				}
			};
			result.extend(diffs);
			self.row_join_forget(
				side,
				(pre, post),
				&post_times,
				row_idx,
				(pre_keys[row_idx], post_keys[row_idx]),
				&mut moves,
			)?;
			if !distinct {
				self.move_join_forgets(host, side, &moves.0, &moves.1)?;
				moves = (Vec::new(), Vec::new());
			}
		}
		self.move_join_forgets(host, side, &moves.0, &moves.1)
	}
}
