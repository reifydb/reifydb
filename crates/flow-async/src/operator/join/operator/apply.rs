// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_model::{interface::change::Diff, key::operator::state::group::GroupId};
use reifydb_value::{error::ValueError, util::hash::Hash128, value::row_number::RowNumber};
use tracing::instrument;

use crate::operator::{
	host::HostContext,
	join::{
		operator::{ForgetMoves, JoinOperator, group_by_key},
		rows::SideRows,
		state::{JoinSide, JoinState},
		store::{Store, prefetch},
		strategy::{JoinContext, UpdateKeys, hash::JoinRows},
	},
};

impl JoinOperator {
	fn prefetch(
		&self,
		host: &mut dyn HostContext,
		state: &JoinState,
		side: JoinSide,
		changed: &[(&SideRows, &[Option<Hash128>])],
	) -> Result<(), ValueError> {
		let ignores_right_changes = self.ignores_right_changes();
		let stores: Vec<&Store> = self
			.strategy
			.prefetched_sides(side, ignores_right_changes)
			.iter()
			.map(|side| match side {
				JoinSide::Left => &state.left,
				JoinSide::Right => &state.right,
			})
			.collect();
		let mut rows: Vec<(GroupId, RowNumber)> = Vec::new();
		for (columns, keys) in changed {
			let numbers = columns.row_numbers()?;
			rows.extend(keys
				.iter()
				.zip(numbers)
				.filter_map(|(key, number)| key.as_ref().map(|key| (GroupId::hashed(*key), *number))));
		}
		if !stores.is_empty() {
			let groups: Vec<GroupId> = rows.iter().map(|(group, _)| *group).collect();
			prefetch(host, &stores, &groups)?;
		}
		if !ignores_right_changes {
			return Ok(());
		}
		if side == JoinSide::Right {
			rows.clear();
		}
		state.published.read_ahead(host, &rows, &state.right.held_versions())
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	#[instrument(name = "flow::operator::join::insert", level = "trace", skip_all, fields(rows = post.num_rows()))]
	pub(crate) fn apply_join_insert(
		&mut self,
		host: &mut dyn HostContext,
		post: &SideRows,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let keys = self.compute_join_keys(post, side)?;
		self.prefetch(host, state, side, &[(post, &keys)])?;

		let (order, groups, undefined) = group_by_key(&keys);
		let mut rows = JoinRows::new(post, side);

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
		pre: &SideRows,
		post: &SideRows,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let side = JoinSide::Right;
		let pre_keys = self.compute_join_keys(pre, side)?;
		let post_keys = self.compute_join_keys(post, side)?;
		self.prefetch(host, state, side, &[(pre, &pre_keys), (post, &post_keys)])?;
		let (pre_order, pre_groups, pre_undefined) = group_by_key(&pre_keys);
		let (post_order, post_groups, post_undefined) = group_by_key(&post_keys);
		let mut pre_rows = JoinRows::new(pre, side);
		let mut post_rows = JoinRows::new(post, side);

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
		pre: &SideRows,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let keys = self.compute_join_keys(pre, side)?;
		self.prefetch(host, state, side, &[(pre, &keys)])?;

		let (order, groups, undefined) = group_by_key(&keys);
		let mut rows = JoinRows::new(pre, side);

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
		pre: &SideRows,
		post: &SideRows,
		side: JoinSide,
		state: &mut JoinState,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pre_keys = self.compute_join_keys(pre, side)?;
		let post_keys = self.compute_join_keys(post, side)?;
		self.prefetch(host, state, side, &[(pre, &pre_keys), (post, &post_keys)])?;
		let row_count = post.num_rows();
		let post_times = match self.forget_of(side) {
			Some(_) => post.times(),
			None => Vec::new(),
		};
		let mut rows = JoinRows::new(post, side);
		let pre_numbers = pre.row_numbers()?;
		let post_numbers = post.row_numbers()?;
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
