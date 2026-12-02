// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_core::interface::change::Diff;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{row_number::RowNumber, system_columns::require_row_numbers},
};

use super::{
	JoinContext, UpdateKeys,
	hash::{
		add_to_state_entry_batch,
		emit::{
			JoinEmitContext, emit_joined_columns_batch, emit_remove_joined_columns_batch,
			emit_update_joined_columns,
		},
		update_single_row_in_entry,
	},
};
use crate::operator::{
	host::HostContext,
	join::{
		published::context::{
			PublishedJoinContext, publish_joined, resync_joined, stash_right, withdraw_joined,
		},
		state::JoinSide,
	},
};

pub(crate) struct InnerHashJoin;

impl InnerHashJoin {
	pub(crate) fn handle_insert_undefined(
		&self,
		_host: &mut dyn HostContext,
		_post: &RecordBatch,
		_row_idx: usize,
		_ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		Ok(Vec::new())
	}

	pub(crate) fn handle_remove_undefined(
		&self,
		_host: &mut dyn HostContext,
		_pre: &RecordBatch,
		_row_idx: usize,
		_ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		Ok(Vec::new())
	}

	pub(crate) fn handle_update_both_undefined(
		&self,
		_host: &mut dyn HostContext,
		_pre: &RecordBatch,
		_post: &RecordBatch,
		_row_idx: usize,
		_ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		Ok(Vec::new())
	}

	pub(crate) fn handle_insert(
		&self,
		host: &mut dyn HostContext,
		post: &RecordBatch,
		indices: &[usize],
		key_hash: &Hash128,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		if indices.is_empty() {
			return Ok(Vec::new());
		}

		let mut result = Vec::new();

		match ctx.side {
			JoinSide::Left => {
				add_to_state_entry_batch(host, &ctx.state.left, key_hash, ctx.rows, indices)?;
			}
			JoinSide::Right => {
				add_to_state_entry_batch(host, &ctx.state.right, key_hash, ctx.rows, indices)?;
			}
		}

		if ctx.operator.ignores_right_changes() && matches!(ctx.side, JoinSide::Right) {
			return Ok(result);
		}

		if ctx.operator.ignores_right_changes() {
			let ledger = ctx.operator.published_ledger();
			let published_ctx = PublishedJoinContext {
				ledger: &ledger,
				operator: ctx.operator,
				right_store: &ctx.state.right,
			};
			result.extend(publish_joined(host, &published_ctx, key_hash, post, indices, false)?);
			return Ok(result);
		}

		let emit_ctx = JoinEmitContext {
			opposite_store: match ctx.side {
				JoinSide::Left => &ctx.state.right,
				JoinSide::Right => &ctx.state.left,
			},
			key_hash,
			operator: ctx.operator,
		};

		result.extend(emit_joined_columns_batch(host, post, indices, ctx.side, &emit_ctx)?);

		Ok(result)
	}

	pub(crate) fn handle_remove(
		&self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		indices: &[usize],
		key_hash: &Hash128,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		if indices.is_empty() {
			return Ok(Vec::new());
		}

		let mut result = Vec::new();

		if ctx.operator.ignores_right_changes() {
			let ledger = ctx.operator.published_ledger();
			let published_ctx = PublishedJoinContext {
				ledger: &ledger,
				operator: ctx.operator,
				right_store: &ctx.state.right,
			};
			match ctx.side {
				JoinSide::Left => {
					for &idx in indices {
						result.extend(withdraw_joined(
							host,
							&published_ctx,
							key_hash,
							pre,
							idx,
						)?);
					}
				}
				JoinSide::Right => {
					for &idx in indices {
						stash_right(
							host,
							&published_ctx,
							key_hash,
							require_row_numbers(pre)?[idx],
						)?;
					}
				}
			}
		}

		let right_ignored = ctx.operator.ignores_right_changes();

		if !right_ignored {
			let emit_ctx = JoinEmitContext {
				opposite_store: match ctx.side {
					JoinSide::Left => &ctx.state.right,
					JoinSide::Right => &ctx.state.left,
				},
				key_hash,
				operator: ctx.operator,
			};

			result.extend(emit_remove_joined_columns_batch(host, pre, indices, ctx.side, &emit_ctx)?);
		}

		let group = match ctx.side {
			JoinSide::Left => ctx.state.left.group_of(key_hash),
			JoinSide::Right => ctx.state.right.group_of(key_hash),
		};
		let pre_numbers = require_row_numbers(pre)?;
		let numbers: Vec<RowNumber> = indices.iter().map(|&idx| pre_numbers[idx]).collect();
		match ctx.side {
			JoinSide::Left => {
				for number in &numbers {
					ctx.operator.cleanup_left_row_joins(host, number.0)?;
				}
				ctx.state.left.remove_row_in(host, group, &numbers)?;
			}
			JoinSide::Right => {
				ctx.state.right.remove_row_in(host, group, &numbers)?;
			}
		}

		Ok(result)
	}

	pub(crate) fn handle_update(
		&self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		indices: &[usize],
		keys: UpdateKeys,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		if indices.is_empty() {
			return Ok(Vec::new());
		}

		if keys.pre != keys.post {
			let mut result = self.handle_remove(host, pre, indices, keys.pre, ctx)?;
			result.extend(self.handle_insert(host, post, indices, keys.post, ctx)?);
			return Ok(result);
		}

		let mut result = Vec::new();
		for &row_idx in indices {
			result.extend(self.update_in_place_one_row(host, pre, post, row_idx, keys, ctx)?);
		}
		Ok(result)
	}

	#[inline]
	fn update_in_place_one_row(
		&self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		row_idx: usize,
		keys: UpdateKeys,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		let pre_row_number = require_row_numbers(pre)?[row_idx];

		if ctx.operator.ignores_right_changes() {
			let ledger = ctx.operator.published_ledger();
			return match ctx.side {
				JoinSide::Left => {
					if !update_single_row_in_entry(
						host,
						&ctx.state.left,
						keys.pre,
						pre_row_number,
						ctx.rows,
						row_idx,
					)? {
						return self.handle_insert(host, post, &[row_idx], keys.post, ctx);
					}
					let published_ctx = PublishedJoinContext {
						ledger: &ledger,
						operator: ctx.operator,
						right_store: &ctx.state.right,
					};
					resync_joined(host, &published_ctx, keys, pre, post, row_idx, false)
				}
				JoinSide::Right => {
					let published_ctx = PublishedJoinContext {
						ledger: &ledger,
						operator: ctx.operator,
						right_store: &ctx.state.right,
					};
					stash_right(host, &published_ctx, keys.pre, pre_row_number)?;
					if !update_single_row_in_entry(
						host,
						&ctx.state.right,
						keys.pre,
						pre_row_number,
						ctx.rows,
						row_idx,
					)? {
						return self.handle_insert(host, post, &[row_idx], keys.post, ctx);
					}
					Ok(Vec::new())
				}
			};
		}

		let updated = match ctx.side {
			JoinSide::Left => update_single_row_in_entry(
				host,
				&ctx.state.left,
				keys.pre,
				pre_row_number,
				ctx.rows,
				row_idx,
			)?,
			JoinSide::Right => update_single_row_in_entry(
				host,
				&ctx.state.right,
				keys.pre,
				pre_row_number,
				ctx.rows,
				row_idx,
			)?,
		};

		if !updated {
			return self.handle_insert(host, post, &[row_idx], keys.post, ctx);
		}

		let emit_ctx = JoinEmitContext {
			opposite_store: match ctx.side {
				JoinSide::Left => &ctx.state.right,
				JoinSide::Right => &ctx.state.left,
			},
			key_hash: keys.pre,
			operator: ctx.operator,
		};

		emit_update_joined_columns(host, pre, post, row_idx, ctx.side, &emit_ctx)
	}
}
