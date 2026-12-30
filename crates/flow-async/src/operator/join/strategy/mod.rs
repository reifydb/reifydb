// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::JoinType, interface::change::Diff};
use reifydb_value::util::hash::Hash128;

use crate::operator::{
	host::HostContext,
	join::{
		operator::JoinOperator,
		rows::SideRows,
		state::{JoinSide, JoinState},
		strategy::hash::JoinRows,
	},
};

pub(crate) mod hash;
pub mod hash_inner;
pub mod hash_left;
pub(crate) mod latest;
pub mod latest_inner;
pub mod latest_left;

use reifydb_value::error::ValueError;

use crate::operator::join::strategy::{
	hash_inner::InnerHashJoin, hash_left::LeftHashJoin, latest_inner::LatestInnerHashJoin,
	latest_left::LatestLeftHashJoin,
};

pub(crate) struct JoinContext<'a> {
	pub side: JoinSide,
	pub state: &'a mut JoinState,
	pub operator: &'a JoinOperator,
	pub rows: &'a mut JoinRows,
}

#[derive(Clone, Copy)]
pub(crate) struct UpdateKeys<'a> {
	pub pre: &'a Hash128,
	pub post: &'a Hash128,
}

pub(crate) enum JoinStrategy {
	Left(LeftHashJoin),
	Inner(InnerHashJoin),
	LatestLeft(LatestLeftHashJoin),
	LatestInner(LatestInnerHashJoin),
}

impl JoinStrategy {
	pub(crate) fn from(join_type: JoinType, latest: bool) -> Self {
		match (join_type, latest) {
			(JoinType::Left, false) => JoinStrategy::Left(LeftHashJoin),
			(JoinType::Inner, false) => JoinStrategy::Inner(InnerHashJoin),
			(JoinType::Left, true) => JoinStrategy::LatestLeft(LatestLeftHashJoin),
			(JoinType::Inner, true) => JoinStrategy::LatestInner(LatestInnerHashJoin),
		}
	}

	pub(crate) fn handle_insert_undefined(
		&self,
		host: &mut dyn HostContext,
		post: &SideRows,
		row_idx: usize,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		match self {
			JoinStrategy::Left(s) => s.handle_insert_undefined(host, post, row_idx, ctx),
			JoinStrategy::Inner(s) => s.handle_insert_undefined(host, post, row_idx, ctx),
			JoinStrategy::LatestLeft(s) => s.handle_insert_undefined(host, post, row_idx, ctx),
			JoinStrategy::LatestInner(s) => s.handle_insert_undefined(host, post, row_idx, ctx),
		}
	}

	pub(crate) fn handle_remove_undefined(
		&self,
		host: &mut dyn HostContext,
		pre: &SideRows,
		row_idx: usize,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		match self {
			JoinStrategy::Left(s) => s.handle_remove_undefined(host, pre, row_idx, ctx),
			JoinStrategy::Inner(s) => s.handle_remove_undefined(host, pre, row_idx, ctx),
			JoinStrategy::LatestLeft(s) => s.handle_remove_undefined(host, pre, row_idx, ctx),
			JoinStrategy::LatestInner(s) => s.handle_remove_undefined(host, pre, row_idx, ctx),
		}
	}

	pub(crate) fn handle_update_both_undefined(
		&self,
		host: &mut dyn HostContext,
		pre: &SideRows,
		post: &SideRows,
		row_idx: usize,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		match self {
			JoinStrategy::Left(s) => s.handle_update_both_undefined(host, pre, post, row_idx, ctx),
			JoinStrategy::Inner(s) => s.handle_update_both_undefined(host, pre, post, row_idx, ctx),
			JoinStrategy::LatestLeft(s) => s.handle_update_both_undefined(host, pre, post, row_idx, ctx),
			JoinStrategy::LatestInner(s) => s.handle_update_both_undefined(host, pre, post, row_idx, ctx),
		}
	}

	pub(crate) fn handle_insert(
		&self,
		host: &mut dyn HostContext,
		post: &SideRows,
		indices: &[usize],
		key_hash: &Hash128,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		match self {
			JoinStrategy::Left(s) => s.handle_insert(host, post, indices, key_hash, ctx),
			JoinStrategy::Inner(s) => s.handle_insert(host, post, indices, key_hash, ctx),
			JoinStrategy::LatestLeft(s) => s.handle_insert(host, post, indices, key_hash, ctx),
			JoinStrategy::LatestInner(s) => s.handle_insert(host, post, indices, key_hash, ctx),
		}
	}

	pub(crate) fn handle_remove(
		&self,
		host: &mut dyn HostContext,
		pre: &SideRows,
		indices: &[usize],
		key_hash: &Hash128,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		match self {
			JoinStrategy::Left(s) => s.handle_remove(host, pre, indices, key_hash, ctx),
			JoinStrategy::Inner(s) => s.handle_remove(host, pre, indices, key_hash, ctx),
			JoinStrategy::LatestLeft(s) => s.handle_remove(host, pre, indices, key_hash, ctx),
			JoinStrategy::LatestInner(s) => s.handle_remove(host, pre, indices, key_hash, ctx),
		}
	}

	pub(crate) fn coalesces_right_replace(&self, ignores_right_changes: bool) -> bool {
		matches!(self, JoinStrategy::LatestLeft(_)) && !ignores_right_changes
	}

	pub(crate) fn handle_right_replaces(
		&self,
		host: &mut dyn HostContext,
		pre: &SideRows,
		replaces: &[(Hash128, Vec<usize>, Vec<usize>)],
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		match self {
			JoinStrategy::LatestLeft(s) => s.handle_right_replaces(host, pre, replaces, ctx),
			JoinStrategy::Left(_) | JoinStrategy::Inner(_) | JoinStrategy::LatestInner(_) => {
				unreachable!(
					"only a latest left join coalesces a right remove and insert into one replace"
				)
			}
		}
	}

	pub(crate) fn prefetched_sides(&self, changed: JoinSide, ignores_right_changes: bool) -> &'static [JoinSide] {
		match (self, changed) {
			(_, JoinSide::Left) => &[JoinSide::Right],
			(JoinStrategy::LatestLeft(_) | JoinStrategy::LatestInner(_), JoinSide::Right) => {
				match ignores_right_changes {
					true => &[JoinSide::Right],
					false => &[JoinSide::Left, JoinSide::Right],
				}
			}
			(JoinStrategy::Left(_) | JoinStrategy::Inner(_), JoinSide::Right) => {
				match ignores_right_changes {
					true => &[],
					false => &[JoinSide::Left],
				}
			}
		}
	}

	pub(crate) fn rewrites_in_place(&self, side: JoinSide, ignores_right_changes: bool) -> bool {
		match self {
			JoinStrategy::Left(_) | JoinStrategy::Inner(_) => true,
			JoinStrategy::LatestLeft(_) | JoinStrategy::LatestInner(_) => {
				side == JoinSide::Left && !ignores_right_changes
			}
		}
	}

	pub(crate) fn handle_update(
		&self,
		host: &mut dyn HostContext,
		pre: &SideRows,
		post: &SideRows,
		indices: &[usize],
		keys: UpdateKeys,
		ctx: &mut JoinContext,
	) -> Result<Vec<Diff>, ValueError> {
		match self {
			JoinStrategy::Left(s) => s.handle_update(host, pre, post, indices, keys, ctx),
			JoinStrategy::Inner(s) => s.handle_update(host, pre, post, indices, keys, ctx),
			JoinStrategy::LatestLeft(s) => s.handle_update(host, pre, post, indices, keys, ctx),
			JoinStrategy::LatestInner(s) => s.handle_update(host, pre, post, indices, keys, ctx),
		}
	}
}
