// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	slice::from_ref,
};

use reifydb_flow_window::{
	drops::DropCounter,
	state::{
		forget_pass::{StoreForgetter, dequeue, drain, drain_group, enqueue, queued},
		seal::{ledger::FiredAt, rule::SealRule},
	},
};
use reifydb_model::{
	key::operator::{keyspace::join::JoinRowMappingKey, state::group::GroupId},
	state::timer::TimerKind,
};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};
use tracing::instrument;

use crate::{
	operator::{
		host::HostContext,
		join::{
			operator::{FORGET_PASS_BATCH, ForgetMoves, JoinOperator, QUEUE_SWEEP_EVERY},
			rows::{SideRows, kept_rows},
			state::{JoinSide, JoinState},
			store::prefetch,
			strategy::JoinStrategy,
		},
		state::seal::check::first_admitted_once,
		take::enum_columns,
	},
	transaction::join_forget::{JoinDueEntry, join_forget_range},
};

impl JoinOperator {
	#[instrument(name = "flow::join::forget_pass", level = "trace", skip_all, fields(
		outcome = if earliest.is_none() && retry.is_none() { "disarmed" } else { "armed" }
	))]
	pub(crate) fn arm_forget_pass(
		&mut self,
		host: &mut dyn HostContext,
		earliest: Option<DateTime>,
		retry: Option<DateTime>,
	) -> Result<(), ValueError> {
		let next = match (earliest, retry) {
			(Some(earliest), Some(retry)) => Some(earliest.min(retry)),
			(earliest, retry) => earliest.or(retry),
		};
		match next {
			Some(at) => host.arm_timer(at, TimerKind::ForgetPass, &Self::timer_key()),
			None => host.disarm_timer_by_key(TimerKind::ForgetPass, &Self::timer_key()),
		}
	}

	pub(crate) fn move_join_forgets(
		&mut self,
		host: &mut dyn HostContext,
		side: JoinSide,
		cleared: &[(GroupId, RowNumber)],
		armed: &[(GroupId, RowNumber, DateTime)],
	) -> Result<(), ValueError> {
		let Some(forget) = self.forget_of(side) else {
			return Ok(());
		};
		if cleared.is_empty() && armed.is_empty() {
			return Ok(());
		}
		let rule = SealRule::of(forget);

		host.join_forget_clear(side.tag(), cleared)?;

		let sealed: Vec<(GroupId, RowNumber, DateTime)> = armed
			.iter()
			.map(|&(group, row_number, at)| (group, row_number, rule.seal_instant(at).at()))
			.collect();
		let groups: Vec<GroupId> = sealed.iter().map(|&(group, ..)| group).collect();
		dequeue(host, &groups)?;
		host.join_forget_arm(side.tag(), &sealed)?;

		self.resync_timer(host, None)
	}

	pub(crate) fn arm_batch(
		&mut self,
		host: &mut dyn HostContext,
		side: JoinSide,
		columns: &SideRows,
		keys: &[Option<Hash128>],
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		let times = columns.times();
		let row_numbers = columns.row_numbers()?;
		let mut armed = Vec::with_capacity(keys.len());
		for (row_idx, key) in keys.iter().enumerate() {
			let (Some(group), Some(at)) =
				(self.forget_group_of(side, *key), times.get(row_idx).copied().flatten())
			else {
				continue;
			};
			armed.push((group, row_numbers[row_idx], at));
		}
		self.move_join_forgets(host, side, &[], &armed)
	}

	pub(crate) fn clear_batch(
		&mut self,
		host: &mut dyn HostContext,
		side: JoinSide,
		columns: &SideRows,
		keys: &[Option<Hash128>],
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		let row_numbers = columns.row_numbers()?;
		let mut cleared = Vec::with_capacity(keys.len());
		for (row_idx, key) in keys.iter().enumerate() {
			let Some(group) = self.forget_group_of(side, *key) else {
				continue;
			};
			cleared.push((group, row_numbers[row_idx]));
		}
		self.move_join_forgets(host, side, &cleared, &[])
	}

	pub(crate) fn drop_sealed(
		&self,
		host: &mut dyn HostContext,
		admitted: &mut (Option<DateTime>, Option<DateTime>),
		side: JoinSide,
		pre: Option<SideRows>,
		post: SideRows,
		drops: &DropCounter,
	) -> Result<(Option<SideRows>, SideRows), ValueError> {
		let Some(drop_span) = self.drop_of(side) else {
			return Ok((pre, post));
		};
		let admitted = match side {
			JoinSide::Left => &mut admitted.0,
			JoinSide::Right => &mut admitted.1,
		};
		let kept = kept_rows(first_admitted_once(admitted, host, drop_span)?, &post);
		let dropped = post.num_rows() - kept.len();
		if dropped == 0 {
			return Ok((pre, post));
		}
		drops.note(dropped as u64);
		Ok((pre.map(|pre| pre.take(&kept)), post.take(&kept)))
	}

	#[allow(clippy::too_many_arguments)]
	pub(crate) fn row_join_forget(
		&self,
		side: JoinSide,
		(pre, post): (&SideRows, &SideRows),
		post_times: &[Option<DateTime>],
		row_idx: usize,
		keys: (Option<Hash128>, Option<Hash128>),
		moves: &mut ForgetMoves,
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		if let Some(group) = self.forget_group_of(side, keys.0) {
			moves.0.push((group, pre.row_numbers()?[row_idx]));
		}
		if let (Some(group), Some(at)) =
			(self.forget_group_of(side, keys.1), post_times.get(row_idx).copied().flatten())
		{
			moves.1.push((group, post.row_numbers()?[row_idx], at));
		}
		Ok(())
	}

	fn free_due_left_row(
		&self,
		host: &mut dyn HostContext,
		state: &JoinState,
		entry: &JoinDueEntry,
	) -> Result<(), ValueError> {
		let group = entry.group;
		let row_number = entry.row_number;
		if self.ignores_right_changes() {
			let ledger = &state.published;
			ledger.release_all(host, group, row_number)?;
			ledger.flush(host)?;
		}
		self.cleanup_left_row_joins(host, row_number.0)?;
		state.left.remove_row_in(host, group, from_ref(&row_number))
	}

	fn free_due_right_row(
		&self,
		host: &mut dyn HostContext,
		state: &JoinState,
		entry: &JoinDueEntry,
		left_numbers: &[RowNumber],
	) -> Result<(), ValueError> {
		let group = entry.group;
		let row_number = entry.row_number;
		if self.ignores_right_changes()
			&& let Some(content) = state.right.get_row_in(host, group, row_number)?
		{
			let ledger = &state.published;
			ledger.stash(host, group, row_number, &content)?;
			ledger.flush(host)?;
		}
		let composites: Vec<JoinRowMappingKey> = match self.strategy {
			JoinStrategy::LatestLeft(_) | JoinStrategy::LatestInner(_) => Vec::new(),
			JoinStrategy::Left(_) | JoinStrategy::Inner(_) => left_numbers
				.iter()
				.map(|left_number| Self::make_composite_key(*left_number, row_number))
				.collect(),
		};
		host.remove_join_row_numbers(&composites)?;
		state.right.remove_row_in(host, group, from_ref(&row_number))
	}

	pub(crate) fn free_due_join_rows(
		&mut self,
		host: &mut dyn HostContext,
		fired: FiredAt,
	) -> Result<(), ValueError> {
		let Some(span) = self.widest_forget() else {
			return Ok(());
		};
		let retry = fired.at().saturating_add(span);

		self.forget_pass_fires.inc();
		let mut stalled = false;
		if (self.forget_pass_fires.get() as u64).is_multiple_of(QUEUE_SWEEP_EVERY) {
			let drained = drain(host, &mut StoreForgetter, FORGET_PASS_BATCH)?;
			stalled = if drained.more {
				!queued(host, FORGET_PASS_BATCH)?.groups.is_empty()
			} else {
				!drained.still_queued.is_empty()
			};
		}

		let state = JoinState::new(
			enum_columns(self.left_layout.as_ref()),
			enum_columns(self.right_layout.as_ref()),
		);
		let due = host.join_due_pop(fired.at(), FORGET_PASS_BATCH)?;
		let mut emptied: Vec<GroupId> = Vec::new();
		let mut by_group: HashMap<GroupId, Vec<(JoinSide, JoinDueEntry)>> = HashMap::new();
		for entry in &due {
			let side = Self::side_of(entry.side)?;
			by_group.entry(entry.group)
				.or_insert_with(|| {
					emptied.push(entry.group);
					Vec::new()
				})
				.push((side, *entry));
		}
		prefetch(host, &[&state.left, &state.right], &emptied)?;
		if self.ignores_right_changes() {
			let due_on = |side: JoinSide| {
				due.iter()
					.filter(move |entry| entry.side == side.tag())
					.map(|entry| (entry.group, entry.row_number))
			};
			let lefts: Vec<(GroupId, RowNumber)> = due_on(JoinSide::Left).collect();
			let rights: HashSet<(GroupId, RowNumber)> = due_on(JoinSide::Right).collect();
			let mut versions = state.right.held_versions();
			versions.retain(|(group, number, _)| rights.contains(&(*group, *number)));
			state.published.read_ahead(host, &lefts, &versions)?;
		}
		for group in &emptied {
			let rows = &by_group[group];
			for (_, entry) in rows.iter().filter(|(side, _)| *side == JoinSide::Left) {
				self.free_due_left_row(host, &state, entry)?;
			}
			if rows.iter().any(|(side, _)| *side == JoinSide::Right) {
				let left_numbers = state.left.row_numbers_in(host, *group)?;
				for (_, entry) in rows.iter().filter(|(side, _)| *side == JoinSide::Right) {
					self.free_due_right_row(host, &state, entry, &left_numbers)?;
				}
			}
		}
		if !due.is_empty() {
			host.join_forget_free(&due)?;
		}

		for group in emptied {
			if host.state_last(join_forget_range(group))?.is_some()
				|| state.left.holds_rows(host, group)?
				|| state.right.holds_rows(host, group)?
			{
				continue;
			}
			enqueue(host, &[group])?;
			let drained = drain_group(host, group, &mut StoreForgetter, FORGET_PASS_BATCH)?;
			stalled |= drained.still_queued;
		}

		self.resync_timer(host, stalled.then_some(retry))
	}
}
