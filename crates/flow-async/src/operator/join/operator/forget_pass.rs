// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	slice::from_ref,
};

use arrow_array::RecordBatch;
use reifydb_core::{
	key::operator::{keyspace::join::JoinRowMappingKey, state::group::GroupId},
	state::timer::TimerKind,
	value::batch::select::filter,
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber, system_columns::require_row_numbers},
};
use tracing::instrument;

use crate::{
	operator::{
		drops::DropCounter,
		host::HostContext,
		join::{
			operator::{FORGET_PASS_BATCH, ForgetMoves, JoinOperator, QUEUE_SWEEP_EVERY},
			state::{JoinSide, JoinState},
			strategy::JoinStrategy,
		},
		row_times,
		state::{
			forget_pass::{StoreForgetter, drain, drain_group, enqueue, queue_key, queued},
			seal::{
				check::{first_admitted_once, kept_from},
				ledger::FiredAt,
				rule::SealRule,
			},
		},
	},
	transaction::join_forget::{DueStart, JoinDueEntry, join_forget_range},
};

impl JoinOperator {
	#[instrument(name = "flow::join::forget_pass", level = "debug", skip_all, fields(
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

		for at in host.join_forget_clear(side.tag(), cleared)?.into_iter().flatten() {
			self.forget.cleared(at);
		}

		let mut sealed = Vec::with_capacity(armed.len());
		for &(group, row_number, at) in armed {
			let at = rule.seal_instant(at).at();
			host.state_remove(from_ref(&queue_key(group)))?;
			sealed.push((group, row_number, at));
		}
		host.join_forget_arm(side.tag(), &sealed)?;
		for &(.., at) in &sealed {
			self.forget.armed(at);
		}

		self.resync_timer(host, None)
	}

	pub(crate) fn arm_batch(
		&mut self,
		host: &mut dyn HostContext,
		side: JoinSide,
		columns: &RecordBatch,
		keys: &[Option<Hash128>],
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		let times = row_times(columns)?;
		let row_numbers = require_row_numbers(columns)?;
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
		columns: &RecordBatch,
		keys: &[Option<Hash128>],
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		let row_numbers = require_row_numbers(columns)?;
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
		pre: Option<RecordBatch>,
		post: RecordBatch,
		drops: &DropCounter,
	) -> Result<(Option<RecordBatch>, RecordBatch), ValueError> {
		let Some(drop_span) = self.drop_of(side) else {
			return Ok((pre, post));
		};
		let admitted = match side {
			JoinSide::Left => &mut admitted.0,
			JoinSide::Right => &mut admitted.1,
		};
		let kept = kept_from(first_admitted_once(admitted, host, drop_span)?, &post)?;
		if kept.dropped == 0 {
			return Ok((pre, post));
		}
		drops.note(kept.dropped);
		let pre = pre.map(|pre| filter(&pre, kept.mask.values())).transpose()?;
		Ok((pre, filter(&post, kept.mask.values())?))
	}

	#[allow(clippy::too_many_arguments)]
	pub(crate) fn row_join_forget(
		&self,
		side: JoinSide,
		(pre, post): (&RecordBatch, &RecordBatch),
		post_times: &[Option<DateTime>],
		row_idx: usize,
		keys: (Option<Hash128>, Option<Hash128>),
		moves: &mut ForgetMoves,
	) -> Result<(), ValueError> {
		if self.forget_of(side).is_none() {
			return Ok(());
		}
		if let Some(group) = self.forget_group_of(side, keys.0) {
			moves.0.push((group, require_row_numbers(pre)?[row_idx]));
		}
		if let (Some(group), Some(at)) =
			(self.forget_group_of(side, keys.1), post_times.get(row_idx).copied().flatten())
		{
			moves.1.push((group, require_row_numbers(post)?[row_idx], at));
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
			let ledger = self.published_ledger();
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
			let ledger = self.published_ledger();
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

		let state = JoinState::new();
		let mut emptied: Vec<GroupId> = Vec::new();
		let mut seen: HashSet<GroupId> = HashSet::new();
		let mut start = match self.forget.min(host)? {
			Some(earliest) => DueStart::From(earliest),
			None => DueStart::Bottom,
		};
		let earliest = loop {
			let page = host.join_due_page(fired.at(), FORGET_PASS_BATCH, &start)?;
			if page.due.is_empty() {
				break page.next;
			}
			let mut order: Vec<GroupId> = Vec::new();
			let mut by_group: HashMap<GroupId, Vec<(JoinSide, JoinDueEntry)>> = HashMap::new();
			for entry in &page.due {
				let side = Self::side_of(entry.side)?;
				by_group.entry(entry.group)
					.or_insert_with(|| {
						order.push(entry.group);
						Vec::new()
					})
					.push((side, *entry));
			}
			for group in &order {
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
				if seen.insert(*group) {
					emptied.push(*group);
				}
			}
			host.join_forget_free(&page.due)?;
			if !page.more {
				break page.next;
			}
			start = match page.resume {
				Some(cursor) => DueStart::After(cursor),
				None => break page.next,
			};
		};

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

		reifydb_assertions! {
			let scanned = host.join_forget_min()?;
			assert!(
				scanned == earliest,
				"the drain read {earliest:?} as the first instant past {fired:?}, but the index now \
				 holds {scanned:?}; arming the forget pass timer on a stale read leaves a row \
				 unforgotten until the next fire"
			);
		}
		self.forget.settle(earliest);
		self.resync_timer(host, stalled.then_some(retry))
	}
}
