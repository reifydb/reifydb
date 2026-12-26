// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroUsize, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_async::operator::{EmittedDiffs, TargetedDiffs, host::HostContext};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	common::OperatorClass,
	interface::catalog::flow::OperatorId,
	internal_err, internal_error,
	key::operator::state::{
		GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::GroupStateRange,
		mask::KeyspaceMask,
	},
	state::{
		batch::StateBatch,
		operator_queue::OperatorQueueEntry,
		timer::{ScannedCell, TimerKind, TimerMove},
	},
};
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::context::Target,
		port::{EmitDiff, HostPort, RangePage},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		row_number::RowNumber,
	},
};

use crate::{
	dispatcher::check::{
		batched_timers, cells_queued, class_framed, class_keyspace, guest_timer, is_empty_range, no_root,
		queue_keys, queue_width, row_number_keys, windowed,
	},
	emit::EmitCheck,
};

mod check;

pub struct HostDispatcher<'a> {
	host: &'a mut (dyn HostContext + 'a),
	operator: OperatorId,
	class: OperatorClass,
	output: &'a EmitCheck,
	emitted: EmittedDiffs,
	failure: Option<ValueError>,
}

impl<'a> HostDispatcher<'a> {
	pub fn new(
		host: &'a mut (dyn HostContext + 'a),
		operator: OperatorId,
		class: OperatorClass,
		output: &'a EmitCheck,
	) -> Self {
		Self {
			host,
			operator,
			class,
			output,
			emitted: EmittedDiffs::default(),
			failure: None,
		}
	}

	pub fn failure(&self) -> Option<&ValueError> {
		self.failure.as_ref()
	}

	pub fn finish(mut self) -> Result<TargetedDiffs, ValueError> {
		if let Some(failure) = self.failure {
			return Err(failure);
		}
		let diffs = self.emitted.take(self.operator)?;
		self.output.check(self.host, &diffs)?;
		Ok(diffs)
	}

	fn answer<R>(&mut self, call: impl FnOnce(&mut Self) -> Result<R, ValueError>) -> Result<R, SdkError> {
		call(self).map_err(|failure| {
			let told = ValueError(failure.0.clone());
			self.failure.get_or_insert(failure);
			SdkError::Engine(told)
		})
	}

	fn keyspace_range(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
	) -> Result<Option<GroupStateRange>, ValueError> {
		class_keyspace(self.class, keyspace)?;
		let range = GroupStateRange::Keyspace {
			group,
			keyspace,
			start: start.map(<[u8]>::to_vec),
			end: end.map(<[u8]>::to_vec),
		};
		Ok((!is_empty_range(self.operator, &range)).then_some(range))
	}
}

fn suffix_of(key: &GroupStateKey) -> Result<Vec<u8>, ValueError> {
	OperatorStateKey::decode_inner(key.as_slice())
		.map(|(_, _, suffix)| suffix.to_vec())
		.ok_or_else(|| internal_error!("a state range answered a key of {} bytes", key.as_slice().len()))
}

impl HostPort for HostDispatcher<'_> {
	fn state_target(&mut self, operator: OperatorId) -> Result<(), SdkError> {
		self.answer(|this| this.host.state_target(operator))
	}

	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, SdkError> {
		self.answer(|this| {
			class_framed(this.class, keys)?;
			this.host.state_get(keys)
		})
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError> {
		self.answer(|this| {
			class_framed(this.class, rows.iter().map(|(key, _)| key))?;
			match rows.is_empty() {
				true => Ok(()),
				false => this.host.state_set(rows),
			}
		})
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		self.answer(|this| {
			class_framed(this.class, keys)?;
			match keys.is_empty() {
				true => Ok(()),
				false => this.host.state_remove(keys),
			}
		})
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError> {
		self.answer(|this| {
			class_framed(this.class, &keys)?;
			this.host.state_batch(keys)
		})
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), SdkError> {
		self.answer(|this| {
			class_framed(this.class, (0..batch.len()).map(|slot| batch.key(slot)))?;
			this.host.state_write_batch(batch)
		})
	}

	fn state_range(
		&mut self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		page: NonZeroUsize,
	) -> Result<RangePage, SdkError> {
		self.answer(|this| {
			let mut rows = Vec::new();
			if let Some(range) = this.keyspace_range(group, keyspace, start, end)? {
				let limit = (page != NonZeroUsize::MAX).then_some(page.get());
				this.host.state_range_limited_visit(range, limit, &mut |key, row| {
					rows.push((key, row));
					Ok(())
				})?;
			}
			let resume = match rows.last() {
				Some((key, _)) if rows.len() >= page.get() => Some(Bound::Excluded(suffix_of(key)?)),
				_ => None,
			};
			Ok(RangePage {
				rows,
				resume,
			})
		})
	}

	fn state_last(
		&mut self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
	) -> Result<Option<(GroupStateKey, EncodedPodRow)>, SdkError> {
		self.answer(|this| match this.keyspace_range(group, keyspace, start, end)? {
			Some(range) => this.host.state_last(range),
			None => Ok(None),
		})
	}

	fn state_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError> {
		self.answer(|this| {
			windowed(this.class, "state_sweep")?;
			let sweep =
				this.host.group_sweep(groups, limit, KeyspaceMask::windowed().intersect(keyspaces))?;
			Ok((sweep.rows, sweep.complete))
		})
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, SdkError> {
		self.answer(|this| {
			windowed(this.class, "take_scanned_cells")?;
			this.host.take_scanned_cells()
		})
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		self.answer(|this| this.host.get_or_create_row_numbers(group, keys))
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		self.answer(|this| this.host.get_or_create_row_numbers_for_groups(groups))
	}

	fn get_row_numbers(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		self.answer(|this| this.host.get_row_numbers(group, keys))
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		self.answer(|this| {
			row_number_keys(keys)?;
			this.host.remove_row_number(group, keys)
		})
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		self.answer(|this| this.host.remove_row_number_for_group(groups))
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, SdkError> {
		self.answer(|this| this.host.mint_row_numbers(count))
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		self.answer(|this| this.host.get_row_numbers_for_groups(groups))
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), SdkError> {
		self.answer(|this| this.host.set_row_numbers_for_groups(rows))
	}

	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		self.answer(|this| {
			guest_timer(this.class, kind)?;
			if kind == TimerKind::CellClose {
				cells_queued(this.host)?;
			}
			this.host.arm_timer(due, kind, key)
		})
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		self.answer(|this| {
			guest_timer(this.class, kind)?;
			this.host.disarm_timer(due, kind, key)
		})
	}

	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError> {
		self.answer(|this| {
			batched_timers(this.class, kind, moves)?;
			this.host.rearm_timers(kind, moves)
		})
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, SdkError> {
		self.answer(|this| this.host.flow_watermark())
	}

	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, SdkError> {
		self.answer(|this| this.host.dictionary_find(dictionary, values))
	}

	fn dictionary_intern(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, SdkError> {
		self.answer(|this| match this.host.dictionary(dictionary)? {
			Some(resolved) => this.host.dictionary_intern(&resolved, values),
			None => internal_err!("dictionary {} not found", dictionary.0),
		})
	}

	fn emit(&mut self, emit: EmitDiff) -> Result<(), SdkError> {
		match emit.target {
			Target::All => self.emitted.all(),
			Target::Member(member) => self.emitted.member(member),
		}
		.push(emit.diff);
		Ok(())
	}

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError> {
		self.answer(|this| {
			windowed(this.class, "forget_group_identities")?;
			no_root(groups, "forget_group_identities")?;
			this.host.forget_group_identities(groups, limit)
		})
	}

	fn forget_groups_at_flush(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		self.answer(|this| {
			windowed(this.class, "forget_groups_at_flush")?;
			no_root(groups, "forget_groups_at_flush")?;
			this.host.forget_at_flush(groups)
		})
	}

	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), SdkError> {
		self.answer(|this| {
			queue_keys(this.class, queue, rows.iter().map(|(key, _)| key))?;
			this.host.operator_queue_push(queue, rows)
		})
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError> {
		self.answer(|this| {
			queue_width(this.class, queue)?;
			this.host.operator_queue_pop(queue, from, through, limit)
		})
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, SdkError> {
		self.answer(|this| {
			queue_width(this.class, queue)?;
			this.host.operator_queue_first(queue, from)
		})
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError> {
		self.answer(|this| {
			queue_width(this.class, queue)?;
			this.host.operator_queue_peek(queue, from, limit)
		})
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		self.answer(|this| {
			queue_keys(this.class, queue, keys)?;
			this.host.operator_queue_remove(queue, keys)
		})
	}
}

#[cfg(test)]
mod tests;
