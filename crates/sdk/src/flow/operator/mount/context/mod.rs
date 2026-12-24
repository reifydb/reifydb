// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{marker::PhantomData, mem, ops::Bound};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::OperatorState, pod::EncodedPodRow},
	tag::ValueKind,
};
use reifydb_flow_async::operator::{EmittedDiffs, TargetedDiffs, host::HostContext};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	common::OperatorClass,
	error::CoreError,
	interface::{catalog::flow::OperatorId, change::Diff},
	key::operator::state::{KeyspaceId, group::GroupId},
	state::{
		operator_queue::OperatorQueueEntry,
		timer::{TimerKind, TimerMove},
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
	error::SdkError,
	flow::operator::{
		column::{operator::OperatorColumn, row::Row, sink::in_process::InProcessRowSink},
		context::{
			CustomClass, GuestContext, GuestEmit, GuestEmitContext, GuestUpdateEmit, StateTarget, Target,
			WindowClass, check::check_row_number_keys,
		},
		state::{decode_payload, encode_payload},
	},
};

mod state;

fn to_sdk_err<E: ToString>(e: E) -> SdkError {
	SdkError::Other(e.to_string())
}

fn reject_reserved_kind(kind: TimerKind) -> Result<(), SdkError> {
	if kind == TimerKind::ForgetPass {
		return Err(ValueError::from(CoreError::OperatorTimerKindReserved {
			kind: kind.name(),
		})
		.into());
	}
	Ok(())
}

fn reject_unique_rearm(kind: TimerKind) -> Result<(), SdkError> {
	if kind.is_unique() {
		return Err(ValueError::from(CoreError::OperatorTimerKindNotBatched {
			kind: kind.name(),
		})
		.into());
	}
	Ok(())
}

fn decode<T: OperatorState>(row: &EncodedPodRow) -> Result<T, SdkError> {
	decode_payload(row)
}

fn encode<T: OperatorState>(value: &T) -> Result<EncodedPodRow, SdkError> {
	encode_payload(value)
}

pub struct InProcessContext<'a> {
	host: *mut (dyn HostContext + 'a),
	operator: OperatorId,
	batch_time: DateTime,
	diffs: EmittedDiffs,
	emitted: Vec<&'static [(&'static str, ValueKind, bool)]>,
	output_columns: &'static [OperatorColumn],
	_marker: PhantomData<&'a mut (dyn HostContext + 'a)>,
}

impl<'a> InProcessContext<'a> {
	pub fn new(
		host: &'a mut (dyn HostContext + 'a),
		operator: OperatorId,
		output_columns: &'static [OperatorColumn],
	) -> Self {
		let batch_time = host.batch_time();
		Self {
			host: host as *mut (dyn HostContext + 'a),
			operator,
			batch_time,
			diffs: EmittedDiffs::default(),
			emitted: Vec::new(),
			output_columns,
			_marker: PhantomData,
		}
	}

	pub fn take_diffs(&mut self) -> Result<TargetedDiffs, ValueError> {
		self.diffs.take(self.operator)
	}

	fn diffs_for(&mut self, target: Target) -> &mut Vec<Diff> {
		match target {
			Target::All => self.diffs.all(),
			Target::Member(member) => self.diffs.member(member),
		}
	}

	pub(crate) fn take_emitted(&mut self) -> Vec<&'static [(&'static str, ValueKind, bool)]> {
		mem::take(&mut self.emitted)
	}
}

pub struct InProcessInsertEmit<'a> {
	sink: InProcessRowSink,
	diffs: &'a mut Vec<Diff>,
}

impl GuestEmit for InProcessInsertEmit<'_> {
	type Sink = InProcessRowSink;
	fn sink(&mut self) -> &mut InProcessRowSink {
		&mut self.sink
	}
	fn finish(self, row_numbers: &[RowNumber], times: &[DateTime]) -> Result<(), SdkError> {
		let rows = self.sink.finish(row_numbers.to_vec(), times)?;
		self.diffs.push(Diff::insert(rows));
		Ok(())
	}
}

pub struct InProcessRemoveEmit<'a> {
	sink: InProcessRowSink,
	diffs: &'a mut Vec<Diff>,
}

impl GuestEmit for InProcessRemoveEmit<'_> {
	type Sink = InProcessRowSink;
	fn sink(&mut self) -> &mut InProcessRowSink {
		&mut self.sink
	}
	fn finish(self, row_numbers: &[RowNumber], times: &[DateTime]) -> Result<(), SdkError> {
		let rows = self.sink.finish(row_numbers.to_vec(), times)?;
		self.diffs.push(Diff::remove(rows));
		Ok(())
	}
}

pub struct InProcessUpdateEmit<'a> {
	pre: InProcessRowSink,
	post: InProcessRowSink,
	diffs: &'a mut Vec<Diff>,
}

impl GuestUpdateEmit for InProcessUpdateEmit<'_> {
	type Sink = InProcessRowSink;
	fn pre(&mut self) -> &mut InProcessRowSink {
		&mut self.pre
	}
	fn post(&mut self) -> &mut InProcessRowSink {
		&mut self.post
	}
	fn finish(
		self,
		row_numbers: &[RowNumber],
		pre_times: &[DateTime],
		post_times: &[DateTime],
	) -> Result<(), SdkError> {
		let pre_rows = self.pre.finish(row_numbers.to_vec(), pre_times)?;
		let post_rows = self.post.finish(row_numbers.to_vec(), post_times)?;
		self.diffs.push(Diff::update(pre_rows, post_rows));
		Ok(())
	}
}

pub struct InProcessState<'a> {
	host: *mut (dyn HostContext + 'a),
	class: OperatorClass,
	_marker: PhantomData<&'a mut (dyn HostContext + 'a)>,
}

pub struct InProcessClassState<'a, C> {
	state: InProcessState<'a>,
	_class: PhantomData<fn() -> C>,
}

impl StateTarget for InProcessContext<'_> {
	fn state_target(&mut self, operator: OperatorId) -> Result<(), SdkError> {
		// SAFETY: host is the live &'a mut dyn HostContext this context was built from; &mut self makes it
		// unique.
		unsafe { (*self.host).state_target(operator) }.map_err(to_sdk_err)
	}
}

impl GuestEmitContext for InProcessContext<'_> {
	type InsertEmit<'a>
		= InProcessInsertEmit<'a>
	where
		Self: 'a;
	type UpdateEmit<'a>
		= InProcessUpdateEmit<'a>
	where
		Self: 'a;
	type RemoveEmit<'a>
		= InProcessRemoveEmit<'a>
	where
		Self: 'a;

	fn operator_id(&self) -> OperatorId {
		self.operator
	}
	fn batch_time(&self) -> DateTime {
		self.batch_time
	}
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		reject_reserved_kind(kind)?;
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).arm_timer(due, kind, key) }.map_err(to_sdk_err)
	}
	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		reject_reserved_kind(kind)?;
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).disarm_timer(due, kind, key) }.map_err(to_sdk_err)
	}
	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError> {
		reject_reserved_kind(kind)?;
		reject_unique_rearm(kind)?;
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).rearm_timers(kind, moves) }.map_err(to_sdk_err)
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).flow_watermark() }.map_err(to_sdk_err)
	}
	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).dictionary_find(dictionary, values) }.map_err(to_sdk_err)
	}
	fn dictionary_intern(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		let host = unsafe { &mut *self.host };
		let resolved = host
			.dictionary(dictionary)
			.map_err(to_sdk_err)?
			.ok_or_else(|| SdkError::Other(format!("dictionary {} not found", dictionary.0)))?;
		host.dictionary_intern(&resolved, values).map_err(to_sdk_err)
	}
	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).get_or_create_row_numbers(group, keys) }.map_err(to_sdk_err)
	}
	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).get_or_create_row_numbers_for_groups(groups) }.map_err(to_sdk_err)
	}
	fn get_row_numbers(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).get_row_numbers(group, keys) }.map_err(to_sdk_err)
	}
	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		check_row_number_keys(keys)?;
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).remove_row_number(group, keys) }.map_err(to_sdk_err)
	}
	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).remove_row_number_for_group(groups) }.map_err(to_sdk_err)
	}
	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).mint_row_numbers(count) }.map_err(to_sdk_err)
	}
	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).get_row_numbers_for_groups(groups) }.map_err(to_sdk_err)
	}
	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).set_row_numbers_for_groups(rows) }.map_err(to_sdk_err)
	}
	fn insert_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<InProcessInsertEmit<'_>, SdkError> {
		self.emitted.push(R::COLUMNS);
		Ok(InProcessInsertEmit {
			sink: InProcessRowSink::new(R::COLUMNS, self.output_columns, row_capacity)?,
			diffs: self.diffs_for(target),
		})
	}
	fn update_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<InProcessUpdateEmit<'_>, SdkError> {
		self.emitted.push(R::COLUMNS);
		Ok(InProcessUpdateEmit {
			pre: InProcessRowSink::new(R::COLUMNS, self.output_columns, row_capacity)?,
			post: InProcessRowSink::new(R::COLUMNS, self.output_columns, row_capacity)?,
			diffs: self.diffs_for(target),
		})
	}
	fn remove_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<InProcessRemoveEmit<'_>, SdkError> {
		self.emitted.push(R::COLUMNS);
		Ok(InProcessRemoveEmit {
			sink: InProcessRowSink::new(R::COLUMNS, self.output_columns, row_capacity)?,
			diffs: self.diffs_for(target),
		})
	}
}

impl<C> GuestContext<C> for InProcessContext<'_> {
	type State<'s>
		= InProcessClassState<'s, C>
	where
		Self: 's,
		C: CustomClass;
	type WindowState<'s>
		= InProcessState<'s>
	where
		Self: 's;

	fn state_forgets_groups(&self) -> bool {
		// SAFETY: host is the &'a mut dyn HostContext this context was built from, and &self keeps that borrow
		// live for this read.
		unsafe { (*self.host).state_forgets_groups() }
	}

	fn state(&mut self) -> InProcessClassState<'_, C>
	where
		C: CustomClass,
	{
		InProcessClassState {
			state: InProcessState {
				host: self.host,
				class: C::CLASS,
				_marker: PhantomData,
			},
			_class: PhantomData,
		}
	}
	fn window_state(&mut self) -> InProcessState<'_>
	where
		C: WindowClass,
	{
		InProcessState {
			host: self.host,
			class: C::CLASS,
			_marker: PhantomData,
		}
	}
	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError>
	where
		C: WindowClass,
	{
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).forget_group_identities(groups, limit) }.map_err(to_sdk_err)
	}
	fn forget_groups_at_flush(&mut self, groups: &[GroupId]) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).forget_at_flush(groups) }.map_err(to_sdk_err)
	}
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).operator_queue_push(queue, rows) }.map_err(to_sdk_err)
	}
	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass,
	{
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).operator_queue_pop(queue, from, through, limit) }.map_err(to_sdk_err)
	}
	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass,
	{
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).operator_queue_first(queue, from) }.map_err(to_sdk_err)
	}
	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass,
	{
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).operator_queue_peek(queue, from, limit) }.map_err(to_sdk_err)
	}
	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		// SAFETY: host is the &'a mut dyn HostContext this context was built from; PhantomData keeps
		// that borrow live for 'a and &mut self makes the deref unique.
		unsafe { (*self.host).operator_queue_remove(queue, keys) }.map_err(to_sdk_err)
	}
}

#[cfg(test)]
mod tests;
