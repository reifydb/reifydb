// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroUsize, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::view::Row as DiffRow, tag::ValueKind};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	interface::{
		catalog::flow::OperatorId,
		change::{BatchPlace, Diff},
	},
	key::operator::state::{KeyspaceId, group::GroupId},
	state::{
		operator_queue::OperatorQueueEntry,
		timer::{TimerKind, TimerMove},
	},
};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	row_number::RowNumber,
};

use crate::{
	error::SdkError,
	flow::{
		operator::{
			OperatorMetadata,
			binding::state::PortState,
			column::{operator::OperatorColumn, row::Row, sink::in_process::InProcessRowSink},
			context::{
				CustomClass, GuestContext, GuestEmit, GuestEmitContext, GuestUpdateEmit, StateTarget,
				Target, WindowClass,
				check::{
					check_emitted, check_row_number_keys, reject_reserved_kind, reject_unique_rearm,
				},
				classed::ClassedState,
			},
		},
		port::{CallInfo, EmitDiff, HostPort},
	},
};

type RowColumns = &'static [(&'static str, ValueKind, bool)];

pub struct PortContext<'a, P> {
	port: &'a mut P,
	operator: OperatorId,
	info: CallInfo,
	page: NonZeroUsize,
	name: &'static str,
	output_columns: &'static [OperatorColumn],
	refused: Option<RowColumns>,
}

impl<'a, P: HostPort> PortContext<'a, P> {
	pub fn of<M: OperatorMetadata>(
		port: &'a mut P,
		operator: OperatorId,
		info: CallInfo,
		page: NonZeroUsize,
	) -> Self {
		Self {
			port,
			operator,
			info,
			page,
			name: M::NAME,
			output_columns: M::OUTPUT_COLUMNS,
			refused: None,
		}
	}

	pub fn finish(self) -> Result<(), SdkError> {
		match self.refused {
			Some(columns) => check_emitted(self.name, self.output_columns, &[columns]),
			None => Ok(()),
		}
	}

	fn sink<R: Row>(&mut self, row_capacity: usize) -> Result<InProcessRowSink, SdkError> {
		let sink = InProcessRowSink::new(R::COLUMNS, self.output_columns, row_capacity).and_then(|sink| {
			check_emitted(self.name, self.output_columns, &[R::COLUMNS])?;
			Ok(sink)
		});
		if sink.is_err() {
			self.refused.get_or_insert(R::COLUMNS);
		}
		sink
	}
}

pub struct PortEmit<'a, P> {
	port: &'a mut P,
	target: Target,
	sink: InProcessRowSink,
	diff: fn(Vec<DiffRow>) -> Diff,
}

impl<P: HostPort> GuestEmit for PortEmit<'_, P> {
	type Sink = InProcessRowSink;

	fn sink(&mut self) -> &mut InProcessRowSink {
		&mut self.sink
	}

	fn finish(self, row_numbers: &[RowNumber], times: &[DateTime]) -> Result<(), SdkError> {
		let rows = self.sink.finish(row_numbers.to_vec(), times)?;
		self.port.emit(EmitDiff {
			target: self.target,
			diff: (self.diff)(rows),
		})
	}
}

pub struct PortUpdateEmit<'a, P> {
	port: &'a mut P,
	target: Target,
	pre: InProcessRowSink,
	post: InProcessRowSink,
}

impl<P: HostPort> GuestUpdateEmit for PortUpdateEmit<'_, P> {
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
		let pre = self.pre.finish(row_numbers.to_vec(), pre_times)?;
		let post = self.post.finish(row_numbers.to_vec(), post_times)?;
		self.port.emit(EmitDiff {
			target: self.target,
			diff: Diff::update(pre, post),
		})
	}
}

impl<P: HostPort> StateTarget for PortContext<'_, P> {
	fn state_target(&mut self, operator: OperatorId) -> Result<(), SdkError> {
		self.port.state_target(operator)
	}
}

impl<P: HostPort> GuestEmitContext for PortContext<'_, P> {
	type InsertEmit<'e>
		= PortEmit<'e, P>
	where
		Self: 'e;
	type UpdateEmit<'e>
		= PortUpdateEmit<'e, P>
	where
		Self: 'e;
	type RemoveEmit<'e>
		= PortEmit<'e, P>
	where
		Self: 'e;

	fn operator_id(&self) -> OperatorId {
		self.operator
	}

	fn batch_time(&self) -> DateTime {
		self.info.batch_time
	}

	fn batch_place(&self) -> BatchPlace {
		BatchPlace {
			continues: self.info.continues,
			more: self.info.more,
		}
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		self.port.get_or_create_row_numbers(group, keys)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		self.port.get_or_create_row_numbers_for_groups(groups)
	}

	fn get_row_numbers(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		self.port.get_row_numbers(group, keys)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		check_row_number_keys(keys)?;
		if keys.is_empty() {
			return Ok(());
		}
		self.port.remove_row_number(group, keys)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		if groups.is_empty() {
			return Ok(());
		}
		self.port.remove_row_number_for_group(groups)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, SdkError> {
		self.port.mint_row_numbers(count)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		self.port.get_row_numbers_for_groups(groups)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), SdkError> {
		self.port.set_row_numbers_for_groups(rows)
	}

	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		reject_reserved_kind(kind)?;
		self.port.arm_timer(due, kind, key)
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		reject_reserved_kind(kind)?;
		self.port.disarm_timer(due, kind, key)
	}

	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError> {
		reject_reserved_kind(kind)?;
		reject_unique_rearm(kind)?;
		self.port.rearm_timers(kind, moves)
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, SdkError> {
		self.port.flow_watermark()
	}

	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, SdkError> {
		self.port.dictionary_find(dictionary, values)
	}

	fn dictionary_intern(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, SdkError> {
		self.port.dictionary_intern(dictionary, values)
	}

	fn insert_emit<R: Row>(&mut self, target: Target, row_capacity: usize) -> Result<PortEmit<'_, P>, SdkError> {
		Ok(PortEmit {
			sink: self.sink::<R>(row_capacity)?,
			port: self.port,
			target,
			diff: Diff::insert,
		})
	}

	fn update_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<PortUpdateEmit<'_, P>, SdkError> {
		Ok(PortUpdateEmit {
			pre: self.sink::<R>(row_capacity)?,
			post: InProcessRowSink::new(R::COLUMNS, self.output_columns, row_capacity)?,
			port: self.port,
			target,
		})
	}

	fn remove_emit<R: Row>(&mut self, target: Target, row_capacity: usize) -> Result<PortEmit<'_, P>, SdkError> {
		Ok(PortEmit {
			sink: self.sink::<R>(row_capacity)?,
			port: self.port,
			target,
			diff: Diff::remove,
		})
	}
}

impl<C, P: HostPort> GuestContext<C> for PortContext<'_, P> {
	type State<'s>
		= ClassedState<PortState<'s, P>, C>
	where
		Self: 's,
		C: CustomClass;
	type WindowState<'s>
		= PortState<'s, P>
	where
		Self: 's;

	fn state_forgets_groups(&self) -> bool {
		self.info.forgets_groups
	}

	fn state(&mut self) -> ClassedState<PortState<'_, P>, C>
	where
		C: CustomClass,
	{
		ClassedState::new(PortState::new(self.port, C::CLASS, self.page))
	}

	fn window_state(&mut self) -> PortState<'_, P>
	where
		C: WindowClass,
	{
		PortState::new(self.port, C::CLASS, self.page)
	}

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError>
	where
		C: WindowClass,
	{
		self.port.forget_group_identities(groups, limit)
	}

	fn forget_groups_at_flush(&mut self, groups: &[GroupId]) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		self.port.forget_groups_at_flush(groups)
	}

	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		self.port.operator_queue_push(queue, rows)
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
		self.port.operator_queue_pop(queue, from, through, limit)
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass,
	{
		self.port.operator_queue_first(queue, from)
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
		self.port.operator_queue_peek(queue, from, limit)
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		self.port.operator_queue_remove(queue, keys)
	}
}
