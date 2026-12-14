// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod guest_state;
mod target;

use core::ffi::c_void;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::{EncodedOperatorRow, state::OperatorState},
		pod::EncodedPodRow,
		shape::RowShape,
	},
};
use reifydb_core::{
	common::OperatorClass,
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	state::{
		batch::StateBatch,
		timer::{TimerKind, TimerMove},
	},
};
use reifydb_flow_async::operator::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	row_number::RowNumber,
};

use crate::{
	common::extern_c::{
		binding::builder::{EmittedRows, RowEmitter},
		wire::callbacks::builder::EmitDiffKind,
	},
	error::SdkError,
	flow::operator::{
		change::{decode_shape, read_buffer},
		column::row::Row,
		context::{
			ClassState, CustomClass, GuestBound, GuestContext, GuestEmit, GuestEmitContext, GuestState,
			GuestUpdateEmit, Target, WindowClass, check_class_batch, class_framed, class_keyspace,
		},
		extern_c::{
			binding::{
				dictionary::{raw_find, raw_intern},
				sink::ExternCRowSink,
				state::{
					row_number::{
						forget_group_identities, get_or_create_row_numbers,
						get_or_create_row_numbers_for_groups, get_row_numbers,
						get_row_numbers_for_groups, mint_row_numbers, remove_row_number,
						remove_row_number_for_group, set_row_numbers_for_groups,
					},
					timer::{arm_timer, disarm_timer, flow_watermark, rearm_timers},
				},
			},
			wire::context::ExternCContextRaw,
		},
		state::State,
	},
};

pub struct ExternCInsertEmit<'a> {
	emitter: RowEmitter<'a>,
	sink: ExternCRowSink,
}

impl GuestEmit for ExternCInsertEmit<'_> {
	type Sink = ExternCRowSink;
	fn sink(&mut self) -> &mut ExternCRowSink {
		&mut self.sink
	}
	fn finish(self, row_numbers: &[RowNumber], times: &[DateTime]) -> Result<(), SdkError> {
		let mut emitter = self.emitter;
		let rows = self.sink.finish()?;
		let rows = row_slices(&rows);
		emitter.emit(
			EmitDiffKind::Insert,
			None,
			Some(EmittedRows {
				rows: &rows,
				row_numbers,
				times,
			}),
		)
	}
}

pub struct ExternCRemoveEmit<'a> {
	emitter: RowEmitter<'a>,
	sink: ExternCRowSink,
}

impl GuestEmit for ExternCRemoveEmit<'_> {
	type Sink = ExternCRowSink;
	fn sink(&mut self) -> &mut ExternCRowSink {
		&mut self.sink
	}
	fn finish(self, row_numbers: &[RowNumber], times: &[DateTime]) -> Result<(), SdkError> {
		let mut emitter = self.emitter;
		let rows = self.sink.finish()?;
		let rows = row_slices(&rows);
		emitter.emit(
			EmitDiffKind::Remove,
			Some(EmittedRows {
				rows: &rows,
				row_numbers,
				times,
			}),
			None,
		)
	}
}

pub struct ExternCUpdateEmit<'a> {
	emitter: RowEmitter<'a>,
	pre: ExternCRowSink,
	post: ExternCRowSink,
}

impl GuestUpdateEmit for ExternCUpdateEmit<'_> {
	type Sink = ExternCRowSink;
	fn pre(&mut self) -> &mut ExternCRowSink {
		&mut self.pre
	}
	fn post(&mut self) -> &mut ExternCRowSink {
		&mut self.post
	}
	fn finish(
		self,
		row_numbers: &[RowNumber],
		pre_times: &[DateTime],
		post_times: &[DateTime],
	) -> Result<(), SdkError> {
		let mut emitter = self.emitter;
		let pre = self.pre.finish()?;
		let post = self.post.finish()?;
		let pre = row_slices(&pre);
		let post = row_slices(&post);
		emitter.emit(
			EmitDiffKind::Update,
			Some(EmittedRows {
				rows: &pre,
				row_numbers,
				times: pre_times,
			}),
			Some(EmittedRows {
				rows: &post,
				row_numbers,
				times: post_times,
			}),
		)
	}
}

fn row_slices(rows: &[EncodedOperatorRow]) -> Vec<&[u8]> {
	rows.iter().map(EncodedOperatorRow::as_slice).collect()
}

pub struct ExternCContext {
	pub(crate) ctx: *mut ExternCContextRaw,
	target: Option<OperatorId>,
}

impl ExternCContext {
	pub fn new(ctx: *mut ExternCContextRaw) -> Self {
		assert!(!ctx.is_null(), "ExternCContextRaw pointer must not be null");
		Self {
			ctx,
			target: None,
		}
	}

	pub fn operator_id(&self) -> OperatorId {
		// SAFETY: ExternCContext::new asserts self.ctx is non-null, and the host keeps the
		// ExternCContextRaw alive and aligned for at least the lifetime of &self.
		unsafe { OperatorId((*self.ctx).operator_id) }
	}

	pub fn state(&mut self) -> State<'_> {
		State::new(self)
	}

	pub fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		arm_timer(self, due, kind, key)
	}

	pub fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		disarm_timer(self, due, kind, key)
	}

	pub fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError> {
		rearm_timers(self, kind, moves)
	}

	pub fn flow_watermark(&mut self) -> Result<Option<DateTime>, SdkError> {
		flow_watermark(self)
	}

	pub fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		get_or_create_row_numbers(self, group, keys)
	}

	pub fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		get_or_create_row_numbers_for_groups(self, groups)
	}

	pub fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, SdkError> {
		get_row_numbers(self, group, keys)
	}

	pub fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		remove_row_number(self, group, keys)
	}

	pub fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		remove_row_number_for_group(self, groups)
	}

	pub fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, SdkError> {
		mint_row_numbers(self, count)
	}

	pub fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		get_row_numbers_for_groups(self, groups)
	}

	pub fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), SdkError> {
		set_row_numbers_for_groups(self, rows)
	}

	pub fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError> {
		forget_group_identities(self, groups, limit)
	}

	pub fn emitter(&mut self, target: Target) -> RowEmitter<'_> {
		// SAFETY: ExternCContext::new asserts self.ctx is non-null, and the host keeps the
		// ExternCContextRaw alive and aligned for at least the lifetime of &self.
		RowEmitter::new(self.ctx as *mut c_void, unsafe { (*self.ctx).callbacks.builder }, target.to_wire())
	}

	pub(crate) fn output_shape(&self) -> Result<RowShape, SdkError> {
		// SAFETY: ExternCContext::new asserts self.ctx is non-null, and the host keeps the
		// ExternCContextRaw and its output shape buffer alive for at least the lifetime of &self.
		let bytes = unsafe { read_buffer(&(*self.ctx).output_shape) };
		decode_shape(bytes)
	}
}

pub struct ClassFramedState<'a> {
	state: State<'a>,
	class: OperatorClass,
}

impl GuestState for ClassFramedState<'_> {
	fn get<T: OperatorState>(&self, keys: &[GroupStateKey]) -> Result<Vec<Option<T>>, SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		State::get(&self.state, keys)
	}
	fn set<T: OperatorState>(&mut self, rows: &[(GroupStateKey, T)]) -> Result<(), SdkError> {
		for (key, _) in rows {
			class_framed(self.class, key)?;
		}
		State::set(&mut self.state, rows)
	}
	fn remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		State::remove(&mut self.state, keys)
	}
	fn contains(&self, keys: &[GroupStateKey]) -> Result<Vec<bool>, SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		State::contains(&self.state, keys)
	}
	fn get_bytes(
		&self,
		keys: &[GroupStateKey],
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		State::get_bytes(&self.state, keys, visit)
	}

	fn set_bytes(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError> {
		for (key, _) in &rows {
			class_framed(self.class, key)?;
		}
		State::set_bytes(&mut self.state, rows)
	}

	fn remove_bytes(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		State::remove(&mut self.state, keys)
	}

	fn batch_bytes(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError> {
		for key in &keys {
			class_framed(self.class, key)?;
		}
		State::batch_bytes(&mut self.state, keys)
	}

	fn write_batch_bytes(&mut self, batch: StateBatch) -> Result<(), SdkError> {
		check_class_batch(self.class, &batch)?;
		State::write_batch_bytes(&mut self.state, batch)
	}

	fn range_bytes_visit(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: GuestBound<'_>,
		end: GuestBound<'_>,
		limit: Option<usize>,
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		class_keyspace(self.class, keyspace)?;
		State::range_bytes_visit(&self.state, group, keyspace, start, end, limit, visit)
	}

	fn sweep_bytes(
		&self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError> {
		State::sweep_bytes(&self.state, groups, limit, keyspaces)
	}
}

impl GuestEmitContext for ExternCContext {
	type InsertEmit<'a> = ExternCInsertEmit<'a>;
	type UpdateEmit<'a> = ExternCUpdateEmit<'a>;
	type RemoveEmit<'a> = ExternCRemoveEmit<'a>;

	fn operator_id(&self) -> OperatorId {
		ExternCContext::operator_id(self)
	}
	fn batch_time(&self) -> DateTime {
		// SAFETY: ExternCContext::new asserts self.ctx is non-null, and the host keeps the
		// ExternCContextRaw alive and aligned for at least the lifetime of &self.
		DateTime::from_nanos(unsafe { (*self.ctx).batch_time_nanos })
	}
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		ExternCContext::arm_timer(self, due, kind, key)
	}
	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		ExternCContext::disarm_timer(self, due, kind, key)
	}
	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError> {
		ExternCContext::rearm_timers(self, kind, moves)
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, SdkError> {
		ExternCContext::flow_watermark(self)
	}
	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, SdkError> {
		raw_find(self, dictionary, values)
	}
	fn dictionary_intern(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, SdkError> {
		raw_intern(self, dictionary, values)
	}
	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		ExternCContext::get_or_create_row_numbers(self, group, keys)
	}
	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		ExternCContext::get_or_create_row_numbers_for_groups(self, groups)
	}
	fn get_row_numbers(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		ExternCContext::get_row_numbers(self, group, keys)
	}
	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		ExternCContext::remove_row_number(self, group, keys)
	}
	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		ExternCContext::remove_row_number_for_group(self, groups)
	}
	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, SdkError> {
		ExternCContext::mint_row_numbers(self, count)
	}
	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		ExternCContext::get_row_numbers_for_groups(self, groups)
	}
	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), SdkError> {
		ExternCContext::set_row_numbers_for_groups(self, rows)
	}
	fn insert_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<ExternCInsertEmit<'_>, SdkError> {
		let sink = ExternCRowSink::new::<R>(self.output_shape()?, row_capacity)?;
		Ok(ExternCInsertEmit {
			emitter: self.emitter(target),
			sink,
		})
	}
	fn update_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<ExternCUpdateEmit<'_>, SdkError> {
		let shape = self.output_shape()?;
		let pre = ExternCRowSink::new::<R>(shape.clone(), row_capacity)?;
		let post = ExternCRowSink::new::<R>(shape, row_capacity)?;
		Ok(ExternCUpdateEmit {
			emitter: self.emitter(target),
			pre,
			post,
		})
	}
	fn remove_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<ExternCRemoveEmit<'_>, SdkError> {
		let sink = ExternCRowSink::new::<R>(self.output_shape()?, row_capacity)?;
		Ok(ExternCRemoveEmit {
			emitter: self.emitter(target),
			sink,
		})
	}
}

impl<C> GuestContext<C> for ExternCContext {
	fn state(&mut self) -> impl ClassState<C> + '_
	where
		C: CustomClass,
	{
		ClassFramedState {
			state: ExternCContext::state(self),
			class: C::CLASS,
		}
	}
	fn window_state(&mut self) -> impl GuestState + '_
	where
		C: WindowClass,
	{
		ClassFramedState {
			state: ExternCContext::state(self),
			class: C::CLASS,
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
		ExternCContext::forget_group_identities(self, groups, limit)
	}
}
