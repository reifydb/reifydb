// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, marker::PhantomData, ops::Bound};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::OperatorState, pod::EncodedPodRow},
};
use reifydb_core::{
	actors::pending::PendingWrite,
	common::OperatorClass,
	interface::catalog::flow::OperatorId,
	key::operator::state::{
		GroupStateKey, KeyspaceId, ManagedKey, UnmanagedKey,
		group::GroupId,
		mask::{KeyspaceMask, guest_may_address, is_class_framed_inner},
	},
	state::{
		batch::StateBatch,
		operator_queue::OperatorQueueEntry,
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
	common::extern_c::wire::callbacks::builder::EMIT_TARGET_ALL,
	error::SdkError,
	flow::operator::{
		column::{row::Row, sink::RowSink},
		state::{decode_payload, encode_payload},
	},
};

pub(crate) fn check_emit_count(rows: usize, row_numbers: usize) -> Result<(), SdkError> {
	if rows == row_numbers {
		return Ok(());
	}
	Err(SdkError::InvalidInput(format!("emit of {rows} rows with {row_numbers} row numbers")))
}

pub(crate) fn class_framed(class: OperatorClass, key: &GroupStateKey) -> Result<(), SdkError> {
	if is_class_framed_inner(class, key.as_slice()) {
		return Ok(());
	}
	Err(SdkError::Other(format!(
		"a {class:?} guest state key must name a keyspace its class owns and carry that keyspace's exact suffix width, got {} bytes",
		key.as_slice().len()
	)))
}

pub(crate) fn class_keyspace(class: OperatorClass, keyspace: KeyspaceId) -> Result<(), SdkError> {
	if guest_may_address(class, keyspace) && !keyspace.is_operator_queue() {
		return Ok(());
	}
	Err(SdkError::Other(format!("a {class:?} guest may not read keyspace {}", keyspace.name())))
}

pub(crate) fn guest_sweep_mask(keyspaces: KeyspaceMask) -> KeyspaceMask {
	KeyspaceMask::windowed().intersect(keyspaces)
}

pub(crate) fn check_row_number_keys(keys: &[EncodedKey]) -> Result<(), SdkError> {
	match keys.iter().position(|key| key.is_empty()) {
		Some(slot) => Err(SdkError::Other(format!(
			"a guest row-number batch key at slot {slot} is empty; an empty key names the group row, remove group rows with remove_row_number_for_group"
		))),
		None => Ok(()),
	}
}

pub(crate) fn check_class_batch(class: OperatorClass, batch: &StateBatch) -> Result<(), SdkError> {
	for slot in 0..batch.len() {
		class_framed(class, batch.key(slot))?;
	}
	Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestBound<'a> {
	Unbounded,
	Included(&'a [u8]),
	Excluded(&'a [u8]),
}

impl<'a> GuestBound<'a> {
	pub fn of(bound: &'a Bound<Vec<u8>>) -> Self {
		match bound {
			Bound::Unbounded => GuestBound::Unbounded,
			Bound::Included(suffix) => GuestBound::Included(suffix),
			Bound::Excluded(suffix) => GuestBound::Excluded(suffix),
		}
	}

	pub fn to_bound(self) -> Bound<&'a [u8]> {
		match self {
			GuestBound::Unbounded => Bound::Unbounded,
			GuestBound::Included(suffix) => Bound::Included(suffix),
			GuestBound::Excluded(suffix) => Bound::Excluded(suffix),
		}
	}
}

pub trait GuestEmit {
	type Sink: RowSink;
	fn sink(&mut self) -> &mut Self::Sink;
	fn finish(self, row_numbers: &[RowNumber], times: &[DateTime]) -> Result<(), SdkError>;
}

pub trait GuestUpdateEmit {
	type Sink: RowSink;
	fn pre(&mut self) -> &mut Self::Sink;
	fn post(&mut self) -> &mut Self::Sink;
	fn finish(
		self,
		row_numbers: &[RowNumber],
		pre_times: &[DateTime],
		post_times: &[DateTime],
	) -> Result<(), SdkError>;
}

pub trait GuestState {
	fn get<T: OperatorState>(&self, keys: &[GroupStateKey]) -> Result<Vec<Option<T>>, SdkError>;
	fn set<T: OperatorState>(&mut self, rows: &[(GroupStateKey, T)]) -> Result<(), SdkError>;
	fn remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError>;
	fn contains(&self, keys: &[GroupStateKey]) -> Result<Vec<bool>, SdkError>;
	fn get_bytes(
		&self,
		keys: &[GroupStateKey],
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError>;

	fn set_bytes(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError>;

	fn remove_bytes(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError>;

	fn batch_bytes(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError>;

	fn write_batch_bytes(&mut self, batch: StateBatch) -> Result<(), SdkError>;

	fn range_bytes_visit(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: GuestBound<'_>,
		end: GuestBound<'_>,
		limit: Option<usize>,
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError>;

	fn sweep_bytes(
		&self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError>;

	fn last_bytes(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: GuestBound<'_>,
		end: GuestBound<'_>,
	) -> Result<Option<(GroupStateKey, EncodedPodRow)>, SdkError> {
		let mut last = None;
		self.range_bytes_visit(group, keyspace, start, end, None, &mut |key, payload| {
			last = Some((key, payload));
			Ok(())
		})?;
		Ok(last)
	}
}

pub struct Managed;

pub struct Unmanaged;

pub struct Nostate;

pub struct Windowed;

pub trait ClassValue {
	const CLASS: OperatorClass;
}

impl ClassValue for Managed {
	const CLASS: OperatorClass = OperatorClass::Managed;
}

impl ClassValue for Unmanaged {
	const CLASS: OperatorClass = OperatorClass::Unmanaged;
}

impl ClassValue for Nostate {
	const CLASS: OperatorClass = OperatorClass::Nostate;
}

impl ClassValue for Windowed {
	const CLASS: OperatorClass = OperatorClass::Windowed;
}

pub trait CustomClass: ClassValue {
	type Key: AsRef<GroupStateKey>;
}

impl CustomClass for Managed {
	type Key = ManagedKey;
}

impl CustomClass for Unmanaged {
	type Key = UnmanagedKey;
}

pub trait WindowClass: ClassValue {}

impl WindowClass for Windowed {}

pub struct ClassBatch<C, T> {
	batch: StateBatch,
	first: Vec<usize>,
	_marker: PhantomData<fn() -> (C, T)>,
}

impl<C: CustomClass, T: OperatorState> ClassBatch<C, T> {
	fn new(batch: StateBatch) -> Self {
		let mut seen: HashMap<&GroupStateKey, usize> = HashMap::with_capacity(batch.len());
		let first = (0..batch.len()).map(|slot| *seen.entry(batch.key(slot)).or_insert(slot)).collect();
		Self {
			batch,
			first,
			_marker: PhantomData,
		}
	}

	pub fn get(&self, slot: usize) -> Result<Option<T>, SdkError> {
		let slot = self.first[slot];
		match self.batch.op(slot) {
			Some(PendingWrite::Set(bytes)) => Ok(Some(decode_payload(EncodedPodRow::view(bytes))?)),
			Some(PendingWrite::Remove {
				..
			}) => Ok(None),
			None => self.batch.value(slot).map(decode_payload).transpose(),
		}
	}

	pub fn set(&mut self, slot: usize, value: &T) -> Result<(), SdkError> {
		self.batch.set(self.first[slot], encode_payload(value)?);
		Ok(())
	}

	pub fn remove(&mut self, slot: usize) {
		self.batch.remove(self.first[slot]);
	}

	pub fn commit(self, state: &mut impl ClassState<C>) -> Result<(), SdkError> {
		state.write_batch(self)
	}
}

fn class_keys<C: CustomClass>(keys: &[C::Key]) -> Vec<GroupStateKey> {
	keys.iter().map(|key| key.as_ref().clone()).collect()
}

pub trait ClassState<C: CustomClass> {
	fn get<T: OperatorState>(&self, keys: &[C::Key]) -> Result<Vec<Option<T>>, SdkError>;
	fn set<T: OperatorState>(&mut self, rows: &[(C::Key, T)]) -> Result<(), SdkError>;
	fn remove(&mut self, keys: &[C::Key]) -> Result<(), SdkError>;
	fn contains(&self, keys: &[C::Key]) -> Result<Vec<bool>, SdkError>;
	fn batch<T: OperatorState>(&mut self, keys: &[C::Key]) -> Result<ClassBatch<C, T>, SdkError>;
	fn write_batch<T: OperatorState>(&mut self, batch: ClassBatch<C, T>) -> Result<(), SdkError>;
}

impl<C: CustomClass, S: GuestState> ClassState<C> for S {
	fn get<T: OperatorState>(&self, keys: &[C::Key]) -> Result<Vec<Option<T>>, SdkError> {
		GuestState::get(self, &class_keys::<C>(keys))
	}
	fn set<T: OperatorState>(&mut self, rows: &[(C::Key, T)]) -> Result<(), SdkError> {
		let mut encoded = Vec::with_capacity(rows.len());
		for (key, value) in rows {
			encoded.push((key.as_ref().clone(), encode_payload(value)?));
		}
		self.set_bytes(encoded)
	}
	fn remove(&mut self, keys: &[C::Key]) -> Result<(), SdkError> {
		GuestState::remove(self, &class_keys::<C>(keys))
	}
	fn contains(&self, keys: &[C::Key]) -> Result<Vec<bool>, SdkError> {
		GuestState::contains(self, &class_keys::<C>(keys))
	}
	fn batch<T: OperatorState>(&mut self, keys: &[C::Key]) -> Result<ClassBatch<C, T>, SdkError> {
		Ok(ClassBatch::new(self.batch_bytes(class_keys::<C>(keys))?))
	}
	fn write_batch<T: OperatorState>(&mut self, batch: ClassBatch<C, T>) -> Result<(), SdkError> {
		check_class_batch(C::CLASS, &batch.batch)?;
		self.write_batch_bytes(batch.batch)
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
	All,
	Member(u8),
}

impl Target {
	pub fn to_wire(self) -> u32 {
		match self {
			Target::All => EMIT_TARGET_ALL,
			Target::Member(member) => u32::from(member),
		}
	}
}

pub trait StateTarget {
	fn state_target(&mut self, operator: OperatorId) -> Result<(), SdkError>;
}

pub trait GuestEmitContext: StateTarget {
	type InsertEmit<'a>: GuestEmit
	where
		Self: 'a;
	type UpdateEmit<'a>: GuestUpdateEmit
	where
		Self: 'a;
	type RemoveEmit<'a>: GuestEmit
	where
		Self: 'a;

	fn operator_id(&self) -> OperatorId;
	fn batch_time(&self) -> DateTime;
	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, SdkError>;
	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, SdkError>;
	fn get_row_numbers(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<Vec<Option<RowNumber>>, SdkError>;
	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError>;
	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), SdkError>;
	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, SdkError>;
	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, SdkError>;
	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), SdkError>;
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError>;
	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError>;
	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError>;
	fn flow_watermark(&mut self) -> Result<Option<DateTime>, SdkError>;
	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, SdkError>;
	fn dictionary_intern(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, SdkError>;

	fn insert_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<Self::InsertEmit<'_>, SdkError>;
	fn update_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<Self::UpdateEmit<'_>, SdkError>;
	fn remove_emit<R: Row>(
		&mut self,
		target: Target,
		row_capacity: usize,
	) -> Result<Self::RemoveEmit<'_>, SdkError>;

	fn emit_insert<'r, R: Row + 'r, I>(
		&mut self,
		target: Target,
		rows: I,
		row_numbers: &[RowNumber],
		times: &[DateTime],
	) -> Result<(), SdkError>
	where
		I: IntoIterator<Item = &'r R>,
		I::IntoIter: ExactSizeIterator + Clone,
	{
		let rows = rows.into_iter();
		let count = rows.len();
		check_emit_count(count, row_numbers.len())?;
		check_emit_count(count, times.len())?;
		if count == 0 {
			return Ok(());
		}
		let mut emit = self.insert_emit::<R>(target, count)?;
		R::encode_rows(rows, emit.sink())?;
		emit.finish(row_numbers, times)
	}

	fn emit_update<'r, R: Row + 'r, P, Q>(
		&mut self,
		target: Target,
		pre: P,
		post: Q,
		row_numbers: &[RowNumber],
		pre_times: &[DateTime],
		post_times: &[DateTime],
	) -> Result<(), SdkError>
	where
		P: IntoIterator<Item = &'r R>,
		P::IntoIter: ExactSizeIterator + Clone,
		Q: IntoIterator<Item = &'r R>,
		Q::IntoIter: ExactSizeIterator + Clone,
	{
		let pre = pre.into_iter();
		let post = post.into_iter();
		check_emit_count(pre.len(), row_numbers.len())?;
		check_emit_count(post.len(), row_numbers.len())?;
		check_emit_count(pre_times.len(), row_numbers.len())?;
		check_emit_count(post_times.len(), row_numbers.len())?;
		if row_numbers.is_empty() {
			return Ok(());
		}
		let mut emit = self.update_emit::<R>(target, row_numbers.len())?;
		R::encode_rows(pre, emit.pre())?;
		R::encode_rows(post, emit.post())?;
		emit.finish(row_numbers, pre_times, post_times)
	}

	fn emit_remove<'r, R: Row + 'r, I>(
		&mut self,
		target: Target,
		rows: I,
		row_numbers: &[RowNumber],
		times: &[DateTime],
	) -> Result<(), SdkError>
	where
		I: IntoIterator<Item = &'r R>,
		I::IntoIter: ExactSizeIterator + Clone,
	{
		let rows = rows.into_iter();
		let count = rows.len();
		check_emit_count(count, row_numbers.len())?;
		check_emit_count(count, times.len())?;
		if count == 0 {
			return Ok(());
		}
		let mut emit = self.remove_emit::<R>(target, count)?;
		R::encode_rows(rows, emit.sink())?;
		emit.finish(row_numbers, times)
	}
}

pub trait GuestContext<C = Windowed>: GuestEmitContext {
	type State<'a>: ClassState<C>
	where
		Self: 'a,
		C: CustomClass;
	type WindowState<'a>: GuestState
	where
		Self: 'a;

	fn state_forgets_groups(&self) -> bool {
		false
	}

	fn state(&mut self) -> Self::State<'_>
	where
		C: CustomClass;
	fn window_state(&mut self) -> Self::WindowState<'_>
	where
		C: WindowClass;
	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError>
	where
		C: WindowClass;
	fn forget_groups_at_flush(&mut self, groups: &[GroupId]) -> Result<(), SdkError>
	where
		C: WindowClass;
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), SdkError>
	where
		C: WindowClass;
	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass;
	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass;
	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass;
	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), SdkError>
	where
		C: WindowClass;
}
