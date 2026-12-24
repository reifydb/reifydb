// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::{Cell, RefCell},
	collections::HashMap,
	ops::Bound,
	rc::Rc,
};

use reifydb_codec::{
	key::encoded::EncodedKeyRange,
	row::{pod::EncodedPodRow, shape::RowShape},
};
use reifydb_flow::txn::Resolve;
use reifydb_flow_async::{
	operator::host::HostContext,
	transaction::{LookupAt, join_forget::JoinDueEntry},
};
use reifydb_flow_window::state::{forget_pass::IdentityForgetPass, forget_pass_outcome::ForgetPassOutcome};
use reifydb_model::{
	common::{CommitVersion, OperatorClass, SourceVersion},
	interface::catalog::{
		config::ConfigKey, dictionary::Dictionary, flow::OperatorId, id::object::ViewId, storage::StorageId,
	},
	key::{
		operator::{
			keyspace::{
				join::JoinRowMappingKey,
				operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
				suffix_width_of,
				timer::TimerWheelKey,
			},
			state::{
				KeyspaceId, OperatorStateKey,
				group::GroupId,
				group_key::GroupStateRange,
				mask::KeyspaceMask,
				range::{inner_range, keyspace_inner_range, keyspace_inner_range_split},
			},
		},
		typed::direction::{Asc, TailBytes},
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		per_key,
		timer::{GroupSweep, StateStore, TimerKind, TimerMove, TimerStore},
		typed::SuffixBytes,
	},
};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		partition::Partition,
		row_number::RowNumber,
		value_type::ValueType,
	},
};

use super::*;
use crate::operator::callbacks::extern_c::{
	context::{ExternCHostContext, new_extern_c_context},
	create_host_callbacks,
	state::{
		operator_queue::{
			host_operator_queue_first, host_operator_queue_peek, host_operator_queue_pop,
			host_operator_queue_push, host_operator_queue_remove,
		},
		range::{host_state_iterator_free, host_state_iterator_next, host_state_range, host_state_sweep},
		row_number::host_remove_row_number,
		timer::{host_arm_timer, host_disarm_timer, host_rearm_timers},
	},
};

const CLASSES: [OperatorClass; 4] =
	[OperatorClass::Managed, OperatorClass::Unmanaged, OperatorClass::Nostate, OperatorClass::Windowed];

struct RecordingHost {
	reached: Rc<Cell<bool>>,
	range: Rc<RefCell<Option<GroupStateRange>>>,
	row_shape_cache: HashMap<EncodedKey, RowShape>,
}

impl TimerStore for RecordingHost {
	fn rearm_timers(&mut self, _kind: TimerKind, _moves: &[TimerMove]) -> Result<(), ValueError> {
		Ok(())
	}

	fn arm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}

	fn disarm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(None)
	}
}

impl OperatorQueueAccess for RecordingHost {
	fn operator_queue_push(
		&mut self,
		_queue: KeyspaceId,
		_rows: Vec<OperatorQueueEntry>,
	) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}

	fn operator_queue_pop(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
		_through: &[u8],
		_limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.reached.set(true);
		Ok(vec![popped_seal_entry()])
	}

	fn operator_queue_first(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		self.reached.set(true);
		Ok(Some(popped_seal_entry()))
	}

	fn operator_queue_peek(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
		_limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.reached.set(true);
		Ok(vec![popped_seal_entry()])
	}

	fn operator_queue_remove(&mut self, _queue: KeyspaceId, _keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}
}

fn queue_key(queue: KeyspaceId) -> Vec<u8> {
	if queue == KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL {
		return TimerWheelKey {
			due: Asc(DateTime::from_order(3)),
			kind: Asc(TimerKind::Seal),
			key: Asc(TailBytes::new(vec![3u8; 16])),
		}
		.to_suffix_bytes();
	}
	let width = OPERATOR_QUEUES[operator_queue_slot(queue).expect("a fixture queue is a queue")]
		.width
		.expect("a fixture queue has a fixed key width");
	vec![3u8; width]
}

fn popped_seal_entry() -> OperatorQueueEntry {
	(EncodedKey::new(queue_key(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL)), EncodedPodRow::new(&[9]))
}

fn queue_push(ctx: *mut ExternCContextRaw, queue: KeyspaceId, key: &[u8]) -> i32 {
	let value = EncodedPodRow::new(&[1]);
	let row = [ExternCStateEntry {
		key: ExternCStateSlice {
			ptr: key.as_ptr(),
			len: key.len(),
		},
		value: ExternCStateSlice {
			ptr: value.bytes().as_ptr(),
			len: value.bytes().len(),
		},
	}];
	host_operator_queue_push(1, ctx, queue.0, row.as_ptr(), row.len())
}

fn queue_remove(ctx: *mut ExternCContextRaw, queue: KeyspaceId, key: &[u8]) -> i32 {
	let keys = [ExternCKeyRef {
		ptr: key.as_ptr(),
		len: key.len(),
	}];
	host_operator_queue_remove(1, ctx, queue.0, keys.as_ptr(), keys.len())
}

fn drained(iterator: *mut ExternCStateIterator) -> Vec<(Vec<u8>, Vec<u8>)> {
	let empty = ExternCStateSlice {
		ptr: ptr::null(),
		len: 0,
	};
	let mut out = [ExternCStateEntry {
		key: empty,
		value: empty,
	}; 8];
	let mut len = 0usize;
	host_state_iterator_next(iterator, out.as_mut_ptr(), out.len(), &mut len);
	let entries = out[..len]
		.iter()
		.map(|entry| {
			// SAFETY: the host filled `len` entries whose slices stay valid until the iterator is freed
			// below.
			unsafe {
				(
					from_raw_parts(entry.key.ptr, entry.key.len).to_vec(),
					from_raw_parts(entry.value.ptr, entry.value.len).to_vec(),
				)
			}
		})
		.collect();
	host_state_iterator_free(iterator);
	entries
}

impl StateStore for RecordingHost {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.reached.set(true);
		Ok(vec![None; keys.len()])
	}

	fn state_page_inner(
		&mut self,
		_range: GroupStateRange,
		_limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		Ok(Vec::new())
	}

	fn state_last(
		&mut self,
		_range: GroupStateRange,
	) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		Ok(None)
	}

	fn get_or_create_row_numbers(
		&mut self,
		_group: GroupId,
		_keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(Vec::new())
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		_groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(Vec::new())
	}

	fn mint_row_numbers(&mut self, _count: usize) -> Result<RowNumber, ValueError> {
		Ok(RowNumber(1))
	}

	fn get_row_numbers_for_groups(&mut self, _groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(Vec::new())
	}

	fn set_row_numbers_for_groups(&mut self, _rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}

	fn get_row_numbers(
		&mut self,
		_group: GroupId,
		_keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(Vec::new())
	}

	fn remove_row_number(&mut self, _group: GroupId, _keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}

	fn state_remove(&mut self, _keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		per_key::read_batch(self, keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		per_key::write_batch(self, batch)
	}

	fn state_set(&mut self, _rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		self.reached.set(true);
		Ok(())
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		per_key::group_sweep(self, groups, limit, keyspaces)
	}

	fn remove_row_number_for_group(&mut self, _groups: &[GroupId]) -> Result<(), ValueError> {
		Ok(())
	}

	fn batch_time(&self) -> DateTime {
		DateTime::EPOCH
	}
}

impl IdentityForgetPass for RecordingHost {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		_limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		Ok(vec![ForgetPassOutcome::NOTHING; groups.len()])
	}

	fn forget_at_flush(&mut self, _groups: &[GroupId]) -> Result<(), ValueError> {
		unreachable!("an extern-c guest never forgets at flush, so its host is never asked to")
	}
}

impl Resolve for RecordingHost {
	fn dictionary(&mut self, _id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		Ok(None)
	}

	fn resolve(
		&mut self,
		_dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		Ok(vec![None; ids.len()])
	}
}

impl HostContext for RecordingHost {
	fn state_target(&mut self, _operator: OperatorId) -> Result<(), ValueError> {
		Ok(())
	}

	fn row_shape_cache(&mut self) -> &mut HashMap<EncodedKey, RowShape> {
		&mut self.row_shape_cache
	}

	fn version(&self) -> CommitVersion {
		CommitVersion(0)
	}

	fn now(&self) -> DateTime {
		DateTime::default()
	}

	fn disarm_timer_by_key(&mut self, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
		Ok(())
	}

	fn join_forget_arm(&mut self, _side: u8, _rows: &[(GroupId, RowNumber, DateTime)]) -> Result<(), ValueError> {
		Ok(())
	}

	fn join_forget_clear(
		&mut self,
		_side: u8,
		rows: &[(GroupId, RowNumber)],
	) -> Result<Vec<Option<DateTime>>, ValueError> {
		Ok(vec![None; rows.len()])
	}

	fn join_forget_free(&mut self, _entries: &[JoinDueEntry]) -> Result<(), ValueError> {
		Ok(())
	}

	fn join_forget_min(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(None)
	}

	fn join_due_pop(&mut self, _at: DateTime, _budget: usize) -> Result<Vec<JoinDueEntry>, ValueError> {
		Ok(Vec::new())
	}

	fn config_uint64(&self, _key: ConfigKey) -> u64 {
		0
	}

	fn state_range(&mut self, _range: GroupStateRange) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		Ok(Vec::new())
	}

	fn state_range_limited(
		&mut self,
		range: GroupStateRange,
		_limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.reached.set(true);
		*self.range.borrow_mut() = Some(range);
		Ok(Vec::new())
	}

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		_limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		Ok(vec![ForgetPassOutcome::NOTHING; groups.len()])
	}

	fn get_join_row_numbers(&mut self, _keys: &[JoinRowMappingKey]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(Vec::new())
	}

	fn get_or_create_join_row_numbers(
		&mut self,
		_keys: &[JoinRowMappingKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(Vec::new())
	}

	fn remove_join_row_numbers(&mut self, _keys: &[JoinRowMappingKey]) -> Result<(), ValueError> {
		Ok(())
	}

	fn remove_join_row_numbers_for_left(&mut self, _tag: u8, _left: u64) -> Result<(), ValueError> {
		Ok(())
	}

	fn dictionary_id_type(&mut self, _dictionary: DictionaryId) -> Option<ValueType> {
		None
	}

	fn dictionary_find(
		&mut self,
		_dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		Ok(vec![None; values.len()])
	}

	fn dictionary_get(
		&mut self,
		_dictionary: DictionaryId,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		Ok(vec![None; ids.len()])
	}

	fn dictionary_intern(
		&mut self,
		_dictionary: &Dictionary,
		_values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		panic!("the recording host never interns a dictionary value")
	}

	fn lookup_read(
		&mut self,
		_storage: StorageId,
		_version: CommitVersion,
		_partitions: &[Partition],
	) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
		unreachable!()
	}

	fn lookup_view_read(&self, _view: ViewId, _source: SourceVersion) -> LookupAt {
		unreachable!()
	}

	fn lookup_floor(&self) -> Option<CommitVersion> {
		unreachable!()
	}
}

fn framed(keyspace: KeyspaceId) -> Vec<u8> {
	let width = suffix_width_of(keyspace).expect("a fixture keyspace must appear in the catalogue");
	OperatorStateKey::inner_encoded(group_id(), keyspace, vec![0u8; width]).as_slice().to_vec()
}

fn with_context(call: impl FnOnce(*mut ExternCContextRaw) -> i32) -> (i32, bool) {
	let (status, reached, _) = with_recording_context(call);
	(status, reached)
}

fn with_recording_context(call: impl FnOnce(*mut ExternCContextRaw) -> i32) -> (i32, bool, Option<EncodedKeyRange>) {
	let reached = Rc::new(Cell::new(false));
	let range = Rc::new(RefCell::new(None));
	let mut recording = RecordingHost {
		reached: Rc::clone(&reached),
		range: Rc::clone(&range),
		row_shape_cache: HashMap::new(),
	};
	let mut host = ExternCHostContext::new(&mut recording, OperatorClass::Unmanaged);
	let mut ctx = new_extern_c_context(&mut host, OperatorId(1), create_host_callbacks(), ExternCBuffer::empty());
	let status = call(&mut ctx as *mut ExternCContextRaw);

	let seen = range.borrow().clone().map(|recorded| {
		inner_range(&recorded.for_operator(OperatorId(1))).expect("a recorded range addresses operator state").1
	});
	(status, reached.get(), seen)
}

fn guest_range(ctx: *mut ExternCContextRaw, keyspace: KeyspaceId, start: Option<&[u8]>, end: Option<&[u8]>) -> i32 {
	guest_range_bounds(
		ctx,
		keyspace,
		start.map(|suffix| (suffix, BOUND_INCLUDED)),
		end.map(|suffix| (suffix, BOUND_EXCLUDED)),
	)
}

fn guest_range_bounds(
	ctx: *mut ExternCContextRaw,
	keyspace: KeyspaceId,
	start: Option<(&[u8], u8)>,
	end: Option<(&[u8], u8)>,
) -> i32 {
	let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
	let (start_ptr, start_len, start_type) = match start {
		None => (ptr::null(), 0, BOUND_UNBOUNDED),
		Some((suffix, tag)) => (suffix.as_ptr(), suffix.len(), tag),
	};
	let (end_ptr, end_len, end_type) = match end {
		None => (ptr::null(), 0, BOUND_UNBOUNDED),
		Some((suffix, tag)) => (suffix.as_ptr(), suffix.len(), tag),
	};
	host_state_range(
		1,
		ctx,
		ExternCGroupId {
			bytes: *group_id().as_bytes(),
		},
		keyspace.0,
		start_ptr,
		start_len,
		start_type,
		end_ptr,
		end_len,
		end_type,
		usize::MAX,
		&mut iterator,
	)
}

fn group_id() -> GroupId {
	GroupId::hashed(Hash128(7))
}

fn padded(prefix: &[u8], fill: u8) -> Vec<u8> {
	let width =
		suffix_width_of(KeyspaceId::CUSTOM_UNMANAGED).expect("a fixture keyspace must appear in the catalogue");
	let mut bytes = prefix.to_vec();
	bytes.resize(width, fill);
	bytes
}

#[test]
fn a_guest_range_naming_a_host_keyspace_is_refused() {
	let (status, reached, seen) =
		with_recording_context(|ctx| guest_range(ctx, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, None, None));

	assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "a guest must not be able to scan the timer wheel");
	assert!(!reached, "and the refusal must land before the host is touched");
	assert!(seen.is_none());
}

#[test]
fn a_guest_range_in_its_own_keyspace_reaches_the_host() {
	let (status, reached, seen) =
		with_recording_context(|ctx| guest_range(ctx, KeyspaceId::CUSTOM_UNMANAGED, None, None));

	assert_eq!(status, EXTERN_C_OK);
	assert!(reached, "a guest keyspace must still reach the host");
	assert!(seen.is_some());
}

#[test]
fn a_guest_range_cannot_widen_past_the_keyspace_it_names() {
	let (_, _, seen) = with_recording_context(|ctx| guest_range(ctx, KeyspaceId::CUSTOM_UNMANAGED, None, None));
	let range = seen.expect("an allowed guest range must reach the host");

	let whole = keyspace_inner_range(group_id(), KeyspaceId::CUSTOM_UNMANAGED);
	assert_eq!(range.start, whole.start, "an unbounded start is the keyspace's own first key");
	assert_eq!(range.end, whole.end, "and an unbounded end is the keyspace's own last key");

	let (group, keyspace, _, _) =
		keyspace_inner_range_split(&range).expect("a guest range must confine to one keyspace");
	assert_eq!(group, group_id());
	assert_eq!(keyspace, KeyspaceId::CUSTOM_UNMANAGED);
}

#[test]
fn a_guest_range_narrows_inside_the_keyspace_it_names() {
	let (status, _, seen) = with_recording_context(|ctx| {
		guest_range(ctx, KeyspaceId::CUSTOM_UNMANAGED, Some(&[1u8; 4]), Some(&[9u8; 4]))
	});
	let range = seen.expect("an allowed guest range must reach the host");

	assert_eq!(status, EXTERN_C_OK);
	let (group, keyspace, start, end) =
		keyspace_inner_range_split(&range).expect("a guest range must confine to one keyspace");
	assert_eq!(group, group_id());
	assert_eq!(keyspace, KeyspaceId::CUSTOM_UNMANAGED);
	assert_eq!(start, Bound::Included(padded(&[1u8; 4], 0x00)));
	assert_eq!(end, Bound::Excluded(padded(&[9u8; 4], 0x00)));
}

#[test]
fn a_guest_range_pads_an_excluded_start_to_the_high_edge() {
	let (status, _, seen) = with_recording_context(|ctx| {
		guest_range_bounds(ctx, KeyspaceId::CUSTOM_UNMANAGED, Some((&[1u8; 4], BOUND_EXCLUDED)), None)
	});
	let range = seen.expect("an allowed guest range must reach the host");

	assert_eq!(status, EXTERN_C_OK);
	let (_, _, start, _) = keyspace_inner_range_split(&range).expect("a guest range must confine to one keyspace");
	assert_eq!(start, Bound::Excluded(padded(&[1u8; 4], 0xff)));
}

#[test]
fn a_guest_write_to_the_join_row_forget_keyspace_is_refused() {
	let key = framed(KeyspaceId::JOIN_ROW_FORGET);
	let value = EncodedPodRow::new(&[0u8; 4]);

	let row = [ExternCStateEntry {
		key: ExternCStateSlice {
			ptr: key.as_ptr(),
			len: key.len(),
		},
		value: ExternCStateSlice {
			ptr: value.bytes().as_ptr(),
			len: value.bytes().len(),
		},
	}];
	let key_ref = [ExternCKeyRef {
		ptr: key.as_ptr(),
		len: key.len(),
	}];
	let (set, set_reached) = with_context(|ctx| host_state_set(1, ctx, row.as_ptr(), row.len()));
	let (removed, remove_reached) = with_context(|ctx| host_state_remove(1, ctx, key_ref.as_ptr(), key_ref.len()));

	assert_eq!(set, EXTERN_C_ERROR_INTERNAL, "a guest must not be able to write a join row forget entry");
	assert_eq!(removed, EXTERN_C_ERROR_INTERNAL, "nor remove one");
	assert!(!set_reached, "and the refusal must land before the host is touched");
	assert!(!remove_reached);
}

#[test]
fn a_guest_write_to_its_own_keyspace_still_reaches_the_host() {
	let key = framed(KeyspaceId::CUSTOM_UNMANAGED);
	let value = EncodedPodRow::new(&[0u8; 4]);

	let row = [ExternCStateEntry {
		key: ExternCStateSlice {
			ptr: key.as_ptr(),
			len: key.len(),
		},
		value: ExternCStateSlice {
			ptr: value.bytes().as_ptr(),
			len: value.bytes().len(),
		},
	}];
	let key_ref = [ExternCKeyRef {
		ptr: key.as_ptr(),
		len: key.len(),
	}];
	let (set, set_reached) = with_context(|ctx| host_state_set(1, ctx, row.as_ptr(), row.len()));
	let (removed, remove_reached) = with_context(|ctx| host_state_remove(1, ctx, key_ref.as_ptr(), key_ref.len()));

	assert_eq!(set, EXTERN_C_OK);
	assert_eq!(removed, EXTERN_C_OK);
	assert!(set_reached, "a guest keyspace must still reach the host");
	assert!(remove_reached);
}

#[test]
fn a_guest_cannot_arm_or_disarm_the_forget_pass_timer() {
	let key = [7u8; 4];
	let forget_pass = TimerKind::ForgetPass as u8;

	let (armed, arm_reached) = with_context(|ctx| host_arm_timer(1, ctx, 0, forget_pass, key.as_ptr(), key.len()));
	let (disarmed, disarm_reached) =
		with_context(|ctx| host_disarm_timer(1, ctx, 0, forget_pass, key.as_ptr(), key.len()));

	assert_eq!(armed, EXTERN_C_ERROR_INTERNAL, "a guest must not arm the forget pass kind");
	assert_eq!(disarmed, EXTERN_C_ERROR_INTERNAL, "nor disarm it");
	assert!(!arm_reached, "and the refusal must land before the host is touched");
	assert!(!disarm_reached);
}

#[test]
fn a_guest_cannot_rearm_a_unique_kind_in_a_batch() {
	for kind in [TimerKind::Tick, TimerKind::ForgetPass] {
		let (status, _) = with_context(|ctx| host_rearm_timers(1, ctx, kind as u8, ptr::null(), 0));

		assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "{kind:?}: a batched rearm must be refused");
	}
	let (status, _) = with_context(|ctx| host_rearm_timers(1, ctx, TimerKind::Seal as u8, ptr::null(), 0));
	assert_eq!(status, EXTERN_C_OK, "a batched Seal rearm must still pass");
}

#[test]
fn a_guest_seal_timer_still_reaches_the_host() {
	let key = [7u8; 4];
	let seal = TimerKind::Seal as u8;

	let (armed, arm_reached) = with_context(|ctx| host_arm_timer(1, ctx, 0, seal, key.as_ptr(), key.len()));
	let (disarmed, disarm_reached) =
		with_context(|ctx| host_disarm_timer(1, ctx, 0, seal, key.as_ptr(), key.len()));

	assert_eq!(armed, EXTERN_C_OK);
	assert_eq!(disarmed, EXTERN_C_OK);
	assert!(arm_reached, "a guest timer must still reach the host");
	assert!(disarm_reached);
}

fn with_class_context(class: OperatorClass, call: impl FnOnce(*mut ExternCContextRaw) -> i32) -> (i32, bool) {
	let reached = Rc::new(Cell::new(false));
	let mut recording = RecordingHost {
		reached: Rc::clone(&reached),
		range: Rc::new(RefCell::new(None)),
		row_shape_cache: HashMap::new(),
	};
	let mut host = ExternCHostContext::new(&mut recording, class);
	let mut ctx = new_extern_c_context(&mut host, OperatorId(1), create_host_callbacks(), ExternCBuffer::empty());
	let status = call(&mut ctx as *mut ExternCContextRaw);
	(status, reached.get())
}

#[test]
fn each_class_writes_and_removes_only_the_keyspaces_it_owns() {
	let value = EncodedPodRow::new(&[0u8; 4]);
	for class in CLASSES {
		for keyspace in [
			KeyspaceId::CUSTOM_MANAGED,
			KeyspaceId::CUSTOM_UNMANAGED,
			KeyspaceId::GUEST_ACCUMULATOR,
			KeyspaceId::GUEST_WINDOW_CELL,
			KeyspaceId::JOIN_ROW_FORGET,
		] {
			let owns = match class {
				OperatorClass::Managed => keyspace == KeyspaceId::CUSTOM_MANAGED,
				OperatorClass::Unmanaged => keyspace == KeyspaceId::CUSTOM_UNMANAGED,
				OperatorClass::Nostate => false,
				OperatorClass::Windowed => {
					matches!(
						keyspace,
						KeyspaceId::GUEST_ACCUMULATOR | KeyspaceId::GUEST_WINDOW_CELL
					)
				}
			};
			let key = framed(keyspace);
			let row = [ExternCStateEntry {
				key: ExternCStateSlice {
					ptr: key.as_ptr(),
					len: key.len(),
				},
				value: ExternCStateSlice {
					ptr: value.bytes().as_ptr(),
					len: value.bytes().len(),
				},
			}];
			let key_ref = [ExternCKeyRef {
				ptr: key.as_ptr(),
				len: key.len(),
			}];
			let (set, set_reached) =
				with_class_context(class, |ctx| host_state_set(1, ctx, row.as_ptr(), row.len()));
			let (removed, remove_reached) = with_class_context(class, |ctx| {
				host_state_remove(1, ctx, key_ref.as_ptr(), key_ref.len())
			});
			let expected = if owns {
				EXTERN_C_OK
			} else {
				EXTERN_C_ERROR_INTERNAL
			};
			assert_eq!((set, set_reached), (expected, owns), "{class:?} setting {keyspace:?}");
			assert_eq!((removed, remove_reached), (expected, owns), "{class:?} removing {keyspace:?}");
		}
	}
}

#[test]
fn a_windowed_guest_reads_its_window_and_identity_keyspaces_and_nothing_else() {
	let cell = framed(KeyspaceId::GUEST_WINDOW_CELL);
	let custom = framed(KeyspaceId::CUSTOM_UNMANAGED);
	let get = |key: &[u8]| {
		let keys = [ExternCKeyRef {
			ptr: key.as_ptr(),
			len: key.len(),
		}];
		let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
		let outcome = with_class_context(OperatorClass::Windowed, |ctx| {
			host_state_get(1, ctx, keys.as_ptr(), keys.len(), &mut iterator)
		});
		if !iterator.is_null() {
			host_state_iterator_free(iterator);
		}
		outcome
	};
	assert_eq!(get(&cell), (EXTERN_C_OK, true), "an owned key must reach the host");
	assert_eq!(get(&custom), (EXTERN_C_ERROR_INTERNAL, false), "a custom key must be refused");

	let range =
		|keyspace| with_class_context(OperatorClass::Windowed, |ctx| guest_range(ctx, keyspace, None, None)).0;
	assert_eq!(range(KeyspaceId::GUEST_ROW_MAPPING), EXTERN_C_OK);
	assert_eq!(range(KeyspaceId::SEAL_LEDGER), EXTERN_C_OK);
	assert_eq!(
		range(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL),
		EXTERN_C_ERROR_INTERNAL,
		"a queue is never a state range"
	);
	assert_eq!(range(KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL), EXTERN_C_ERROR_INTERNAL);
	assert_eq!(range(KeyspaceId::CUSTOM_MANAGED), EXTERN_C_ERROR_INTERNAL);
}

#[test]
fn one_foreign_key_refuses_the_whole_batch_read() {
	let owned = framed(KeyspaceId::CUSTOM_MANAGED);
	let foreign = framed(KeyspaceId::CUSTOM_UNMANAGED);
	let keys = [
		ExternCKeyRef {
			ptr: owned.as_ptr(),
			len: owned.len(),
		},
		ExternCKeyRef {
			ptr: foreign.as_ptr(),
			len: foreign.len(),
		},
	];
	let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
	let (status, _) = with_class_context(OperatorClass::Managed, |ctx| {
		host_state_get(1, ctx, keys.as_ptr(), 1, &mut iterator)
	});
	assert_eq!(status, EXTERN_C_OK, "the owned key alone must be served");
	host_state_iterator_free(iterator);
	let (status, _) = with_class_context(OperatorClass::Managed, |ctx| {
		host_state_get(1, ctx, keys.as_ptr(), keys.len(), &mut iterator)
	});
	assert_eq!(status, EXTERN_C_ERROR_INTERNAL);
}

#[test]
fn one_foreign_key_refuses_the_whole_remove() {
	let owned = framed(KeyspaceId::GUEST_ACCUMULATOR);
	let foreign = framed(KeyspaceId::JOIN_LEFT);
	let keys = [
		ExternCKeyRef {
			ptr: owned.as_ptr(),
			len: owned.len(),
		},
		ExternCKeyRef {
			ptr: foreign.as_ptr(),
			len: foreign.len(),
		},
	];
	let (status, reached) =
		with_class_context(OperatorClass::Windowed, |ctx| host_state_remove(1, ctx, keys.as_ptr(), keys.len()));
	assert_eq!((status, reached), (EXTERN_C_ERROR_INTERNAL, false), "no key of a refused batch may be removed");
}

#[test]
fn a_remove_with_a_null_key_list_is_refused() {
	let (status, reached) =
		with_class_context(OperatorClass::Windowed, |ctx| host_state_remove(1, ctx, ptr::null(), 2));
	assert_eq!((status, reached), (EXTERN_C_ERROR_NULL_PTR, false));
}

#[test]
fn a_sweep_naming_a_foreign_keyspace_is_refused() {
	let groups = [ExternCGroupId {
		bytes: *GroupId::hashed(Hash128(5)).as_bytes(),
	}];
	let mut mask = KeyspaceMask::of([KeyspaceId::GUEST_ACCUMULATOR]);
	mask.insert(KeyspaceId::JOIN_LEFT);
	let mut complete = 0u8;
	let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
	let (status, _) = with_class_context(OperatorClass::Windowed, |ctx| {
		host_state_sweep(1, ctx, groups.as_ptr(), groups.len(), 16, mask.bits(), &mut complete, &mut iterator)
	});
	assert_eq!(status, EXTERN_C_ERROR_INTERNAL);
	assert!(iterator.is_null(), "a refused sweep must hand the guest no rows");
}

fn batch_slot(key: &[u8], value: &[u8]) -> ExternCBatchSlot {
	ExternCBatchSlot {
		key: ExternCStateSlice {
			ptr: key.as_ptr(),
			len: key.len(),
		},
		read: ExternCStateSlice {
			ptr: ptr::null(),
			len: 0,
		},
		read_present: 0,
		op: 1,
		value: ExternCStateSlice {
			ptr: value.as_ptr(),
			len: value.len(),
		},
	}
}

#[test]
fn a_guest_batch_write_with_one_foreign_key_writes_nothing() {
	let owned = framed(KeyspaceId::CUSTOM_MANAGED);
	let foreign = framed(KeyspaceId::CUSTOM_UNMANAGED);
	let value = [7u8];
	let slots = [batch_slot(&owned, &value), batch_slot(&foreign, &value)];
	let (status, reached) =
		with_class_context(OperatorClass::Managed, |ctx| host_state_batch_write(1, ctx, slots.as_ptr(), 1));
	assert_eq!((status, reached), (EXTERN_C_OK, true), "precondition: the owned slot alone is written");
	let (status, reached) = with_class_context(OperatorClass::Managed, |ctx| {
		host_state_batch_write(1, ctx, slots.as_ptr(), slots.len())
	});
	assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "one foreign key must refuse the whole batch");
	assert!(!reached, "a refused batch must reach no host write");
}

#[test]
fn a_host_keyed_row_number_batch_with_an_empty_key_removes_nothing() {
	let key = [7u8; 4];
	let keys = [
		ExternCKeyRef {
			ptr: key.as_ptr(),
			len: key.len(),
		},
		ExternCKeyRef {
			ptr: ptr::null(),
			len: 0,
		},
	];
	let group = ExternCGroupId {
		bytes: *GroupId::hashed(Hash128(5)).as_bytes(),
	};
	let (status, reached) = with_context(|ctx| host_remove_row_number(1, ctx, group, keys.as_ptr(), 1));
	assert_eq!((status, reached), (EXTERN_C_OK, true), "precondition: the non-empty key alone reaches the host");
	let (status, reached) = with_context(|ctx| host_remove_row_number(1, ctx, group, keys.as_ptr(), keys.len()));
	assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "an empty key must refuse the whole keyed batch");
	assert!(!reached, "a refused keyed batch must remove nothing");
}

use std::ptr::null_mut;

use reifydb_sdk::common::extern_c::wire::{buffer::ExternCBuffer, status::EXTERN_C_OK};

use crate::{operator::callbacks::extern_c::marshal::write_buffer, procedure::callbacks::extern_c::memory::host_free};

fn empty_buffer() -> ExternCBuffer {
	ExternCBuffer {
		ptr: null_mut(),
		len: 0,
		cap: 0,
	}
}

#[test]
fn a_zero_length_row_crosses_the_guest_boundary_as_a_present_empty_value() {
	let mut output = ExternCBuffer {
		ptr: 1 as *const u8,
		len: 9,
		cap: 9,
	};

	// SAFETY: output is a live, aligned ExternCBuffer this test owns for the whole call.
	let status = unsafe { write_buffer(&mut output as *mut ExternCBuffer, &[]) };

	assert_eq!(status, EXTERN_C_OK, "an empty payload is a present row, not an allocation failure");
	assert!(output.ptr.is_null(), "an empty payload owns no allocation");
	assert_eq!((output.len, output.cap), (0, 0), "an empty payload has length and capacity 0");
}

#[test]
fn a_one_byte_row_does_cross_the_guest_boundary() {
	let mut output = empty_buffer();

	// SAFETY: output is a live, aligned ExternCBuffer this test owns for the whole call.
	let status = unsafe { write_buffer(&mut output as *mut ExternCBuffer, &[0u8]) };

	assert_eq!(status, EXTERN_C_OK);
	assert!(!output.ptr.is_null());
	assert_eq!(output.len, 1);

	// SAFETY: write_buffer returned OK, so ptr owns exactly output.len host-allocated bytes.
	unsafe {
		host_free(output.ptr as *mut u8, output.len);
	}
}

#[test]
fn only_a_windowed_guest_pushes_and_removes_and_only_on_the_queues_it_owns() {
	// A guest that reaches a queue it does not own could pop the wheel or row ttl entries of its host.
	for class in CLASSES {
		for queue in [
			KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL,
		] {
			let owns =
				class == OperatorClass::Windowed && queue == KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL;
			let key = queue_key(queue);
			let pushed = with_class_context(class, |ctx| queue_push(ctx, queue, &key));
			let removed = with_class_context(class, |ctx| queue_remove(ctx, queue, &key));
			let expected = if owns {
				EXTERN_C_OK
			} else {
				EXTERN_C_ERROR_INTERNAL
			};
			assert_eq!(pushed, (expected, owns), "{class:?} pushing to {queue:?}");
			assert_eq!(removed, (expected, owns), "{class:?} removing from {queue:?}");
		}
	}
}

#[test]
fn a_guest_queue_key_of_the_wrong_width_never_reaches_the_host() {
	// The host splits a key at its fixed lead width; a short key would panic the host on guest input.
	let mut short = queue_key(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL);
	short.pop();
	let pushed = with_class_context(OperatorClass::Windowed, |ctx| {
		queue_push(ctx, KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, &short)
	});
	let removed = with_class_context(OperatorClass::Windowed, |ctx| {
		queue_remove(ctx, KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, &short)
	});
	assert_eq!(pushed, (EXTERN_C_ERROR_INTERNAL, false));
	assert_eq!(removed, (EXTERN_C_ERROR_INTERNAL, false));
}

#[test]
fn a_guest_queue_pop_hands_back_the_entries_the_host_popped() {
	// The popped entries leave the host copy; a lost entry over the wire is a window that never seals.
	let through = [0xFFu8; 8];
	let mut entries = Vec::new();
	let (status, reached) = with_class_context(OperatorClass::Windowed, |ctx| {
		let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
		let status = host_operator_queue_pop(
			1,
			ctx,
			KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL.0,
			ptr::null(),
			0,
			BOUND_UNBOUNDED,
			through.as_ptr(),
			through.len(),
			usize::MAX,
			&mut iterator,
		);
		if status == EXTERN_C_OK {
			entries = drained(iterator);
		}
		status
	});
	assert_eq!((status, reached), (EXTERN_C_OK, true));
	assert_eq!(
		entries,
		vec![(queue_key(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL), EncodedPodRow::new(&[9]).bytes().to_vec())]
	);
}

#[test]
fn a_guest_cannot_read_the_head_of_a_queue_it_does_not_own() {
	// Peek and first expose the due head; a custom guest reading the wheel learns its host's timers.
	for class in [OperatorClass::Managed, OperatorClass::Unmanaged, OperatorClass::Nostate] {
		let (first, first_reached) = with_class_context(class, |ctx| {
			let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
			host_operator_queue_first(
				1,
				ctx,
				KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL.0,
				ptr::null(),
				0,
				BOUND_UNBOUNDED,
				&mut iterator,
			)
		});
		let (peek, peek_reached) = with_class_context(class, |ctx| {
			let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
			host_operator_queue_peek(
				1,
				ctx,
				KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL.0,
				ptr::null(),
				0,
				BOUND_UNBOUNDED,
				1,
				&mut iterator,
			)
		});
		assert_eq!((first, first_reached), (EXTERN_C_ERROR_INTERNAL, false), "{class:?} first");
		assert_eq!((peek, peek_reached), (EXTERN_C_ERROR_INTERNAL, false), "{class:?} peek");
	}
}
