// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod distinct;
pub mod due;
pub mod join;
pub mod lookup;
pub mod ringbuffer;
pub mod root;
pub mod row_ttl;
pub mod timer;
pub mod window;

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
#[cfg(test)]
use reifydb_value::util::hash::Hash128;
use reifydb_value::value::row_number::RowNumber;

#[cfg(test)]
use crate::key::typed::{BoundedKey, DenseKey};
use crate::{
	key::{
		operator::{
			keyspace::{
				distinct::{DistinctEntry, DistinctLayout},
				due::{
					CustomManagedDue, CustomManagedLatest, ForgetPassQueue, RollingAgeOut,
					TumblingSeal,
				},
				join::{
					JoinForgetDue, JoinLeft, JoinPin, JoinPublished, JoinRight, JoinRowForget,
					JoinRowForgetState, JoinRowForgetSuffix, JoinRowMapping, JoinSchema,
					join_forget_due_key,
				},
				lookup::LookupRead,
				ringbuffer::{
					PartitionedRingbufferEntry, PartitionedRingbufferMeta,
					PartitionedRingbufferTtlArm, RingbufferEntry, RingbufferForward,
					RingbufferMeta, RingbufferNextRow, RingbufferTtlArm,
				},
				root::{
					CustomManaged, CustomUnmanaged, GateVisibility, GroupRowMapping,
					GuestRowMapping, NodeCounter, SealLedger, SourceWatermark, TakeRow,
				},
				row_ttl::{
					PartitionedRowTtlArm, PartitionedRowTtlEntry, PartitionedRowTtlForward,
					RowTtlArm, RowTtlEntry, RowTtlForward,
				},
				timer::{TimerIndex, TimerWheel},
				window::{
					Accumulator, Emit, EngineMeta, GuestAccumulator, RollingMeta, RollingPane,
					RowIndex, Session, SessionMember, WindowMeta,
				},
			},
			state::{GroupId, GroupStateKey, KeyspaceId, OperatorStateKey},
			traits::{Keyspace, group_scoped},
		},
		typed::{
			direction::Asc,
			layout::{KeyColumn, KeyLayout},
		},
	},
	state::typed::{SuffixBytes, typed_key},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyspaceSpec {
	pub name: &'static str,
	pub id: KeyspaceId,
	pub range_cached: bool,
	pub columns: &'static [KeyColumn],
	pub suffix: &'static [KeyColumn],
}

pub const fn columns_width(columns: &[KeyColumn]) -> usize {
	let mut width = 0;
	let mut index = 0;
	while index < columns.len() {
		width += columns[index].ty.width();
		index += 1;
	}
	width
}

impl KeyspaceSpec {
	pub const fn suffix_width(&self) -> usize {
		columns_width(self.suffix)
	}
}

struct GroupScoped;

impl KeyspaceVisitor for GroupScoped {
	type Output = bool;

	fn visit<K: Keyspace>(self) -> Self::Output {
		const { group_scoped::<K>() }
	}
}

/// The runtime form of `group_scoped`, for callers that hold an id rather than the type. `None` names
/// a keyspace the catalogue does not carry.
pub fn group_scoped_id(id: KeyspaceId) -> Option<bool> {
	dispatch(id, GroupScoped)
}

pub trait KeyspaceVisitor {
	type Output;

	fn visit<K: Keyspace>(self) -> Self::Output;
}

macro_rules! catalogue {
	($($keyspace:ty),* $(,)?) => {
		pub const KEYSPACES: &[KeyspaceSpec] = &[
			$(KeyspaceSpec {
				name: <$keyspace as Keyspace>::NAME,
				id: <$keyspace as Keyspace>::ID,
				range_cached: <$keyspace as Keyspace>::RANGE_CACHED,
				columns: <<$keyspace as Keyspace>::GroupedKey as KeyLayout>::COLUMNS,
				suffix: <<$keyspace as Keyspace>::Suffix as KeyLayout>::COLUMNS,
			}),*
		];

		pub const REGISTERED: [u64; 4] = {
			let mut bits = [0u64; 4];
			$({
				let id = <$keyspace as Keyspace>::ID.0;
				bits[(id >> 6) as usize] |= 1u64 << (id & 63);
			})*
			bits
		};

		pub fn suffix_width_of(id: KeyspaceId) -> Option<usize> {
			$(if id == <$keyspace as Keyspace>::ID {
				return Some(columns_width(<<$keyspace as Keyspace>::Suffix as KeyLayout>::COLUMNS));
			})*
			None
		}

		pub fn dispatch<V: KeyspaceVisitor>(id: KeyspaceId, visitor: V) -> Option<V::Output> {
			$(if id == <$keyspace as Keyspace>::ID {
				return Some(visitor.visit::<$keyspace>());
			})*
			None
		}

		#[cfg(test)]
		fn every_keyspace_round_trips() {
			$(round_trips::<$keyspace>();)*
		}

		#[cfg(test)]
		fn every_keyspace_carries_its_group() {
			$(carries_its_group::<$keyspace>();)*
		}

		#[cfg(test)]
		fn group_scoped_keyspaces() -> usize {
			let mut count = 0;
			$(if group_scoped::<$keyspace>() {
				count += 1;
			})*
			count
		}
	};
}

catalogue!(
	Accumulator,
	Session,
	RollingMeta,
	EngineMeta,
	Emit,
	RowIndex,
	SessionMember,
	WindowMeta,
	GuestAccumulator,
	JoinLeft,
	JoinRight,
	JoinPublished,
	JoinPin,
	JoinSchema,
	JoinRowForget,
	JoinForgetDue,
	JoinRowMapping,
	RingbufferForward,
	RingbufferEntry,
	RingbufferTtlArm,
	RingbufferMeta,
	RingbufferNextRow,
	PartitionedRingbufferEntry,
	PartitionedRingbufferTtlArm,
	PartitionedRingbufferMeta,
	RowTtlEntry,
	PartitionedRowTtlEntry,
	RowTtlForward,
	PartitionedRowTtlForward,
	RowTtlArm,
	PartitionedRowTtlArm,
	TimerWheel,
	TimerIndex,
	RollingAgeOut,
	TumblingSeal,
	ForgetPassQueue,
	DistinctEntry,
	DistinctLayout,
	SourceWatermark,
	SealLedger,
	NodeCounter,
	GateVisibility,
	GroupRowMapping,
	GuestRowMapping,
	CustomUnmanaged,
	CustomManaged,
	CustomManagedDue,
	CustomManagedLatest,
	LookupRead,
	RollingPane,
	TakeRow,
);

#[derive(Clone, Debug)]
pub enum RootSibling {
	Derived(GroupStateKey),
	OwnerCleared,
	None,
}

pub fn root_sibling(group: GroupId, keyspace: KeyspaceId, suffix: &[u8], row: &EncodedPodRow) -> RootSibling {
	match keyspace {
		KeyspaceId::JOIN_ROW_FORGET => join_row_forget_sibling(group, suffix, row),
		KeyspaceId::SESSION_MEMBER => session_member_sibling(group, suffix),

		KeyspaceId::ACCUMULATOR
		| KeyspaceId::ROLLING_PANE
		| KeyspaceId::SESSION
		| KeyspaceId::ROLLING_META
		| KeyspaceId::ENGINE_META
		| KeyspaceId::EMIT
		| KeyspaceId::ROW_INDEX
		| KeyspaceId::WINDOW_META
		| KeyspaceId::GUEST_ACCUMULATOR
		| KeyspaceId::JOIN_LEFT
		| KeyspaceId::JOIN_RIGHT => RootSibling::OwnerCleared,

		KeyspaceId::JOIN_PUBLISHED
		| KeyspaceId::JOIN_PIN
		| KeyspaceId::JOIN_SCHEMA
		| KeyspaceId::JOIN_FORGET_DUE
		| KeyspaceId::LOOKUP_READ
		| KeyspaceId::JOIN_ROW_MAPPING
		| KeyspaceId::DISTINCT_ENTRY
		| KeyspaceId::DISTINCT_LAYOUT
		| KeyspaceId::ROLLING_AGE_OUT
		| KeyspaceId::TUMBLING_SEAL
		| KeyspaceId::FORGET_PASS_QUEUE
		| KeyspaceId::SOURCE_WATERMARK
		| KeyspaceId::SEAL_LEDGER
		| KeyspaceId::NODE_COUNTER
		| KeyspaceId::GATE_VISIBILITY
		| KeyspaceId::TAKE_ROW
		| KeyspaceId::GROUP_ROW_MAPPING
		| KeyspaceId::GUEST_ROW_MAPPING
		| KeyspaceId::CUSTOM_UNMANAGED
		| KeyspaceId::CUSTOM_MANAGED
		| KeyspaceId::CUSTOM_MANAGED_DUE
		| KeyspaceId::CUSTOM_MANAGED_LATEST
		| KeyspaceId::RINGBUFFER_FORWARD
		| KeyspaceId::RINGBUFFER_ENTRY
		| KeyspaceId::RINGBUFFER_TTL_ARM
		| KeyspaceId::RINGBUFFER_META
		| KeyspaceId::RINGBUFFER_NEXT_ROW
		| KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY
		| KeyspaceId::PARTITIONED_RINGBUFFER_TTL_ARM
		| KeyspaceId::PARTITIONED_RINGBUFFER_META
		| KeyspaceId::ROW_TTL_ENTRY
		| KeyspaceId::PARTITIONED_ROW_TTL_ENTRY
		| KeyspaceId::ROW_TTL_FORWARD
		| KeyspaceId::PARTITIONED_ROW_TTL_FORWARD
		| KeyspaceId::ROW_TTL_ARM
		| KeyspaceId::PARTITIONED_ROW_TTL_ARM
		| KeyspaceId::TIMER_WHEEL
		| KeyspaceId::TIMER_INDEX => RootSibling::None,

		other => panic!(
			"keyspace {} answers nothing about root siblings; a keyspace that reaches a group sweep \
			 unclassified would leave whatever it points at outside the group orphaned behind a group \
			 id nothing can resolve again",
			other.name()
		),
	}
}

fn join_row_forget_sibling(group: GroupId, suffix: &[u8], row: &EncodedPodRow) -> RootSibling {
	let Some(suffix) = JoinRowForgetSuffix::from_suffix_bytes(suffix) else {
		panic!("a join row forget key carries a suffix that keyspace cannot decode");
	};
	let at = match JoinRowForgetState::decode_state(row) {
		Ok(state) => state.at,
		Err(err) => {
			panic!("a join row forget row will not decode, so its due index key cannot be derived: {err}")
		}
	};
	RootSibling::Derived(join_forget_due_key(at, group, suffix.side.0, suffix.row.0))
}

fn session_member_sibling(group: GroupId, suffix: &[u8]) -> RootSibling {
	let Some(row) = Asc::<RowNumber>::from_suffix_bytes(suffix) else {
		panic!("a session member key carries a suffix that keyspace cannot decode");
	};
	RootSibling::Derived(typed_key::<RowIndex>(GroupId::hashed(group.partition()), &row))
}

pub fn root_sibling_of(key: &GroupStateKey, row: &EncodedPodRow) -> Option<RootSibling> {
	let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_encoded().as_bytes())?;
	Some(root_sibling(group, keyspace, suffix, row))
}

#[cfg(test)]
fn round_trips<K: Keyspace>() {
	// low() is every column at the start of its own order, so a join that hardcoded a column to its
	// minimum would round trip against low() alone; stepping the suffix first is what makes the
	// probe able to fail
	let mut suffix = <K::Suffix as BoundedKey>::low();
	for step in 0..4 {
		let key = K::join(GroupId::hashed(Hash128(9)), suffix.clone());
		let (group, split) = K::split(&key);
		assert_eq!(split, suffix, "{}: step {step}: a suffix must survive join then split", K::NAME);
		assert_eq!(
			K::join(group, split.clone()),
			key,
			"{}: step {step}: split then join must return the same key",
			K::NAME
		);
		let (again_group, again_split) = K::split(&K::join(group, split.clone()));
		assert_eq!(
			(again_group, again_split),
			(group, split),
			"{}: step {step}: a second round trip must not drift, or the container's identity is \
			 lost on every rewrite",
			K::NAME
		);
		match suffix.successor() {
			Some(next) => suffix = next,
			None => break,
		}
	}
}

#[cfg(test)]
fn carries_its_group<K: Keyspace>() {
	// a keyspace whose typed layout drops the group answers every group's read with one shared row: the
	// sqlite primary key loses the column, so writes from different groups overwrite each other and reads
	// come back stamped GroupId::ROOT. The suffix round trip alone cannot see it, because a join that
	// hardcodes ROOT still returns the suffix it was handed. A keyspace is group-scoped exactly when its
	// key is its suffix behind a leading group column; one whose key adds nothing to its suffix carries
	// the group as payload at most, is ROOT-only by construction, and must collapse every group to ROOT.
	let inside_one_group = group_scoped::<K>();
	let mut suffix = <K::Suffix as BoundedKey>::low();
	for step in 0..4 {
		for group in [
			GroupId::ROOT,
			GroupId::hashed(Hash128(1)),
			GroupId::hashed(Hash128(9)),
			GroupId::hashed(Hash128(u128::MAX)),
		] {
			let (back, _) = K::split(&K::join(group, suffix.clone()));
			if inside_one_group {
				assert_eq!(
					back,
					group,
					"{}: step {step}: a group must survive join then split",
					K::NAME
				);
			} else {
				assert_eq!(
					back,
					GroupId::ROOT,
					"{}: step {step}: a keyspace with no group column must collapse every group to \
					 ROOT, or its writers believe a group is kept that the key cannot hold",
					K::NAME
				);
			}
		}
		if inside_one_group {
			let distinct = K::join(GroupId::hashed(Hash128(1)), suffix.clone());
			let other = K::join(GroupId::hashed(Hash128(9)), suffix.clone());
			assert_ne!(
				distinct.to_suffix_bytes(),
				other.to_suffix_bytes(),
				"{}: step {step}: two groups holding the same suffix must not encode to one primary key",
				K::NAME
			);
		}
		match suffix.successor() {
			Some(next) => suffix = next,
			None => break,
		}
	}
}

#[cfg(test)]
mod tests;
