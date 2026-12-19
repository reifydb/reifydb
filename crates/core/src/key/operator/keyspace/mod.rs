// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod distinct;
pub mod due;
pub mod extremum;
pub mod join;
pub mod lookup;
pub mod operator_queue;
pub mod ringbuffer;
pub mod root;
pub mod row_ttl;
pub mod timer;
pub mod window;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::OperatorState, pod::EncodedPodRow},
};
use reifydb_value::value::row_number::RowNumber;

use crate::{
	key::{
		operator::{
			keyspace::{
				distinct::{DistinctEntry, DistinctLayout},
				due::{
					CustomManagedDue, CustomManagedLatest, ForgetBatch, ForgetPassQueue,
					RollingAgeOut, TumblingSeal,
				},
				extremum::Extremum,
				join::{
					JoinForgetDue, JoinForgetDueKey, JoinLeft, JoinPin, JoinPublished, JoinRight,
					JoinRowForget, JoinRowForgetState, JoinRowForgetSuffix, JoinRowMapping,
					JoinSchema,
				},
				lookup::LookupRead,
				ringbuffer::{
					PartitionedRingbufferEntry, PartitionedRingbufferMeta, RingbufferEntry,
					RingbufferForward, RingbufferMeta, RingbufferNextRow,
				},
				root::{
					CustomManaged, CustomUnmanaged, GateVisibility, GroupRowMapping,
					GuestRowMapping, NodeCounter, SealLedger, SourceWatermark, TakeRow,
				},
				row_ttl::{PartitionedRowTtlEntry, RowTtlEntry},
				timer::TimerWheel,
				window::{
					Accumulator, Emit, EngineMeta, GuestAccumulator, GuestWindowCell, RollingMeta,
					RollingPane, RowIndex, Session, SessionMember, WindowCell,
				},
			},
			state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
			traits::{Keyspace, group_scoped},
		},
		typed::{
			direction::{Asc, Desc},
			layout::{KeyColumn, KeyColumnType, KeyLayout},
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

pub const fn columns_fixed_width(columns: &[KeyColumn]) -> Option<usize> {
	let mut index = 0;
	while index < columns.len() {
		if matches!(columns[index].ty, KeyColumnType::Bytes) {
			return None;
		}
		index += 1;
	}
	Some(columns_width(columns))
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

		const _: () = {
			$(
				KeyColumn::assert_layout(<<$keyspace as Keyspace>::GroupedKey as KeyLayout>::COLUMNS);
				KeyColumn::assert_layout(<<$keyspace as Keyspace>::Suffix as KeyLayout>::COLUMNS);
			)*
		};

		pub fn suffix_fits(id: KeyspaceId, len: usize) -> Option<bool> {
			$(if id == <$keyspace as Keyspace>::ID {
				let columns = <<$keyspace as Keyspace>::Suffix as KeyLayout>::COLUMNS;
				return Some(match columns_fixed_width(columns) {
					None => len >= columns_width(columns),
					Some(width) => len == width,
				});
			})*
			None
		}

		pub fn suffix_width_of(id: KeyspaceId) -> Option<usize> {
			$(if id == <$keyspace as Keyspace>::ID {
				return columns_fixed_width(<<$keyspace as Keyspace>::Suffix as KeyLayout>::COLUMNS);
			})*
			None
		}

		pub fn dispatch<V: KeyspaceVisitor>(id: KeyspaceId, visitor: V) -> Option<V::Output> {
			$(if id == <$keyspace as Keyspace>::ID {
				return Some(visitor.visit::<$keyspace>());
			})*
			None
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
	GuestAccumulator,
	WindowCell,
	GuestWindowCell,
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
	RingbufferMeta,
	RingbufferNextRow,
	PartitionedRingbufferEntry,
	PartitionedRingbufferMeta,
	RowTtlEntry,
	PartitionedRowTtlEntry,
	TimerWheel,
	RollingAgeOut,
	TumblingSeal,
	ForgetPassQueue,
	ForgetBatch,
	DistinctEntry,
	DistinctLayout,
	Extremum,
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
	OperatorQueue {
		queue: KeyspaceId,
		key: EncodedKey,
	},
	OwnerCleared,
	None,
}

pub fn root_sibling(group: GroupId, keyspace: KeyspaceId, suffix: &[u8], row: &EncodedPodRow) -> RootSibling {
	match keyspace {
		KeyspaceId::JOIN_ROW_FORGET => join_row_forget_sibling(group, suffix, row),
		KeyspaceId::SESSION_MEMBER => session_member_sibling(group, suffix),

		KeyspaceId::ACCUMULATOR
		| KeyspaceId::EXTREMUM
		| KeyspaceId::ROLLING_PANE
		| KeyspaceId::SESSION
		| KeyspaceId::ROLLING_META
		| KeyspaceId::ENGINE_META
		| KeyspaceId::EMIT
		| KeyspaceId::ROW_INDEX
		| KeyspaceId::GUEST_ACCUMULATOR
		| KeyspaceId::WINDOW_CELL
		| KeyspaceId::GUEST_WINDOW_CELL
		| KeyspaceId::JOIN_LEFT
		| KeyspaceId::JOIN_RIGHT => RootSibling::OwnerCleared,

		KeyspaceId::JOIN_PUBLISHED
		| KeyspaceId::JOIN_PIN
		| KeyspaceId::JOIN_SCHEMA
		| KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE
		| KeyspaceId::LOOKUP_READ
		| KeyspaceId::JOIN_ROW_MAPPING
		| KeyspaceId::DISTINCT_ENTRY
		| KeyspaceId::DISTINCT_LAYOUT
		| KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT
		| KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL
		| KeyspaceId::OPERATOR_QUEUE_FORGET_PASS
		| KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH
		| KeyspaceId::SOURCE_WATERMARK
		| KeyspaceId::SEAL_LEDGER
		| KeyspaceId::NODE_COUNTER
		| KeyspaceId::GATE_VISIBILITY
		| KeyspaceId::TAKE_ROW
		| KeyspaceId::GROUP_ROW_MAPPING
		| KeyspaceId::GUEST_ROW_MAPPING
		| KeyspaceId::CUSTOM_UNMANAGED
		| KeyspaceId::CUSTOM_MANAGED
		| KeyspaceId::OPERATOR_QUEUE_CUSTOM_MANAGED_DUE
		| KeyspaceId::CUSTOM_MANAGED_LATEST
		| KeyspaceId::RINGBUFFER_FORWARD
		| KeyspaceId::RINGBUFFER_ENTRY
		| KeyspaceId::RINGBUFFER_META
		| KeyspaceId::RINGBUFFER_NEXT_ROW
		| KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY
		| KeyspaceId::PARTITIONED_RINGBUFFER_META
		| KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY
		| KeyspaceId::OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY
		| KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL => RootSibling::None,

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
	RootSibling::OperatorQueue {
		queue: KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE,
		key: EncodedKey::new(
			JoinForgetDueKey {
				at: Asc(at),
				group: Desc(group),
				side: Asc(suffix.side.0),
				row: Asc(suffix.row.0),
			}
			.to_suffix_bytes(),
		),
	}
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
mod tests;
