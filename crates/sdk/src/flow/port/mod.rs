// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroUsize, ops::Bound};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, pod::EncodedPodRow},
};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_macro::operator_port;
use reifydb_model::{
	common::{OperatorClass, WindowRequirements},
	flow::parameter::DeclaredParameter,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
	state::{
		batch::StateBatch,
		operator_queue::OperatorQueueEntry,
		timer::{ScannedCell, TimerKind, TimerMove},
	},
};
use reifydb_value::{
	config::ExtensionParams,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		row_number::RowNumber,
	},
};

use crate::{
	error::SdkError,
	flow::{
		operator::{context::Target, timer::Timer, view::in_process::DictionaryValues},
		port::{codec::LEAF_CODEC_VERSION, hash::mix},
	},
};

pub mod codec;
pub mod hash;
pub mod message;
#[cfg(any(test, feature = "testing"))]
pub mod sample;
pub mod shim;

pub const OPERATOR_PORT_ABI_TAG: u64 = mix(mix(HOST_PORT_HASH, GUEST_PORT_HASH), LEAF_CODEC_VERSION);

#[operator_port]
pub trait HostPort {
	fn state_target(&mut self, operator: OperatorId) -> Result<(), SdkError>;

	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, SdkError>;

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError>;

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError>;

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError>;

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), SdkError>;

	fn state_range(
		&mut self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		page: NonZeroUsize,
	) -> Result<RangePage, SdkError>;

	fn state_last(
		&mut self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
	) -> Result<Option<(GroupStateKey, EncodedPodRow)>, SdkError>;

	fn state_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError>;

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, SdkError>;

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

	fn emit(&mut self, diff: EmitDiff) -> Result<(), SdkError>;

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError>;

	fn forget_groups_at_flush(&mut self, groups: &[GroupId]) -> Result<(), SdkError>;

	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), SdkError>;

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>;

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, SdkError>;

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>;

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), SdkError>;
}

#[operator_port]
pub trait GuestPort {
	fn describe(&mut self) -> Result<OperatorDescriptor, SdkError>;

	fn create(&mut self, operator: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<(), SdkError>;

	fn bind(&mut self, input: &RowLayout) -> Result<(), SdkError>;

	fn apply(
		&mut self,
		host: &mut impl HostPort,
		info: CallInfo,
		change: &Change,
		dictionaries: &[DiffDictionaries],
	) -> Result<(), SdkError>;

	fn on_timer(&mut self, host: &mut impl HostPort, info: CallInfo, timer: Timer<'_>) -> Result<(), SdkError>;

	fn sample(&mut self) -> Result<Option<OperatorSample>, SdkError>;
}

#[operator_port]
#[derive(Debug, Clone, PartialEq)]
pub struct RangePage {
	pub rows: Vec<(GroupStateKey, EncodedPodRow)>,
	pub resume: Option<Bound<Vec<u8>>>,
}

#[operator_port]
#[derive(Debug, Clone, PartialEq)]
pub struct EmitDiff {
	pub target: Target,
	pub diff: Diff,
}

#[operator_port]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallInfo {
	pub batch_time: DateTime,
	pub forgets_groups: bool,
	pub continues: bool,
	pub more: bool,
}

#[operator_port]
#[derive(Debug, Clone, PartialEq)]
pub struct DiffDictionaries {
	pub pre: DictionaryValues,
	pub post: DictionaryValues,
}

#[operator_port]
#[derive(Debug, Clone, PartialEq)]
pub struct OperatorDescriptor {
	pub name: String,
	pub version: String,
	pub description: String,
	pub parameters: Vec<DeclaredParameter>,
	pub input: Vec<PortColumn>,
	pub output: Vec<PortColumn>,
	pub capabilities: Vec<OperatorCapability>,
	pub class: OperatorClass,
	pub window: WindowRequirements,
}

#[operator_port]
#[derive(Debug, Clone, PartialEq)]
pub struct PortColumn {
	pub name: String,
	pub type_constraint: TypeConstraint,
	pub description: String,
	pub dictionary_of: Option<PortDictionaryOf>,
}

#[operator_port]
#[derive(Debug, Clone, PartialEq)]
pub struct PortDictionaryOf {
	pub parameter: Option<String>,
	pub column: Option<String>,
}

#[cfg(test)]
pub(crate) mod tests;
