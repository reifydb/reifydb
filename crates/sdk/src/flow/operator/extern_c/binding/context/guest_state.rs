// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
use reifydb_model::{
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	state::{batch::StateBatch, timer::ScannedCell},
};

use crate::{
	error::SdkError,
	flow::operator::{
		context::{GuestBound, GuestState},
		state::State,
	},
};

impl GuestState for State<'_> {
	fn get<T: OperatorState>(&self, keys: &[GroupStateKey]) -> Result<Vec<Option<T>>, SdkError> {
		State::get(self, keys)
	}
	fn set<T: OperatorState>(&mut self, rows: &[(GroupStateKey, T)]) -> Result<(), SdkError> {
		State::set(self, rows)
	}
	fn remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		State::remove(self, keys)
	}
	fn contains(&self, keys: &[GroupStateKey]) -> Result<Vec<bool>, SdkError> {
		State::contains(self, keys)
	}
	fn get_bytes(
		&self,
		keys: &[GroupStateKey],
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		State::get_bytes(self, keys, visit)
	}

	fn set_bytes(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError> {
		State::set_bytes(self, rows)
	}

	fn remove_bytes(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		State::remove(self, keys)
	}

	fn batch_bytes(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError> {
		State::batch_bytes(self, keys)
	}

	fn write_batch_bytes(&mut self, batch: StateBatch) -> Result<(), SdkError> {
		State::write_batch_bytes(self, batch)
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
		State::range_bytes_visit(self, group, keyspace, start, end, limit, visit)
	}

	fn sweep_bytes(
		&self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError> {
		State::sweep_bytes(self, groups, limit, keyspaces)
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, SdkError> {
		State::take_scanned_cells(self)
	}
}
