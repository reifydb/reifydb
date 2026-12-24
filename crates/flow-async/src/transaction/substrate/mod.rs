// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	commit::tracker::WriteTracker,
	interface::operator::{FlowCheckpoint, OperatorSlice, OperatorStateWrite},
};
use reifydb_model::{
	actors::pending::{Pending, PendingWrite},
	interface::catalog::flow::FlowId,
	key::operator::state::GroupStateKey,
};
use reifydb_store_operator::{api::StateRead, store::OperatorStore};
use reifydb_transaction::dictionary::DictionaryAllocatorRegistry;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	error::FlowAsyncError,
	transaction::{
		output_watermark::OutputWatermarks,
		scope::{OperatorScope, operator_state_coordinates},
	},
};

#[derive(Clone)]
pub struct FlowSubstrate {
	pub dictionary: DictionaryAllocatorRegistry,
	pub output_watermarks: OutputWatermarks,
	pub operators: Option<OperatorStore>,
	pub writes: WriteTracker,
}

impl FlowSubstrate {
	pub fn new(dictionary: DictionaryAllocatorRegistry, writes: WriteTracker) -> Self {
		Self {
			dictionary,
			output_watermarks: OutputWatermarks::default(),
			operators: None,
			writes,
		}
	}

	pub fn with_dictionary(
		dictionary: DictionaryAllocatorRegistry,
		operators: OperatorStore,
		writes: WriteTracker,
	) -> Self {
		Self {
			operators: Some(operators),
			..Self::new(dictionary, writes)
		}
	}
}

#[instrument(name = "flow::substrate::operator_section", level = "trace", skip_all, fields(
	pending_count = pending.len(),
	checkpoint_count = checkpoints.len()
))]
pub fn operator_section(
	store: &OperatorStore,
	pending: &Pending,
	checkpoints: &[(FlowId, FlowCheckpoint)],
	deletes: &[FlowId],
) -> Result<(OperatorSlice, Vec<bool>), ValueError> {
	let mut writes = Vec::new();
	let mut existed = Vec::new();
	let mut unknown_at = Vec::new();
	let mut probes = Vec::new();
	for (key, write) in pending.state_sorted() {
		let Some(OperatorScope {
			operator,
			inner,
		}) = operator_state_coordinates(key)
		else {
			return Err(FlowAsyncError::PendingStateKeyUndecodable {
				key: key.clone(),
			}
			.into());
		};
		let state_key = GroupStateKey::bound_unchecked(inner);
		match pending.pre_at(key) {
			Some(exists) => existed.push(exists),
			None if matches!(write, PendingWrite::Remove { .. }) => existed.push(false),
			None => {
				unknown_at.push(existed.len());
				probes.push((operator, state_key.clone()));
				existed.push(false);
			}
		}
		writes.push((
			operator,
			state_key,
			match write {
				PendingWrite::Set(row) => OperatorStateWrite::Set(EncodedPodRow::from(row.clone())),
				PendingWrite::Remove {
					..
				} => OperatorStateWrite::Remove,
			},
		));
	}
	if !probes.is_empty() {
		for (index, exists) in unknown_at.into_iter().zip(store.state_exists(&probes)?) {
			existed[index] = exists;
		}
	}
	Ok((
		OperatorSlice {
			writes,
			checkpoints: checkpoints.to_vec(),
			deletes: deletes.to_vec(),
			forgets: pending.forgets().to_vec(),
		},
		existed,
	))
}

#[cfg(test)]
pub(crate) mod tests;
