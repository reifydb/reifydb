// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::interface::operator::FlowCheckpoint;
use reifydb_model::{common::CommitVersion, interface::catalog::flow::FlowId};
use reifydb_wal::lsn::Lsn;

use crate::flush::FlushCoordinator;

impl FlushCoordinator {
	pub(crate) fn record_checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) {
		let mut global = self.global.lock();
		global.checkpoints.insert(flow, Some(checkpoint));
		global.first_unflushed.entry(flow).or_insert(checkpoint.lsn);
	}

	pub(crate) fn record_checkpoint_delete(&self, flow: FlowId) {
		let mut global = self.global.lock();
		global.checkpoints.insert(flow, None);
		global.first_unflushed.remove(&flow);
	}

	pub(crate) fn lookup_checkpoint(&self, flow: FlowId) -> Option<Option<FlowCheckpoint>> {
		let global = self.global.lock();
		if let Some(entry) = global.checkpoints.get(&flow) {
			return Some(*entry);
		}
		global.in_flight_checkpoints.get(&flow).copied()
	}

	pub(crate) fn checkpoint_entries(&self) -> Vec<(FlowId, Option<FlowCheckpoint>)> {
		let global = self.global.lock();
		let mut merged: BTreeMap<FlowId, Option<FlowCheckpoint>> = BTreeMap::new();
		merged.extend(global.in_flight_checkpoints.iter().map(|(flow, entry)| (*flow, *entry)));
		merged.extend(global.checkpoints.iter().map(|(flow, entry)| (*flow, *entry)));
		merged.into_iter().collect()
	}

	pub(crate) fn lowest_checkpoint(&self) -> Option<CommitVersion> {
		let global = self.global.lock();
		global.in_flight_checkpoints
			.values()
			.chain(global.checkpoints.values())
			.flatten()
			.map(|checkpoint| checkpoint.version)
			.min()
	}

	pub(crate) fn lowest_checkpoint_lsn(&self) -> Option<Lsn> {
		self.global.lock().first_unflushed.values().min().copied()
	}
}
