// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::Ordering;

use reifydb_core::interface::operator::FlowCheckpoint;
use reifydb_model::{
	interface::catalog::flow::{FlowId, OperatorId},
	key::operator::state::group::GroupId,
};
use reifydb_runtime::sync::rwlock::{RwLockReadGuard, RwLockWriteGuard};
use reifydb_wal::lsn::Lsn;
use tracing::instrument;

use crate::{
	actor::flush::FlushMessage,
	buffer::WriteBuffer,
	flush::{FlushCoordinator, OperatorCommitGuard},
};

impl Drop for OperatorCommitGuard {
	fn drop(&mut self) {
		if let OperatorCommitGuard::Tracked {
			store,
			id,
		} = self
		{
			store.flush.end_commit(*id);
		}
	}
}

impl FlushCoordinator {
	pub(crate) fn begin_commit(&self) -> u64 {
		self.in_flight.fetch_add(1, Ordering::SeqCst);
		let head = self.checkpoint().and_then(|checkpoint| {
			checkpoint.appended_head().unwrap_or_else(|err| {
				panic!("operator commit could not read the commit log appended head: {err}")
			})
		});
		let id = self.next_guard.fetch_add(1, Ordering::Relaxed);
		self.live_heads.lock().insert(id, head);
		id
	}

	pub(crate) fn end_commit(&self, id: u64) {
		self.live_heads.lock().remove(&id);
		self.in_flight.fetch_sub(1, Ordering::SeqCst);
	}

	pub(crate) fn apply_guard(&self) -> RwLockReadGuard<'_, ()> {
		self.drain.read()
	}

	#[instrument(name = "store::operator::flush::acquire", level = "debug", skip_all)]
	pub(crate) fn flush_guard(&self) -> RwLockWriteGuard<'_, ()> {
		self.drain.write()
	}

	pub(crate) fn record_lsn(&self, lsn: Option<Lsn>) {
		if let Some(lsn) = lsn {
			let mut applied = self.applied.lock();
			*applied = (*applied).max(Some(lsn));
		}
	}

	pub(crate) fn record_applied(
		&self,
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		forgets: &[(OperatorId, GroupId)],
	) {
		if checkpoints.is_empty() && checkpoint_deletes.is_empty() && forgets.is_empty() {
			return;
		}
		let mut global = self.global.lock();
		global.forgotten.extend(forgets.iter().copied());
		for (flow, checkpoint) in checkpoints {
			global.checkpoints.insert(*flow, Some(*checkpoint));
			global.first_unflushed.entry(*flow).or_insert(checkpoint.lsn);
		}
		for flow in checkpoint_deletes {
			global.checkpoints.insert(*flow, None);
			global.first_unflushed.remove(flow);
		}
	}

	pub(crate) fn observe_write(&self, buffer: &WriteBuffer) {
		let (bytes, entries) = buffer.dirty();
		if bytes <= self.limits.dirty_bytes && entries <= self.limits.dirty_entries {
			return;
		}
		if self.triggered.swap(true, Ordering::AcqRel) {
			return;
		}
		self.metrics.lock().wakes += 1;
		let waker = self.waker.lock().clone();
		if let Some(waker) = waker {
			waker.wake(FlushMessage::Pressure);
		}
	}
}
