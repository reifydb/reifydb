// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_types)]

#[cfg(not(reifydb_single_threaded))]
use std::sync::Arc;

use reifydb_model::{common::CommitVersion, delta::Delta};
#[cfg(not(reifydb_single_threaded))]
use reifydb_runtime::sync::thread::{Builder, JoinHandle};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};

use super::{CommitShared, CommittedWindow, CreateCommitResult, OracleState, Prepared, SpanTiming};
use crate::multi::{
	combining::{CombiningQueue, Servicer},
	conflict::ConflictManager,
	transaction::{version::VersionProvider, write::commit::CommitRebase},
};

pub(crate) struct CommitPayload {
	version: CommitVersion,
	window_size: u64,
	lsn_step: u64,
	conflicts: Option<ConflictManager>,
	deltas: Option<CowVec<Delta>>,
	rebase: Option<Box<CommitRebase>>,
	prepared: Option<Prepared>,
	result: Option<Result<CreateCommitResult, ValueError>>,
	evicted: Vec<CommittedWindow>,
}

pub(crate) type CommitQueue = CombiningQueue<CommitPayload>;

#[cfg(not(reifydb_single_threaded))]
pub(crate) fn spawn_sequencer<L>(shared: &Arc<CommitShared<L>>) -> JoinHandle<()>
where
	L: VersionProvider + 'static,
{
	let shared = Arc::clone(shared);
	Builder::new()
		.name("txn-oracle-commit".into())
		.spawn(move || shared.queue.sequencer_loop(&*shared, &shared.inner))
		.expect("spawning the oracle commit sequencer thread must succeed")
}

impl<L> CommitShared<L>
where
	L: VersionProvider,
{
	pub(crate) fn commit(
		&self,
		version: CommitVersion,
		conflicts: ConflictManager,
		deltas: CowVec<Delta>,
		rebase: Option<Box<CommitRebase>>,
		prepared: Option<Prepared>,
		window_size: u64,
		lsn_step: u64,
	) -> Result<(CreateCommitResult, CowVec<Delta>), ValueError> {
		let payload = CommitPayload {
			version,
			window_size,
			lsn_step,
			conflicts: Some(conflicts),
			deltas: Some(deltas),
			rebase,
			prepared,
			result: None,
			evicted: Vec::new(),
		};
		let mut payload = self.queue.commit(self, &self.inner, payload);
		let result = payload.result.take().expect("a serviced commit request must carry a result");
		let deltas = payload.deltas.take().expect("a serviced commit request must hand its deltas back");
		result.map(|result| (result, deltas))
	}
}

impl<L> Servicer for CommitShared<L>
where
	L: VersionProvider,
{
	type State = OracleState;
	type Payload = CommitPayload;

	fn serve(&self, state: &mut OracleState, payload: &mut CommitPayload) {
		let conflicts =
			payload.conflicts.take().expect("a queued commit request must carry a conflict manager");
		let deltas = payload.deltas.as_mut().expect("a queued commit request must carry its deltas");
		let result = self.service(
			state,
			payload.version,
			conflicts,
			deltas,
			payload.rebase.take(),
			payload.prepared.take(),
			payload.window_size,
			payload.lsn_step,
			SpanTiming::current(),
			&mut payload.evicted,
		);
		payload.result = Some(result);
	}
}
