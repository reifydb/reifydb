// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod actor;
mod pending;

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::Arc,
};

use reifydb_core::interface::operator::{FlowCheckpoint, OperatorSlice};
use reifydb_engine::engine::StandardEngine;
use reifydb_flow_async::transaction::{ViewLayers, substrate::operator_section};
use reifydb_model::{
	actors::pending::Pending,
	common::{CommitVersion, SourceVersion},
	interface::catalog::{flow::FlowId, id::buffer::QueueId},
	key::operator::state::is_source_watermark,
};
use reifydb_runtime::{actor::system::ActorHandle, context::clock::Instant};
use reifydb_store_operator::{
	api::{Checkpoints, StateWrite},
	store::OperatorStore,
	types::classify_slice,
};
use reifydb_transaction::commit::{Committed, DeferredFlowCommit};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	commit::{
		committer::pending::{ClassifiedSlice, apply_pending_writes, push_if_not_empty, release_slices},
		quiescence::FlowMaterialization,
	},
	marker::{InputMarkers, MarkerPlane, WrittenView},
	progress::tracker::{CommitOutput, FlowPositionTracker},
};

const COMMITTER_BATCH_SIZE: usize = 1024;

pub type CommitterHandle = ActorHandle<CommitterMessage>;

pub(crate) type SliceCommitReply = Box<dyn FnOnce(Result<CommitVersion, ValueError>) + Send>;
pub(crate) type TickCommitReply = Box<dyn FnOnce(Result<CommitVersion, ValueError>) + Send>;

pub enum CommitterMessage {
	Slice {
		slice: FlowSlice,
		reply: SliceCommitReply,
	},

	Tick {
		flow_id: FlowId,
		members: Vec<FlowId>,
		source: SourceVersion,
		pending: Pending,
		owned_queues: Arc<BTreeSet<QueueId>>,
		reply: TickCommitReply,
	},

	Flush,
}

pub struct CommitterActor {
	committer: Committer,
	name: &'static str,
}

pub struct CommitterState {
	groups: BTreeMap<SourceVersion, Vec<(FlowSlice, SliceCommitReply)>>,
	flush_queued: bool,
}

pub struct FlowSlice {
	pub combined: Pending,

	pub checkpoints: Vec<(FlowId, FlowCheckpoint)>,

	pub checkpoint_deletes: Vec<FlowId>,

	pub emitted: bool,

	pub source: Option<SourceVersion>,

	pub written_views: Vec<WrittenView>,

	pub input_markers: Option<InputMarkers>,

	pub flow_id: Option<FlowId>,

	pub read_at: Option<Instant>,

	pub first_source: Option<SourceVersion>,

	pub layers: Vec<(SourceVersion, Pending)>,

	pub owned_queues: Arc<BTreeSet<QueueId>>,
}

impl FlowSlice {
	pub fn empty() -> Self {
		Self {
			combined: Pending::new(),
			checkpoints: Vec::new(),
			checkpoint_deletes: Vec::new(),
			emitted: false,
			source: None,
			written_views: Vec::new(),
			input_markers: None,
			flow_id: None,
			read_at: None,
			first_source: None,
			layers: Vec::new(),
			owned_queues: Arc::default(),
		}
	}

	fn produced_output(&self) -> bool {
		produced_output(&self.combined, self.emitted)
	}
}

pub(crate) fn produced_output(pending: &Pending, emitted: bool) -> bool {
	!pending.is_empty_except(is_source_watermark) || emitted
}

#[derive(Clone)]
pub struct Committer {
	engine: StandardEngine,
	flow_tracker: FlowPositionTracker,
	materialization: FlowMaterialization,
	operators: OperatorStore,
	markers: Option<MarkerPlane>,
}

impl Committer {
	pub fn new(
		engine: StandardEngine,
		flow_tracker: FlowPositionTracker,
		materialization: FlowMaterialization,
		operators: OperatorStore,
	) -> Self {
		Self {
			engine,
			flow_tracker,
			materialization,
			operators,
			markers: None,
		}
	}

	pub(crate) fn with_markers(mut self, markers: Option<MarkerPlane>) -> Self {
		self.markers = markers;
		self
	}

	#[instrument(name = "flow::committer::commit_slices", level = "debug", skip_all, fields(
		committer = name,
		slices = members.len()
	))]
	fn commit_slices(
		&self,
		name: &'static str,
		slices: Arc<Vec<FlowSlice>>,
		members: Vec<(usize, SliceCommitReply)>,
	) {
		self.submit_slices(name, slices, members)
	}

	#[instrument(name = "flow::committer::retry_slice", level = "debug", skip_all, fields(committer = name))]
	fn retry_slice(&self, name: &'static str, slices: Arc<Vec<FlowSlice>>, member: (usize, SliceCommitReply)) {
		self.submit_slices(name, slices, vec![member])
	}

	fn submit_slices(
		&self,
		name: &'static str,
		slices: Arc<Vec<FlowSlice>>,
		members: Vec<(usize, SliceCommitReply)>,
	) {
		let mut classified = Vec::with_capacity(members.len());
		for (index, reply) in members {
			let slice = &slices[index];
			match operator_section(
				&self.operators,
				&slice.combined,
				&slice.checkpoints,
				&slice.checkpoint_deletes,
			) {
				Ok((operator, existed)) => classified.push((index, reply, operator, existed)),
				Err(e) => (reply)(Err(e)),
			}
		}
		if classified.is_empty() {
			return;
		}
		let sections: Vec<(usize, OperatorSlice)> =
			classified.iter().map(|(index, _, operator, _)| (*index, operator.clone())).collect();

		let guard = self.operators.begin_commit();
		let result = self.commit_group(&slices, sections);
		match result {
			Ok(committed) => {
				for (index, reply, operator, existed) in classified {
					(reply)(Ok(self.finish_slice(&slices[index], &operator, &existed, committed)));
				}
				release_slices(slices);
			}
			Err(e) => match <[ClassifiedSlice; 1]>::try_from(classified) {
				Ok([(_, reply, _, _)]) => (reply)(Err(e)),
				Err(classified) => {
					for (index, reply, _, _) in classified {
						self.retry_slice(name, Arc::clone(&slices), (index, reply));
					}
				}
			},
		}
		drop(guard);
	}

	fn commit_group(
		&self,
		slices: &[FlowSlice],
		sections: Vec<(usize, OperatorSlice)>,
	) -> Result<Committed, ValueError> {
		let mut commit = self.engine.begin_deferred_flow_commit()?;
		for (index, operator) in sections {
			self.apply_slice(&mut commit, &slices[index], operator)?;
		}
		commit.commit()
	}

	fn commit_tick(
		&self,
		pending: &Pending,
		source: SourceVersion,
		operator: OperatorSlice,
		owned_queues: &BTreeSet<QueueId>,
	) -> Result<Committed, ValueError> {
		let mut commit = self.engine.begin_deferred_flow_commit()?;
		self.apply_tick(&mut commit, pending, source, operator, owned_queues)?;
		commit.commit()
	}

	#[instrument(name = "flow::committer::apply_slice", level = "debug", skip_all)]
	fn apply_slice(
		&self,
		commit: &mut DeferredFlowCommit,
		slice: &FlowSlice,
		operator: OperatorSlice,
	) -> Result<(), ValueError> {
		commit.own_queues(slice.owned_queues.iter().copied());
		self.operators.check_checkpoints(&operator.checkpoints)?;
		push_if_not_empty(commit, operator);
		if slice.layers.len() < 2 {
			if let Some(source) = slice.source {
				commit.begin_layer(source);
			}
			apply_pending_writes(commit, &slice.combined)?;
		} else {
			for (source, layer) in &slice.layers {
				commit.begin_layer(*source);
				apply_pending_writes(commit, layer)?;
			}
		}
		if let Some(input) = &slice.input_markers {
			for written in &slice.written_views {
				commit.attach_view_markers(written.view, input.markers())?;
			}
		}
		Ok(())
	}

	#[instrument(name = "flow::committer::finish_slice", level = "trace", skip_all, fields(
		write_count = slice.combined.len(),
		checkpoint_count = slice.checkpoints.len()
	))]
	fn finish_slice(
		&self,
		slice: &FlowSlice,
		operator: &OperatorSlice,
		existed: &[bool],
		committed: Committed,
	) -> CommitVersion {
		self.apply_operator_slice(operator, existed, committed);
		let version = committed.version;
		if let Some(markers) = &self.markers {
			markers.record(version, slice);
		}
		if slice.produced_output() {
			self.materialization.record_output(version);
		}
		let first = slice.first_source;
		let output = match slice.layers.len() > 1 {
			false => CommitOutput::OneSource,
			true if slice
				.checkpoints
				.iter()
				.any(|(flow_id, _)| self.flow_tracker.is_lookup_producer(*flow_id)) =>
			{
				CommitOutput::of_layers(ViewLayers::from_pending(&slice.layers))
			}
			true => CommitOutput::PerSourceUntracked,
		};
		self.post_commit_slice(
			version,
			first,
			slice.source,
			output,
			&slice.checkpoints,
			&slice.checkpoint_deletes,
		);
		version
	}

	#[instrument(name = "flow::committer::apply_operator_slice", level = "trace", skip_all, fields(
		write_count = operator.writes.len(),
		checkpoint_count = operator.checkpoints.len()
	))]
	fn apply_operator_slice(&self, operator: &OperatorSlice, existed: &[bool], committed: Committed) {
		if operator.is_empty() {
			return;
		}
		let Some(lsn) = committed.lsn else {
			panic!(
				"an operator slice committed at version {} without a commit log lsn; its state was never logged",
				committed.version.0
			);
		};
		if let Err(e) = self.operators.apply_batch_with_checkpoints(
			&classify_slice(operator, existed),
			&operator.checkpoints,
			&operator.deletes,
			&operator.forgets,
			Some(lsn),
		) {
			panic!("operator state for lsn {} is in the commit log but failed to apply: {e}", lsn.as_u64());
		}
	}

	#[instrument(name = "flow::committer::post_commit_slice", level = "trace", skip_all, fields(
		checkpoint_count = checkpoints.len()
	))]
	fn post_commit_slice(
		&self,
		commit: CommitVersion,
		first: Option<SourceVersion>,
		source: Option<SourceVersion>,
		output: CommitOutput,
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
	) {
		for (flow_id, checkpoint) in checkpoints {
			let version = checkpoint.version;
			let source = source.unwrap_or(SourceVersion(version.0));
			self.flow_tracker.update_committed_at(
				*flow_id,
				version,
				commit,
				first.unwrap_or(source),
				source,
				output.clone(),
			);
		}

		for flow_id in checkpoint_deletes {
			self.flow_tracker.remove(*flow_id);
		}
	}

	#[instrument(name = "flow::committer::apply_tick", level = "debug", skip_all)]
	fn apply_tick(
		&self,
		commit: &mut DeferredFlowCommit,
		pending: &Pending,
		source: SourceVersion,
		operator: OperatorSlice,
		owned_queues: &BTreeSet<QueueId>,
	) -> Result<(), ValueError> {
		commit.own_queues(owned_queues.iter().copied());
		commit.stamp_source(source);
		push_if_not_empty(commit, operator);
		apply_pending_writes(commit, pending)?;

		Ok(())
	}
}

#[cfg(test)]
mod tests;
