// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::take,
	sync::Arc,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	actors::pending::{Pending, PendingWrite},
	common::{CommitVersion, SourceVersion},
	delta::RemoveVisibility,
	interface::{
		catalog::{flow::FlowId, id::QueueId, object::ObjectId, storage::StorageId},
		operator::{FlowCheckpoint, OperatorSlice},
	},
	key::{any::TaggedKey, queue::QueueKey},
	return_internal_error,
};
use reifydb_engine::engine::StandardEngine;
use reifydb_flow_async::transaction::{ViewLayers, substrate::operator_section};
use reifydb_runtime::{
	actor::{
		context::Context,
		system::{ActorConfig, ActorHandle},
		traits::{Actor, Directive},
	},
	context::clock::Instant,
};
use reifydb_store_operator::{store::OperatorStore, types::classify_slice};
use reifydb_transaction::{
	change::{QueueRowInsertion, RowChange},
	commit::{Committed, DeferredFlowCommit},
};
#[cfg(test)]
use reifydb_value::value::identity::IdentityId;
use reifydb_value::{byte_size::ByteSize, error::ValueError, util::hex::display as hex_display};
use tracing::instrument;

use crate::{
	commit::quiescence::FlowMaterialization,
	marker::{InputMarkers, MarkerPlane, WrittenView},
	progress::tracker::{CommitOutput, FlowPositionTracker},
};

pub type CommitterHandle = ActorHandle<CommitterMessage>;

const COMMITTER_BATCH_SIZE: usize = 1024;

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

impl CommitterActor {
	pub fn new(committer: Committer) -> Self {
		Self {
			committer,
			name: "flow-committer",
		}
	}

	pub fn named(mut self, name: &'static str) -> Self {
		self.name = name;
		self
	}

	fn enqueue(
		&self,
		state: &mut CommitterState,
		ctx: &Context<CommitterMessage>,
		source: SourceVersion,
		slice: FlowSlice,
		reply: SliceCommitReply,
	) {
		state.groups.entry(source).or_default().push((slice, reply));
		if state.flush_queued {
			return;
		}
		if ctx.self_ref().send(CommitterMessage::Flush).is_ok() {
			state.flush_queued = true;
		} else {
			self.flush(state);
		}
	}

	fn flush(&self, state: &mut CommitterState) {
		if state.groups.is_empty() {
			return;
		}
		self.flush_groups(take(&mut state.groups));
	}

	#[instrument(name = "flow::committer::flush", level = "debug", skip_all, fields(
		committer = self.name,
		groups = groups.len(),
		slices = groups.values().map(Vec::len).sum::<usize>()
	))]
	fn flush_groups(&self, groups: BTreeMap<SourceVersion, Vec<(FlowSlice, SliceCommitReply)>>) {
		for (_, group) in groups {
			let (slices, replies): (Vec<FlowSlice>, Vec<SliceCommitReply>) = group.into_iter().unzip();
			self.committer.commit_slices(
				self.name,
				Arc::new(slices),
				replies.into_iter().enumerate().collect(),
			);
		}
	}

	#[instrument(name = "flow::committer::submit_tick", level = "debug", skip_all, fields(committer = self.name))]
	fn submit_tick(
		&self,
		flow_id: FlowId,
		members: Vec<FlowId>,
		source: SourceVersion,
		pending: Pending,
		owned_queues: Arc<BTreeSet<QueueId>>,
		reply: TickCommitReply,
	) {
		let (operator, sizes) = match operator_section(&self.committer.operators, &pending, &[], &[]) {
			Ok(section) => section,
			Err(e) => return (reply)(Err(e)),
		};

		let guard = self.committer.operators.begin_commit();
		let result = self.committer.commit_tick(&pending, source, operator.clone(), &owned_queues);
		match result {
			Ok(committed) => {
				self.committer.apply_operator_slice(&operator, &sizes, committed);
				let version = committed.version;
				self.committer.materialization.record_output(version);
				self.committer.flow_tracker.record_commit(flow_id, version);
				for member in &members {
					self.committer.flow_tracker.record_commit(*member, version);
				}
				(reply)(Ok(version));
			}
			Err(e) => (reply)(Err(e)),
		}
		drop(guard);
	}
}

impl Actor for CommitterActor {
	type State = CommitterState;
	type Message = CommitterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		CommitterState {
			groups: BTreeMap::new(),
			flush_queued: false,
		}
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, ctx: &Context<Self::Message>) -> Directive {
		match msg {
			CommitterMessage::Slice {
				slice,
				reply,
			} => match slice.source {
				Some(source) => self.enqueue(state, ctx, source, slice, reply),
				None => {
					self.flush(state);
					self.committer.commit_slices(
						self.name,
						Arc::new(vec![slice]),
						vec![(0, reply)],
					);
				}
			},
			CommitterMessage::Tick {
				flow_id,
				members,
				source,
				pending,
				owned_queues,
				reply,
			} => {
				self.flush(state);
				self.submit_tick(flow_id, members, source, pending, owned_queues, reply)
			}
			CommitterMessage::Flush => {
				state.flush_queued = false;
				self.flush(state);
			}
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().batch_size(COMMITTER_BATCH_SIZE)
	}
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
			layers: Vec::new(),
			owned_queues: Arc::default(),
		}
	}

	fn produced_output(&self) -> bool {
		produced_output(&self.combined, self.emitted)
	}
}

pub(crate) fn produced_output(pending: &Pending, emitted: bool) -> bool {
	!pending.is_empty() || emitted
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
		let mut sized = Vec::with_capacity(members.len());
		for (index, reply) in members {
			let slice = &slices[index];
			match operator_section(
				&self.operators,
				&slice.combined,
				&slice.checkpoints,
				&slice.checkpoint_deletes,
			) {
				Ok((operator, sizes)) => sized.push((index, reply, operator, sizes)),
				Err(e) => (reply)(Err(e)),
			}
		}
		if sized.is_empty() {
			return;
		}
		let sections: Vec<(usize, OperatorSlice)> =
			sized.iter().map(|(index, _, operator, _)| (*index, operator.clone())).collect();

		let guard = self.operators.begin_commit();
		let result = self.commit_group(&slices, sections);
		match result {
			Ok(committed) => {
				for (index, reply, operator, sizes) in sized {
					(reply)(Ok(self.finish_slice(&slices[index], &operator, &sizes, committed)));
				}
				release_slices(slices);
			}
			Err(e) => match <[SizedSlice; 1]>::try_from(sized) {
				Ok([(_, reply, _, _)]) => (reply)(Err(e)),
				Err(sized) => {
					for (index, reply, _, _) in sized {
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
		sizes: &[Option<ByteSize>],
		committed: Committed,
	) -> CommitVersion {
		self.apply_operator_slice(operator, sizes, committed);
		let version = committed.version;
		if let Some(markers) = &self.markers {
			markers.record(version, slice);
		}
		if slice.produced_output() {
			self.materialization.record_output(version);
		}
		let first = slice.layers.first().map(|(first, _)| *first);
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
	fn apply_operator_slice(&self, operator: &OperatorSlice, sizes: &[Option<ByteSize>], committed: Committed) {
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
			&classify_slice(operator, sizes),
			&operator.checkpoints,
			&operator.deletes,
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

type SizedSlice = (usize, SliceCommitReply, OperatorSlice, Vec<Option<ByteSize>>);

fn push_if_not_empty(commit: &mut DeferredFlowCommit, operator: OperatorSlice) {
	if operator.is_empty() {
		return;
	}
	commit.push_operator_slice(operator);
}

#[instrument(name = "flow::committer::release_slices", level = "trace", skip_all)]
fn release_slices(slices: Arc<Vec<FlowSlice>>) {
	drop(slices);
}

#[instrument(name = "flow::committer::apply_pending", level = "debug", skip_all)]
fn apply_pending_writes(commit: &mut DeferredFlowCommit, combined: &Pending) -> Result<(), ValueError> {
	let mut writes: Vec<(TaggedKey, &PendingWrite)> = Vec::with_capacity(combined.len());
	let dropped = dropped_queues(commit, combined)?;
	for (encoded, pw) in combined.rows_ordered() {
		let Some(key) = TaggedKey::decode(encoded) else {
			return_internal_error!(
				"flow pending write carries a key no typed key decodes: {}",
				hex_display(encoded.as_ref())
			)
		};
		if !writes_to_dropped_queue(&key, &dropped) {
			writes.push((key, pw));
		}
	}
	let mut sets: Vec<(TaggedKey, EncodedBytes)> = Vec::new();
	let mut removes: Vec<(TaggedKey, RemoveVisibility)> = Vec::new();
	for (key, pw) in writes {
		match pw {
			PendingWrite::Set(value) => {
				if !removes.is_empty() {
					commit.remove(take(&mut removes))?;
				}
				sets.push((key, value.clone()));
			}
			PendingWrite::Remove {
				announce,
			} => {
				if !sets.is_empty() {
					commit.set(take(&mut sets))?;
				}
				removes.push((key, *announce));
			}
		}
	}
	if !sets.is_empty() {
		commit.set(sets)?;
	}
	if !removes.is_empty() {
		commit.remove(removes)?;
	}
	commit.track_row_change(&queue_row_changes(combined, &dropped));
	Ok(())
}

fn dropped_queues(commit: &mut DeferredFlowCommit, combined: &Pending) -> Result<BTreeSet<QueueId>, ValueError> {
	let queues: BTreeSet<QueueId> = combined.queue_items().iter().map(|item| item.queue).collect();
	if queues.is_empty() {
		return Ok(BTreeSet::new());
	}
	let keys: Vec<TaggedKey> = queues.iter().map(|queue| QueueKey::new(*queue).into()).collect();
	let found = commit.get(&keys)?;
	Ok(queues.into_iter().zip(found).filter(|(_, row)| row.is_none()).map(|(queue, _)| queue).collect())
}

fn writes_to_dropped_queue(key: &TaggedKey, dropped: &BTreeSet<QueueId>) -> bool {
	match key {
		TaggedKey::Row(key) => matches!(key.storage, StorageId::Queue(queue) if dropped.contains(&queue)),
		TaggedKey::Partition(key) => matches!(key.object, ObjectId::Queue(queue) if dropped.contains(&queue)),
		_ => false,
	}
}

fn queue_row_changes(combined: &Pending, dropped: &BTreeSet<QueueId>) -> Vec<RowChange> {
	combined.queue_items()
		.iter()
		.filter(|item| !dropped.contains(&item.queue))
		.map(|item| {
			RowChange::QueueInsert(QueueRowInsertion {
				queue_id: item.queue,
				partition: item.partition,
				key_hash: item.key_hash,
				row_number: item.row_number,
				not_before: None,
				encoded: item.encoded.clone(),
			})
		})
		.collect()
}

#[cfg(test)]
mod tests;
