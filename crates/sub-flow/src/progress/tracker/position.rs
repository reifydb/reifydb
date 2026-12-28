// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	sync::Arc,
};

use reifydb_core::interface::commit::CommitEntry;
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::catalog::{flow::FlowId, id::object::ViewId, object::ObjectId},
};
use reifydb_runtime::sync::rwlock::RwLock;

use crate::progress::tracker::{
	CommitOutput, FlowLookupVersions, FlowPositionTracker, FlowProgress, FlowUpstreams, FlowWaker, FoldShape,
	Landed, lookup::wake,
};

impl FlowPositionTracker {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(RwLock::new(FlowProgress::default())),
		}
	}

	pub fn update(&self, flow_id: FlowId, version: CommitVersion) {
		let readers = {
			let mut progress = self.inner.write();
			if !progress.advance_position(flow_id, version) {
				return;
			}
			progress.record_landed(flow_id, version);
			progress.readers_of(flow_id)
		};
		wake(readers);
	}

	pub fn update_committed(
		&self,
		flow_id: FlowId,
		version: CommitVersion,
		commit: CommitVersion,
		source: SourceVersion,
	) {
		self.update_committed_layers(flow_id, version, commit, source, source);
	}

	pub fn update_committed_layers(
		&self,
		flow_id: FlowId,
		version: CommitVersion,
		commit: CommitVersion,
		first: SourceVersion,
		source: SourceVersion,
	) {
		let output = match first < source {
			true => CommitOutput::PerSourceUntracked,
			false => CommitOutput::OneSource,
		};
		self.update_committed_at(flow_id, version, commit, first, source, output);
	}

	pub fn update_committed_at(
		&self,
		flow_id: FlowId,
		version: CommitVersion,
		commit: CommitVersion,
		first: SourceVersion,
		source: SourceVersion,
		output: CommitOutput,
	) {
		let readers = {
			let mut progress = self.inner.write();
			let output = match output {
				CommitOutput::PerSource(_) if !progress.produces_for_lookup(flow_id) => {
					CommitOutput::PerSourceUntracked
				}
				output => output,
			};
			progress.sources.land(
				flow_id,
				Landed {
					commit,
					first,
					output,
				},
			);
			progress.advance_last_commit(flow_id, commit);
			progress.advance_source(flow_id, source);
			if !progress.advance_position(flow_id, version) {
				return;
			}
			progress.record_landed(flow_id, version);
			progress.readers_of(flow_id)
		};
		wake(readers);
	}

	pub fn record_commit(&self, flow_id: FlowId, commit: CommitVersion) {
		self.inner.write().advance_last_commit(flow_id, commit);
	}

	pub fn record_tick_output(&self, flow_id: FlowId, source: SourceVersion) {
		self.inner.write().advance_tick_output(flow_id, source);
	}

	pub fn last_tick_output(&self, flow_id: FlowId) -> Option<SourceVersion> {
		self.inner.read().tick_outputs.get(&flow_id).copied()
	}

	pub fn track_ticks(&self, flow_id: FlowId) {
		self.inner.write().ticks.entry(flow_id).or_insert(0);
	}

	pub fn record_tick(&self, flow_id: FlowId) {
		*self.inner.write().ticks.entry(flow_id).or_insert(0) += 1;
	}

	pub fn ticks(&self) -> Vec<(FlowId, u64)> {
		self.inner.read().ticks.iter().map(|(flow_id, ticks)| (*flow_id, *ticks)).collect()
	}

	pub fn last_commit(&self, flow_id: FlowId) -> Option<CommitVersion> {
		self.inner.read().last_commits.get(&flow_id).copied()
	}

	pub fn upstream_complete_through(&self, flow_id: FlowId, read_to: CommitVersion) -> Option<CommitVersion> {
		self.inner.read().complete_through(flow_id, read_to)
	}

	pub fn commit_through_source(&self, flow_id: FlowId, source: SourceVersion) -> Option<CommitVersion> {
		self.inner.read().commit_through_source(flow_id, source)
	}

	pub fn commit_through_commit(&self, flow_id: FlowId, commit: CommitVersion) -> Option<CommitVersion> {
		self.inner.read().commit_through_commit(flow_id, commit)
	}

	pub fn source_through_commit(&self, flow_id: FlowId, commit: CommitVersion) -> Option<SourceVersion> {
		self.inner.read().source_through_commit(flow_id, commit)
	}

	pub fn restore_completion(&self, flow_id: FlowId, commit: CommitVersion, source: SourceVersion) {
		let mut progress = self.inner.write();
		progress.advance_source(flow_id, source);
		progress.record_completion(flow_id, commit, CommitVersion(source.0.saturating_sub(1)));
	}

	pub fn is_lookup_producer(&self, flow_id: FlowId) -> bool {
		self.inner.read().produces_for_lookup(flow_id)
	}

	pub fn restore_completion_at(&self, producer: FlowId, entry: &CommitEntry) {
		let output = CommitOutput::of(entry);
		let mut progress = self.inner.write();
		progress.sources.land(
			producer,
			Landed {
				commit: entry.version.commit,
				first: entry.first_source(),
				output,
			},
		);
		progress.advance_source(producer, entry.version.source);
		progress.record_completion(
			producer,
			entry.version.commit,
			CommitVersion(entry.version.source.0.saturating_sub(1)),
		);
	}

	pub fn lookup_producers_of(&self, flow_id: FlowId) -> BTreeMap<ViewId, FlowId> {
		self.inner.read().lookup_producers.get(&flow_id).cloned().unwrap_or_default()
	}

	pub fn set_lookup_producers(&self, flow_id: FlowId, producers: BTreeMap<ViewId, FlowId>) {
		let mut progress = self.inner.write();
		if producers.is_empty() {
			progress.lookup_producers.remove(&flow_id);
		} else {
			progress.lookup_producers.insert(flow_id, producers);
		}
	}

	pub fn lookup_versions(&self, flow_id: FlowId) -> FlowLookupVersions {
		FlowLookupVersions {
			tracker: self.clone(),
			flow_id,
		}
	}

	pub fn set_upstreams(&self, flow_id: FlowId, upstreams: FlowUpstreams) {
		let mut progress = self.inner.write();
		let previous = progress.upstreams.get(&flow_id).cloned().unwrap_or_default();
		progress.unlink_reader(flow_id);
		progress.link_reader(flow_id, upstreams);
		for producer in previous.keys() {
			progress.forget_unread_history(*producer);
		}
	}

	pub fn upstreams(&self, flow_id: FlowId) -> Arc<FlowUpstreams> {
		self.inner.read().upstreams.get(&flow_id).cloned().unwrap_or_default()
	}

	pub fn set_fold_shape(&self, flows: impl IntoIterator<Item = FlowId>, shape: FoldShape) {
		let mut progress = self.inner.write();
		for flow_id in flows {
			progress.fold_shapes.insert(flow_id, shape);
		}
	}

	pub fn fold_shape(&self, flow_id: FlowId) -> FoldShape {
		self.inner.read().fold_shapes.get(&flow_id).copied().unwrap_or(FoldShape::PerSource)
	}

	pub fn record_fold(&self, flows: impl IntoIterator<Item = FlowId>, first: SourceVersion, last: SourceVersion) {
		let mut progress = self.inner.write();
		for flow_id in flows {
			progress.record_fold(flow_id, first, last);
		}
	}

	pub fn folded_from(&self, flow_id: FlowId, last: SourceVersion) -> Option<SourceVersion> {
		let progress = self.inner.read();
		progress.folds.get(&flow_id)?.iter().rev().find(|fold| fold.last == last).map(|fold| fold.first)
	}

	pub fn set_unit(&self, flow_id: FlowId, head: FlowId) {
		self.inner.write().units.insert(flow_id, head);
	}

	pub fn clear_unit(&self, flow_id: FlowId) {
		self.inner.write().units.remove(&flow_id);
	}

	pub fn units(&self) -> Vec<(FlowId, FlowId)> {
		self.inner.read().units.iter().map(|(flow, head)| (*flow, *head)).collect()
	}

	pub fn has_readers(&self, flow_id: FlowId) -> bool {
		self.inner.read().readers.contains_key(&flow_id)
	}

	pub fn set_waker(&self, flow_id: FlowId, waker: FlowWaker) {
		self.inner.write().wakers.insert(flow_id, waker);
	}

	pub fn wake_flows(&self, flow_ids: impl IntoIterator<Item = FlowId>) {
		wake(self.wakers_of(flow_ids));
	}

	pub fn wake_flows_now(&self, flow_ids: impl IntoIterator<Item = FlowId>) {
		for waker in self.wakers_of(flow_ids) {
			waker.wake_now();
		}
	}

	pub fn tick_flows_now(&self, flow_ids: impl IntoIterator<Item = FlowId>) {
		for waker in self.wakers_of(flow_ids) {
			waker.tick_now();
		}
	}

	pub fn set_source_objects(&self, flow_id: FlowId, objects: Arc<BTreeSet<ObjectId>>) {
		self.inner.write().source_objects.insert(flow_id, objects);
	}

	pub fn mark_retrying(&self, flow_id: FlowId) {
		self.inner.write().retrying.insert(flow_id);
	}

	pub fn unread_flows(&self, versions: &BTreeMap<ObjectId, CommitVersion>) -> Vec<FlowId> {
		let progress = self.inner.read();
		let mut flows: Vec<FlowId> = progress
			.source_objects
			.keys()
			.copied()
			.filter(|flow_id| progress.has_unread(*flow_id, versions))
			.collect();
		flows.sort();
		flows
	}

	pub fn registered_flows(&self) -> Vec<FlowId> {
		let mut flows: Vec<FlowId> = self.inner.read().source_objects.keys().copied().collect();
		flows.sort();
		flows
	}

	fn wakers_of(&self, flow_ids: impl IntoIterator<Item = FlowId>) -> Vec<FlowWaker> {
		let progress = self.inner.read();
		flow_ids.into_iter().filter_map(|flow_id| progress.wakers.get(&flow_id).cloned()).collect()
	}

	pub fn remove(&self, flow_id: FlowId) {
		let mut progress = self.inner.write();
		let upstreams = progress.upstreams.get(&flow_id).cloned().unwrap_or_default();
		progress.positions.remove(&flow_id);
		progress.last_commits.remove(&flow_id);
		progress.tick_outputs.remove(&flow_id);
		progress.unlink_reader(flow_id);
		progress.wakers.remove(&flow_id);
		progress.source_objects.remove(&flow_id);
		progress.retrying.remove(&flow_id);
		progress.sources.remove(flow_id);
		progress.lookup_producers.remove(&flow_id);
		progress.units.remove(&flow_id);
		progress.ticks.remove(&flow_id);
		progress.fold_shapes.remove(&flow_id);
		progress.folds.remove(&flow_id);
		progress.forget_unread_history(flow_id);
		for producer in upstreams.keys() {
			progress.forget_unread_history(*producer);
		}
	}

	pub fn all(&self) -> HashMap<FlowId, CommitVersion> {
		self.inner.read().positions.clone()
	}
}
