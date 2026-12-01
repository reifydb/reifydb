// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet, VecDeque},
	mem::take,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicI64, Ordering},
	},
};

use reifydb_core::{
	actors::flow::FlowActorMessage,
	common::{CommitVersion, SourceVersion},
	interface::{
		catalog::{flow::FlowId, id::ViewId, object::ObjectId},
		commit::CommitEntry,
	},
	lifecycle::floor::ConsumerPositions,
};
use reifydb_flow_async::transaction::{LookupAt, LookupVersions, ViewLayers};
use reifydb_runtime::{actor::mailbox::ActorRef, context::clock::Clock, sync::rwlock::RwLock};
use reifydb_value::value::duration::Duration;
use rustc_hash::{FxHashMap, FxHashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldShape {
	PerSource,
	Collapsed,
}

#[derive(Clone)]
pub struct ObjectVersionTracker {
	inner: Arc<ObjectVersionTrackerInner>,
}

#[derive(Default)]
struct ObjectVersionTrackerInner {
	versions: RwLock<BTreeMap<ObjectId, CommitVersion>>,
}

impl ObjectVersionTracker {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(ObjectVersionTrackerInner::default()),
		}
	}

	pub fn update(&self, object_id: ObjectId, version: CommitVersion) {
		let mut versions = self.inner.versions.write();
		versions.entry(object_id)
			.and_modify(|v| {
				if version.0 > v.0 {
					*v = version;
				}
			})
			.or_insert(version);
	}

	pub fn all(&self) -> BTreeMap<ObjectId, CommitVersion> {
		let versions = self.inner.versions.read();
		versions.clone()
	}
}

impl Default for ObjectVersionTracker {
	fn default() -> Self {
		Self::new()
	}
}

pub type FlowUpstreams = FxHashMap<FlowId, FxHashSet<ObjectId>>;

#[derive(Clone, Debug)]
struct Completion {
	commit: CommitVersion,
	position: CommitVersion,
	first_source: SourceVersion,
	source: SourceVersion,
	output: CommitOutput,
}

const COMPLETION_HISTORY: usize = 65_536;

#[derive(Clone, Debug, Default)]
pub enum CommitOutput {
	#[default]
	OneSource,
	PerSource(Arc<ViewLayers>),
	PerSourceUntracked,
	PerSourceWithoutViewRows,
}

impl CommitOutput {
	fn reads_inside(&self) -> bool {
		matches!(self, Self::PerSource(_) | Self::PerSourceUntracked)
	}

	fn view_layers(&self) -> Option<Arc<ViewLayers>> {
		match self {
			Self::PerSource(layers) => Some(Arc::clone(layers)),
			Self::OneSource | Self::PerSourceUntracked | Self::PerSourceWithoutViewRows => None,
		}
	}

	pub fn of_layers(layers: ViewLayers) -> Self {
		match layers.is_empty() {
			true => Self::PerSourceWithoutViewRows,
			false => Self::PerSource(Arc::new(layers)),
		}
	}

	fn of(entry: &CommitEntry) -> Self {
		match entry.layers.len() > 1 {
			true => Self::of_layers(ViewLayers::from_entry(entry)),
			false => Self::OneSource,
		}
	}

	fn or(self, landed: Self) -> Self {
		match self {
			Self::OneSource => landed,
			kept => kept,
		}
	}
}

#[derive(Clone)]
struct Landed {
	commit: CommitVersion,
	first: SourceVersion,
	output: CommitOutput,
}

#[derive(Default)]
struct FlowSource {
	source: Option<SourceVersion>,
	landed: Option<Landed>,
}

#[derive(Default)]
struct FlowSources {
	by_flow: HashMap<FlowId, FlowSource>,
}

impl FlowSources {
	fn advance(&mut self, flow_id: FlowId, source: SourceVersion) {
		let current = &mut self.by_flow.entry(flow_id).or_default().source;
		*current = Some(current.map_or(source, |current| current.max(source)));
	}

	fn land(&mut self, flow_id: FlowId, landed: Landed) {
		self.by_flow.entry(flow_id).or_default().landed = Some(landed);
	}

	fn source(&self, flow_id: FlowId) -> Option<SourceVersion> {
		self.by_flow.get(&flow_id).and_then(|flow| flow.source)
	}

	fn landed(&self, flow_id: FlowId, commit: CommitVersion) -> Option<Landed> {
		self.by_flow.get(&flow_id).and_then(|flow| flow.landed.clone()).filter(|landed| landed.commit == commit)
	}

	fn remove(&mut self, flow_id: FlowId) {
		self.by_flow.remove(&flow_id);
	}
}

pub(crate) const FLOW_WAKE_COALESCE_NANOS: i64 = 20_000_000;

#[derive(Clone)]
pub struct FlowWaker {
	actor: ActorRef<FlowActorMessage>,
	pending: Arc<AtomicBool>,
	clock: Clock,
	next_wake_nanos: Arc<AtomicI64>,
	coalesce_nanos: i64,
}

impl FlowWaker {
	pub fn new(actor: ActorRef<FlowActorMessage>, pending: Arc<AtomicBool>, clock: Clock) -> Self {
		Self {
			actor,
			pending,
			clock,
			next_wake_nanos: Arc::new(AtomicI64::new(0)),
			coalesce_nanos: FLOW_WAKE_COALESCE_NANOS,
		}
	}

	pub fn with_coalesce(mut self, coalesce: Duration) -> Self {
		self.coalesce_nanos =
			coalesce.as_nanos().expect("a flow wake coalesce window must be a plain nanosecond duration");
		self
	}

	pub fn wake(&self) {
		let now = self.clock.now().to_nanos();
		let next = self.next_wake_nanos.load(Ordering::Relaxed);
		if now < next {
			let was = self.pending.swap(true, Ordering::SeqCst);
			if !was {
				let _ = self.actor.send_deferred(FlowActorMessage::Wake);
			}
			return;
		}
		let deadline = now.saturating_add(self.coalesce_nanos);
		if self.next_wake_nanos.compare_exchange(next, deadline, Ordering::SeqCst, Ordering::Relaxed).is_err() {
			return;
		}
		self.send();
	}

	pub fn wake_now(&self) {
		let deadline = self.clock.now().to_nanos().saturating_add(self.coalesce_nanos);
		self.next_wake_nanos.store(deadline, Ordering::SeqCst);
		self.send();
	}

	fn send(&self) {
		if self.pending.swap(true, Ordering::SeqCst) {
			return;
		}
		let _ = self.actor.send_deferred(FlowActorMessage::Wake);
	}
}

#[derive(Clone)]
pub struct FlowPositionTracker {
	inner: Arc<RwLock<FlowProgress>>,
}

#[derive(Default)]
struct FlowProgress {
	positions: HashMap<FlowId, CommitVersion>,
	last_commits: HashMap<FlowId, CommitVersion>,
	completions: HashMap<FlowId, VecDeque<Completion>>,
	upstreams: HashMap<FlowId, Arc<FlowUpstreams>>,
	readers: HashMap<FlowId, HashSet<FlowId>>,
	wakers: HashMap<FlowId, FlowWaker>,
	source_counts: HashMap<FlowId, usize>,
	sources: FlowSources,
	lookup_producers: HashMap<FlowId, BTreeMap<ViewId, FlowId>>,
	units: HashMap<FlowId, FlowId>,
	ticks: HashMap<FlowId, u64>,
	fold_shapes: HashMap<FlowId, FoldShape>,
}

impl FlowProgress {
	fn advance_position(&mut self, flow_id: FlowId, version: CommitVersion) -> bool {
		match self.positions.get_mut(&flow_id) {
			Some(current) if version <= *current => false,
			Some(current) => {
				*current = version;
				true
			}
			None => {
				self.positions.insert(flow_id, version);
				true
			}
		}
	}

	fn advance_last_commit(&mut self, flow_id: FlowId, version: CommitVersion) {
		let current = self.last_commits.entry(flow_id).or_insert(version);
		if version > *current {
			*current = version;
		}
	}

	fn advance_source(&mut self, flow_id: FlowId, source: SourceVersion) {
		self.sources.advance(flow_id, source);
	}

	fn record_landed(&mut self, flow_id: FlowId, position: CommitVersion) {
		let landed = self.last_commits.get(&flow_id).copied().unwrap_or(CommitVersion(0));
		self.record_completion(flow_id, landed, position);
		self.prune_completions(flow_id);
	}

	fn lowest_reader_position(&self, flow_id: FlowId) -> Option<CommitVersion> {
		let readers = self.readers.get(&flow_id)?;
		readers.iter().map(|reader| self.positions.get(reader).copied().unwrap_or(CommitVersion(0))).min()
	}

	fn prune_completions(&mut self, flow_id: FlowId) {
		let Some(lowest) = self.lowest_reader_position(flow_id) else {
			return;
		};
		let Some(history) = self.completions.get_mut(&flow_id) else {
			return;
		};
		let above = history.partition_point(|entry| entry.commit <= lowest);
		history.drain(..above.saturating_sub(1));
	}

	fn record_completion(&mut self, flow_id: FlowId, commit: CommitVersion, position: CommitVersion) {
		let source = self.sources.source(flow_id).unwrap_or(SourceVersion(position.0));
		let landed = self.sources.landed(flow_id, commit);
		let history = self.completions.entry(flow_id).or_default();
		let source = history.back().map_or(source, |last| last.source.max(source));
		let first_source = landed.as_ref().map_or(source, |landed| landed.first).min(source);
		let first_source = history.back().map_or(first_source, |last| last.first_source.max(first_source));
		let output = landed.map_or(CommitOutput::OneSource, |landed| landed.output);
		match history.back_mut() {
			Some(last) if commit < last.commit => return,
			Some(last) if commit == last.commit => {
				last.position = last.position.max(position);
				last.output = take(&mut last.output).or(output);
				return;
			}
			_ => {}
		}
		history.push_back(Completion {
			commit,
			position,
			first_source,
			source,
			output,
		});
		if history.len() > COMPLETION_HISTORY {
			history.pop_front();
		}
	}

	fn complete_through(&self, flow_id: FlowId, read_to: CommitVersion) -> Option<CommitVersion> {
		let history = self.completions.get(&flow_id)?;
		let above = history.partition_point(|entry| entry.commit <= read_to);
		history.get(above.checked_sub(1)?).map(|entry| entry.position)
	}

	fn commit_through_source(&self, flow_id: FlowId, source: SourceVersion) -> Option<CommitVersion> {
		self.completion_through_source(flow_id, source).map(|entry| entry.commit)
	}

	fn completion_through_source(&self, flow_id: FlowId, source: SourceVersion) -> Option<Completion> {
		let history = self.completions.get(&flow_id)?;
		let above = history.partition_point(|entry| entry.first_source <= source);
		history.get(above.checked_sub(1)?).cloned()
	}

	fn completion_layers(&self, flow_id: FlowId, commit: CommitVersion) -> Option<Arc<ViewLayers>> {
		let history = self.completions.get(&flow_id)?;
		let at = history.partition_point(|entry| entry.commit < commit);
		history.get(at).filter(|entry| entry.commit == commit).and_then(|entry| entry.output.view_layers())
	}

	fn produces_for_lookup(&self, flow_id: FlowId) -> bool {
		self.lookup_producers.values().any(|views| views.values().any(|producer| *producer == flow_id))
	}

	fn commit_through_commit(&self, flow_id: FlowId, commit: CommitVersion) -> Option<CommitVersion> {
		let history = self.completions.get(&flow_id)?;
		let above = history.partition_point(|entry| entry.commit <= commit);
		history.get(above.checked_sub(1)?).map(|entry| entry.commit)
	}

	fn source_through_commit(&self, flow_id: FlowId, commit: CommitVersion) -> Option<SourceVersion> {
		let history = self.completions.get(&flow_id)?;
		let above = history.partition_point(|entry| entry.commit <= commit);
		history.get(above.checked_sub(1)?).map(|entry| entry.source)
	}

	fn readers_of(&self, producer: FlowId) -> Vec<FlowWaker> {
		let Some(readers) = self.readers.get(&producer) else {
			return Vec::new();
		};
		readers.iter().filter_map(|reader| self.wakers.get(reader).cloned()).collect()
	}

	fn link_reader(&mut self, reader: FlowId, upstreams: FlowUpstreams) {
		for producer in upstreams.keys() {
			self.readers.entry(*producer).or_default().insert(reader);
		}
		self.upstreams.insert(reader, Arc::new(upstreams));
	}

	fn unlink_reader(&mut self, reader: FlowId) {
		let Some(previous) = self.upstreams.remove(&reader) else {
			return;
		};
		for producer in previous.keys() {
			if let Some(readers) = self.readers.get_mut(producer) {
				readers.remove(&reader);
				if readers.is_empty() {
					self.readers.remove(producer);
				}
			}
		}
	}
}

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
		progress.unlink_reader(flow_id);
		progress.link_reader(flow_id, upstreams);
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

	pub fn set_source_count(&self, flow_id: FlowId, count: usize) {
		self.inner.write().source_counts.insert(flow_id, count);
	}

	pub fn registered_flows(&self) -> Vec<FlowId> {
		let mut flows: Vec<FlowId> = self.inner.read().source_counts.keys().copied().collect();
		flows.sort();
		flows
	}

	fn wakers_of(&self, flow_ids: impl IntoIterator<Item = FlowId>) -> Vec<FlowWaker> {
		let progress = self.inner.read();
		flow_ids.into_iter().filter_map(|flow_id| progress.wakers.get(&flow_id).cloned()).collect()
	}

	pub fn remove(&self, flow_id: FlowId) {
		let mut progress = self.inner.write();
		progress.positions.remove(&flow_id);
		progress.last_commits.remove(&flow_id);
		progress.unlink_reader(flow_id);
		progress.wakers.remove(&flow_id);
		progress.source_counts.remove(&flow_id);
		progress.sources.remove(flow_id);
		progress.lookup_producers.remove(&flow_id);
		progress.units.remove(&flow_id);
		progress.ticks.remove(&flow_id);
		progress.fold_shapes.remove(&flow_id);
	}

	pub fn all(&self) -> HashMap<FlowId, CommitVersion> {
		self.inner.read().positions.clone()
	}
}

pub struct FlowLookupVersions {
	tracker: FlowPositionTracker,
	flow_id: FlowId,
}

impl LookupVersions for FlowLookupVersions {
	fn view_version(&self, view: ViewId, source: SourceVersion) -> Option<CommitVersion> {
		let producer = *self.tracker.inner.read().lookup_producers.get(&self.flow_id)?.get(&view)?;
		self.tracker.commit_through_source(producer, source)
	}

	fn view_commit_through(&self, view: ViewId, commit: CommitVersion) -> Option<CommitVersion> {
		let producer = *self.tracker.inner.read().lookup_producers.get(&self.flow_id)?.get(&view)?;
		self.tracker.commit_through_commit(producer, commit)
	}

	fn view_read(&self, view: ViewId, source: SourceVersion) -> Option<LookupAt> {
		let progress = self.tracker.inner.read();
		let producer = *progress.lookup_producers.get(&self.flow_id)?.get(&view)?;
		let entry = progress.completion_through_source(producer, source)?;
		if entry.output.reads_inside() && entry.first_source < entry.source && source < entry.source {
			return Some(LookupAt::Layered {
				view,
				base: CommitVersion(entry.commit.0 - 1),
				commit: entry.commit,
				through: source,
			});
		}
		Some(LookupAt::Commit(entry.commit))
	}

	fn view_layers(&self, view: ViewId, commit: CommitVersion) -> Option<Arc<ViewLayers>> {
		let progress = self.tracker.inner.read();
		let producer = *progress.lookup_producers.get(&self.flow_id)?.get(&view)?;
		progress.completion_layers(producer, commit)
	}
}

fn wake(readers: Vec<FlowWaker>) {
	for reader in readers {
		reader.wake();
	}
}

impl ConsumerPositions for FlowPositionTracker {
	fn min_position(&self) -> Option<CommitVersion> {
		self.inner.read().positions.values().copied().min()
	}
}

impl Default for FlowPositionTracker {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
mod tests;
