// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod lookup;
mod position;

use std::{
	collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
	mem::take,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicI64, Ordering},
	},
};

use reifydb_core::{actors::flow::FlowActorMessage, interface::commit::CommitEntry};
use reifydb_flow_async::transaction::ViewLayers;
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::catalog::{flow::FlowId, id::object::ViewId, object::ObjectId},
	lifecycle::floor::ConsumerPositions,
};
use reifydb_runtime::{actor::mailbox::ActorRef, context::clock::Clock, sync::rwlock::RwLock};
use reifydb_value::value::duration::Duration;
use rustc_hash::{FxHashMap, FxHashSet};

const COMPLETION_HISTORY: usize = 65_536;
pub(crate) const FLOW_WAKE_COALESCE_NANOS: i64 = 20_000_000;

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
			CommitOutput::PerSource(layers) => Some(Arc::clone(layers)),
			CommitOutput::OneSource
			| CommitOutput::PerSourceUntracked
			| CommitOutput::PerSourceWithoutViewRows => None,
		}
	}

	pub fn of_layers(layers: ViewLayers) -> Self {
		match layers.is_empty() {
			true => CommitOutput::PerSourceWithoutViewRows,
			false => CommitOutput::PerSource(Arc::new(layers)),
		}
	}

	fn of(entry: &CommitEntry) -> Self {
		match entry.layers.len() > 1 {
			true => Self::of_layers(ViewLayers::from_entry(entry)),
			false => CommitOutput::OneSource,
		}
	}

	fn or(self, landed: Self) -> Self {
		match self {
			CommitOutput::OneSource => landed,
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

	pub fn tick_now(&self) {
		let _ = self.actor.send(FlowActorMessage::TickNow);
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

struct Fold {
	first: SourceVersion,
	last: SourceVersion,
}

#[derive(Default)]
struct FlowProgress {
	positions: HashMap<FlowId, CommitVersion>,
	last_commits: HashMap<FlowId, CommitVersion>,
	tick_outputs: HashMap<FlowId, SourceVersion>,
	completions: HashMap<FlowId, VecDeque<Completion>>,
	upstreams: HashMap<FlowId, Arc<FlowUpstreams>>,
	readers: HashMap<FlowId, BTreeSet<FlowId>>,
	wakers: HashMap<FlowId, FlowWaker>,
	source_objects: HashMap<FlowId, Arc<BTreeSet<ObjectId>>>,
	retrying: BTreeSet<FlowId>,
	sources: FlowSources,
	lookup_producers: HashMap<FlowId, BTreeMap<ViewId, FlowId>>,
	units: HashMap<FlowId, FlowId>,
	ticks: HashMap<FlowId, u64>,
	fold_shapes: HashMap<FlowId, FoldShape>,
	folds: HashMap<FlowId, VecDeque<Fold>>,
}

impl FlowProgress {
	fn record_fold(&mut self, flow_id: FlowId, first: SourceVersion, last: SourceVersion) {
		let folds = self.folds.entry(flow_id).or_default();
		folds.push_back(Fold {
			first,
			last,
		});
		if folds.len() > COMPLETION_HISTORY {
			folds.pop_front();
		}
	}

	fn advance_position(&mut self, flow_id: FlowId, version: CommitVersion) -> bool {
		match self.positions.get_mut(&flow_id) {
			Some(current) if version <= *current => false,
			Some(current) => {
				*current = version;
				self.retrying.remove(&flow_id);
				true
			}
			None => {
				self.positions.insert(flow_id, version);
				true
			}
		}
	}

	fn has_unread(&self, flow_id: FlowId, versions: &BTreeMap<ObjectId, CommitVersion>) -> bool {
		if self.retrying.contains(&flow_id) {
			return false;
		}
		let position = self.positions.get(&flow_id).copied().unwrap_or(CommitVersion(0));
		let own_commit = self.last_commits.get(&flow_id).is_some_and(|commit| *commit > position);
		own_commit
			|| self.source_objects.get(&flow_id).is_some_and(|objects| {
				objects.iter().any(|object| versions.get(object).is_some_and(|at| *at > position))
			})
	}

	fn advance_last_commit(&mut self, flow_id: FlowId, version: CommitVersion) {
		let current = self.last_commits.entry(flow_id).or_insert(version);
		if version > *current {
			*current = version;
		}
	}

	fn advance_tick_output(&mut self, flow_id: FlowId, source: SourceVersion) {
		let current = self.tick_outputs.entry(flow_id).or_insert(source);
		*current = source.max(*current);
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

	fn forget_unread_history(&mut self, flow_id: FlowId) {
		if !self.positions.contains_key(&flow_id) && !self.readers.contains_key(&flow_id) {
			self.completions.remove(&flow_id);
		}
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

pub struct FlowLookupVersions {
	tracker: FlowPositionTracker,
	flow_id: FlowId,
}

impl ConsumerPositions for FlowPositionTracker {
	fn position_min(&self) -> Option<CommitVersion> {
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
