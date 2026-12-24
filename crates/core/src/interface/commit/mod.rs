// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::size_of,
	ops::Range,
	sync::{Arc, OnceLock, Weak},
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::{catalog::object::ObjectId, change::Change},
	key::{any::TaggedKey, tag::KeyTag},
};
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};
use reifydb_wal::lsn::Lsn;

use crate::{
	commit::queue::{CommitQueue, QueueShared},
	wal::CommitLayer,
};

pub fn flow_relevant(delta: &Delta) -> bool {
	!is_commit_excluded(delta.key().kind())
		&& !matches!(
			delta,
			Delta::Remove {
				announce: RemoveAnnounce::Silent,
				..
			}
		)
}

pub fn is_commit_excluded(kind: KeyTag) -> bool {
	matches!(
		kind,
		KeyTag::OperatorState
			| KeyTag::SystemSequence
			| KeyTag::RowSequence | KeyTag::ColumnSequence
			| KeyTag::SystemVersion
			| KeyTag::FlowVersion | KeyTag::RingBufferMetadata
			| KeyTag::Index | KeyTag::ConfigStorage
			| KeyTag::Token | KeyTag::VersionEpoch
			| KeyTag::QueuePartition
			| KeyTag::QueueItemState
			| KeyTag::QueueDue | KeyTag::QueueKeyActive
	)
}

#[derive(Debug)]
pub struct CommitEntry {
	pub version: ChangeVersion,
	pub lsn: Lsn,
	pub at: DateTime,
	pub deltas: Vec<Delta>,
	pub layers: Vec<(SourceVersion, Range<usize>)>,
	changed_objects: OnceLock<BTreeSet<ObjectId>>,
	lift: OnceLock<CommitLift>,
	queue: OnceLock<Weak<QueueShared>>,
}

#[derive(Debug, Default)]
pub struct CommitLift {
	pub objects: BTreeMap<ObjectId, CommitObjectLift>,
}

#[derive(Debug, Default)]
pub struct CommitObjectLift {
	pub rows: Vec<(usize, RowNumber)>,
	pub changes: OnceLock<Vec<Change>>,
}

impl CommitEntry {
	pub fn build(
		version: ChangeVersion,
		lsn: Lsn,
		at: DateTime,
		deltas: Vec<Delta>,
		layers: Vec<CommitLayer>,
	) -> Self {
		let (deltas, layers) = layered_feed(deltas, layers);
		Self {
			version,
			lsn,
			at,
			deltas,
			layers,
			changed_objects: OnceLock::new(),
			lift: OnceLock::new(),
			queue: OnceLock::new(),
		}
	}

	pub(crate) fn attach(&self, queue: Weak<QueueShared>) {
		let _ = self.queue.set(queue);
	}

	pub fn charge(&self, bytes: u64) {
		let Some(shared) = self.queue.get().and_then(Weak::upgrade) else {
			return;
		};
		CommitQueue::from_shared(shared).charge(self.version.commit, self as *const Self, bytes);
	}

	pub fn changed_objects_with(&self, compute: impl FnOnce(&Self) -> BTreeSet<ObjectId>) -> &BTreeSet<ObjectId> {
		self.changed_objects.get_or_init(|| compute(self))
	}

	pub fn lift_with(&self, build: impl FnOnce(&Self) -> CommitLift) -> &CommitLift {
		self.lift.get_or_init(|| build(self))
	}

	pub fn first_source(&self) -> SourceVersion {
		self.layers.first().map_or(self.version.source, |(source, _)| *source)
	}

	pub fn layers_between(self: &Arc<Self>, after: SourceVersion, through: SourceVersion) -> Option<Arc<Self>> {
		if self.layers.is_empty() {
			return (after < self.version.source && self.version.source <= through)
				.then(|| Arc::clone(self));
		}
		let kept: Vec<&(SourceVersion, Range<usize>)> =
			self.layers.iter().filter(|(source, _)| after < *source && *source <= through).collect();
		let last = kept.last()?.0;
		if kept.len() == self.layers.len() {
			return Some(Arc::clone(self));
		}
		let mut deltas = Vec::new();
		let mut layers = Vec::with_capacity(kept.len());
		for (source, range) in kept {
			let start = deltas.len();
			deltas.extend(self.deltas[range.clone()].iter().cloned());
			layers.push((*source, start..deltas.len()));
		}
		Some(Arc::new(Self {
			version: ChangeVersion {
				commit: self.version.commit,
				source: last,
			},
			lsn: self.lsn,
			at: self.at,
			deltas,
			layers,
			changed_objects: OnceLock::new(),
			lift: OnceLock::new(),
			queue: OnceLock::new(),
		}))
	}

	pub fn source_at(&self, index: usize) -> SourceVersion {
		let layer = self.layers.partition_point(|(_, range)| range.end <= index);
		self.layers.get(layer).map_or(self.version.source, |(source, _)| *source)
	}

	pub fn bytes(&self) -> u64 {
		let deltas: usize = self
			.deltas
			.iter()
			.map(|delta| {
				size_of::<Delta>()
					+ delta.bytes().map_or(0, |bytes| bytes.len())
					+ delta_pre(delta).map_or(0, |pre| pre.len())
			})
			.sum();
		(size_of::<Self>() + deltas) as u64
	}
}

fn layered_feed(deltas: Vec<Delta>, layers: Vec<CommitLayer>) -> (Vec<Delta>, Vec<(SourceVersion, Range<usize>)>) {
	let deltas = deltas.into_iter().filter(flow_relevant);
	if layers.is_empty() {
		return (deltas.collect(), Vec::new());
	}
	let covered: BTreeSet<TaggedKey> =
		layers.iter().flat_map(|layer| layer.deltas.iter().map(|delta| delta.key().clone())).collect();
	let leftover: Vec<Delta> = deltas.filter(|delta| !covered.contains(delta.key())).collect();
	let last = layers.len() - 1;
	let mut feed = Vec::new();
	let mut ranges = Vec::with_capacity(layers.len());
	for (index, layer) in layers.into_iter().enumerate() {
		let start = feed.len();
		feed.extend(layer.deltas.into_iter().filter(flow_relevant));
		if index == last {
			feed.extend(leftover.iter().cloned());
		}
		ranges.push((layer.source, start..feed.len()));
	}
	(feed, ranges)
}

fn delta_pre(delta: &Delta) -> Option<&EncodedBytes> {
	match delta {
		Delta::Set {
			pre: SetPre::Present(pre),
			..
		} => Some(pre),
		Delta::Set {
			..
		} => None,
		Delta::Remove {
			announce,
			..
		} => announce.pre(),
	}
}

#[derive(Debug, Clone)]
pub struct Loaded {
	pub entries: Vec<Arc<CommitEntry>>,
	pub advance_to: CommitVersion,
	pub more: bool,
}

pub trait CommitLog: Send + Sync + 'static {
	fn read(
		&self,
		after: (CommitVersion, Lsn),
		up_to: CommitVersion,
		budget: ByteSize,
	) -> Result<Loaded, ValueError>;
}

pub trait CommitFloor: Send + Sync + 'static {
	fn position(&self) -> Option<Lsn>;

	fn advance(&self, lsn: Lsn);
}

#[derive(Clone)]
pub struct FlowWal {
	pub log: Arc<dyn CommitLog>,
	pub floor: Arc<dyn CommitFloor>,
}

#[cfg(test)]
mod tests;
