// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	iter::Peekable,
	ops::Deref,
	sync::Arc,
};

use reifydb_core::interface::commit::CommitEntry;
use reifydb_engine_api::lift::entry_changed_objects;
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::catalog::{flow::FlowId, object::ObjectId},
};
use reifydb_value::reifydb_assertions;
use rustc_hash::FxHashSet;

use crate::commit::slice::accepts;

const READ_CACHE_ENTRIES: usize = 6;

#[derive(Clone)]
pub struct ReadWindow {
	chunk: Arc<[Arc<CommitEntry>]>,
	start: usize,
	end: usize,
}

impl ReadWindow {
	fn slice(&self, start: usize, end: usize) -> Self {
		Self {
			chunk: self.chunk.clone(),
			start: self.start + start,
			end: self.start + end,
		}
	}
}

impl Deref for ReadWindow {
	type Target = [Arc<CommitEntry>];

	fn deref(&self) -> &[Arc<CommitEntry>] {
		&self.chunk[self.start..self.end]
	}
}

impl From<Vec<Arc<CommitEntry>>> for ReadWindow {
	fn from(items: Vec<Arc<CommitEntry>>) -> Self {
		let end = items.len();
		Self {
			chunk: items.into(),
			start: 0,
			end,
		}
	}
}

pub struct StreamRead {
	pub items: ReadWindow,
	pub read_to: CommitVersion,
	pub more: bool,
}

struct CachedRead {
	items: ReadWindow,
	read_to: CommitVersion,
	used: u64,
}

#[derive(Default)]
pub struct ReadCache {
	reads: HashMap<CommitVersion, CachedRead>,
	clock: u64,
}

impl ReadCache {
	pub fn get(&mut self, from: CommitVersion, up_to: CommitVersion) -> Option<StreamRead> {
		self.clock += 1;
		let clock = self.clock;
		let read = self
			.reads
			.iter_mut()
			.filter(|(start, read)| **start <= from && from < read.read_to)
			.max_by_key(|(_, read)| read.read_to)
			.map(|(_, read)| read)?;
		read.used = clock;
		let read_to = read.read_to.min(up_to);
		let start = read.items.partition_point(|entry| entry.version.commit <= from);
		let end = read.items.partition_point(|entry| entry.version.commit <= read_to);
		Some(StreamRead {
			items: read.items.slice(start, end),
			read_to,
			more: read_to < up_to,
		})
	}

	pub fn insert(
		&mut self,
		from: CommitVersion,
		items: Vec<Arc<CommitEntry>>,
		read_to: CommitVersion,
	) -> ReadWindow {
		let items = ReadWindow::from(items);
		if read_to <= from {
			return items;
		}
		self.clock += 1;
		self.reads.insert(
			from,
			CachedRead {
				items: items.clone(),
				read_to,
				used: self.clock,
			},
		);
		while self.reads.len() > READ_CACHE_ENTRIES {
			let Some(oldest) = self.reads.iter().min_by_key(|(_, read)| read.used).map(|(start, _)| *start)
			else {
				break;
			};
			self.reads.remove(&oldest);
		}
		items
	}

	pub fn retain_after(&mut self, cursor: CommitVersion) {
		self.reads.retain(|_, read| read.read_to > cursor);
	}
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReadStream {
	Tables,
	Upstream(FlowId),
}

#[derive(Default)]
pub struct HeldReads {
	reads: HashMap<ReadStream, (CommitVersion, StreamRead)>,
}

impl HeldReads {
	pub fn take(&mut self, stream: ReadStream, from: CommitVersion, up_to: CommitVersion) -> Option<StreamRead> {
		let (held_from, mut read) = self.reads.remove(&stream)?;
		if held_from != from {
			return None;
		}
		read.more = read.read_to < up_to;
		Some(read)
	}

	pub fn hold(&mut self, stream: ReadStream, from: CommitVersion, read: StreamRead) {
		self.reads.insert(stream, (from, read));
	}

	pub fn clear(&mut self) {
		self.reads.clear();
	}
}

pub struct UpstreamRead {
	pub views: FxHashSet<ObjectId>,
	pub position: Option<CommitVersion>,
	pub read: StreamRead,
}

fn touches(entry: &CommitEntry, objects: &FxHashSet<ObjectId>) -> bool {
	entry_changed_objects(entry).iter().any(|object| objects.contains(object))
}

fn reads(entry: &CommitEntry, source_objects: &BTreeSet<ObjectId>) -> bool {
	entry_changed_objects(entry).iter().any(|object| accepts(*object, source_objects))
}

impl UpstreamRead {
	fn view_items(&self) -> impl DoubleEndedIterator<Item = &Arc<CommitEntry>> {
		self.read.items.iter().filter(move |entry| touches(entry, &self.views))
	}

	fn complete_through(&self, cursor: CommitVersion) -> CommitVersion {
		let mut through = cursor;
		if let Some(position) = self.position {
			through = through.max(position);
		}
		if let Some(last) = self.view_items().next_back() {
			through = through.max(CommitVersion(last.first_source().0.saturating_sub(1)));
		}
		through
	}

	pub fn needs_extension(&self, cursor: CommitVersion) -> bool {
		if !self.read.more {
			return false;
		}
		let mut stamps =
			self.view_items().map(|entry| entry.version.source.0).filter(|source| *source > cursor.0);
		match stamps.next() {
			Some(first) => stamps.all(|source| source == first),
			None => false,
		}
	}

	pub fn cursor_after(&self, advance_to: CommitVersion) -> CommitVersion {
		self.view_items()
			.find(|entry| entry.version.source.0 > advance_to.0)
			.map(|entry| CommitVersion(entry.version.commit.0 - 1))
			.unwrap_or(self.read.read_to)
	}
}

pub struct UpstreamReads {
	pub reads: HashMap<FlowId, UpstreamRead>,
}

impl UpstreamReads {
	pub fn cursors_after(&self, advance_to: CommitVersion) -> HashMap<FlowId, CommitVersion> {
		self.reads.iter().map(|(producer, read)| (*producer, read.cursor_after(advance_to))).collect()
	}
}

pub struct Merged {
	pub items: Vec<Arc<CommitEntry>>,
	pub target: CommitVersion,
	pub more: bool,
}

pub struct StepScope<'a> {
	pub source_objects: &'a BTreeSet<ObjectId>,
}

type Rows<'a> = Peekable<Box<dyn Iterator<Item = (bool, &'a Arc<CommitEntry>)> + 'a>>;

pub fn merge(
	cursor: CommitVersion,
	tables: &StreamRead,
	upstreams: &HashMap<FlowId, UpstreamRead>,
	scope: &StepScope,
) -> Merged {
	let gated: FxHashSet<ObjectId> =
		upstreams.values().flat_map(|upstream| upstream.views.iter().copied()).collect();
	let target = upstreams
		.values()
		.map(|upstream| upstream.complete_through(cursor))
		.fold(tables.read_to, CommitVersion::min);
	let after = SourceVersion(cursor.0);
	let through = SourceVersion(target.0);
	let view_rows: Vec<Vec<Arc<CommitEntry>>> = upstreams
		.values()
		.map(|upstream| {
			upstream.view_items().filter_map(|entry| entry.layers_between(after, through)).collect()
		})
		.collect();
	let streams = || {
		let table_rows = tables
			.items
			.iter()
			.take_while(|entry| entry.version.commit <= target)
			.filter(|entry| {
				entry.version.commit > cursor
					&& !touches(entry, &gated) && reads(entry, scope.source_objects)
			})
			.map(|entry| (true, entry));
		let mut streams: Vec<Rows> = vec![(Box::new(table_rows) as Box<dyn Iterator<Item = _>>).peekable()];
		for rows in &view_rows {
			streams.push((Box::new(rows.iter().map(|entry| (false, entry)))
				as Box<dyn Iterator<Item = _>>)
				.peekable());
		}
		streams
	};

	reifydb_assertions! {
		for rows in streams() {
			let sources: Vec<_> = rows.map(|(_, entry)| entry.version.source).collect();
			assert!(
				sources.is_sorted(),
				"source versions went down within one stream {sources:?}; a per-source step would stop \
				 before the lower source and never handle it"
			);
		}
	}

	let mut ordered: Vec<(bool, CommitVersion, Arc<CommitEntry>)> = Vec::new();
	for rows in streams() {
		for (table, entry) in rows {
			ordered.push((table, entry.version.commit, entry.clone()));
		}
	}
	ordered.sort_by_key(|(table, version, entry)| (entry.version.source, *table, *version));
	ordered.dedup_by_key(|(_, version, _)| *version);

	Merged {
		items: ordered.into_iter().map(|(_, _, entry)| entry).collect(),
		target,
		more: tables.more || upstreams.values().any(|upstream| upstream.read.more),
	}
}

#[cfg(test)]
mod tests;
