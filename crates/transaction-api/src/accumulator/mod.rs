// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem,
};

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin, Diff},
		consolidate::consolidate_diffs,
	},
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

#[derive(Debug, Default)]
pub(crate) enum FlowDiffNeed {
	#[default]
	Unloaded,
	Objects(BTreeSet<ObjectId>),
	All,
}

#[derive(Debug, Default)]
pub struct ChangeAccumulator {
	entries: Vec<(ObjectId, Diff)>,
	cursor: usize,
	touched: Vec<ObjectId>,
	need: FlowDiffNeed,
}

impl ChangeAccumulator {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn track(&mut self, object: ObjectId, diff: Diff) {
		self.touch(object);
		self.entries.push((object, diff));
	}

	pub fn touch(&mut self, object: ObjectId) {
		if self.touched.last() != Some(&object) {
			self.touched.push(object);
		}
	}

	pub fn wants(&self, object: ObjectId) -> bool {
		match &self.need {
			FlowDiffNeed::Objects(objects) => objects.contains(&object),
			FlowDiffNeed::Unloaded | FlowDiffNeed::All => true,
		}
	}

	pub fn need_loaded(&self) -> bool {
		!matches!(self.need, FlowDiffNeed::Unloaded)
	}

	pub fn set_needed_objects(&mut self, objects: BTreeSet<ObjectId>) {
		self.need = FlowDiffNeed::Objects(objects);
	}

	pub fn invalidate_need(&mut self) {
		if matches!(self.need, FlowDiffNeed::Objects(_)) {
			self.need = FlowDiffNeed::Unloaded;
		}
	}

	pub(crate) fn replace_need(&mut self, need: FlowDiffNeed) -> FlowDiffNeed {
		mem::replace(&mut self.need, need)
	}

	pub fn touched_len(&self) -> usize {
		self.touched.len()
	}

	pub fn truncate_touched(&mut self, len: usize) {
		self.touched.truncate(len);
	}

	pub fn has_touched(&self) -> bool {
		!self.touched.is_empty()
	}

	pub fn len(&self) -> usize {
		self.entries.len()
	}

	pub fn cursor(&self) -> usize {
		self.cursor
	}

	pub fn set_cursor(&mut self, at: usize) {
		assert!(
			at <= self.entries.len(),
			"accumulator cursor {} past accumulator length {}",
			at,
			self.entries.len()
		);
		self.cursor = at;
	}

	pub fn truncate(&mut self, len: usize) {
		self.entries.truncate(len);
		self.cursor = self.cursor.min(self.entries.len());
	}

	pub fn clear(&mut self) {
		self.entries.clear();
		self.cursor = 0;
		self.touched.clear();
		self.need = FlowDiffNeed::Unloaded;
	}

	pub fn take_changes_from(
		&mut self,
		offset: usize,
		version: CommitVersion,
		changed_at: DateTime,
		layouts: &BTreeMap<ObjectId, RowLayout>,
	) -> Result<Vec<Change>, ValueError> {
		if offset >= self.entries.len() {
			return Ok(Vec::new());
		}
		let tail = self.entries.split_off(offset);
		self.cursor = self.cursor.min(self.entries.len());
		build_changes(tail, version, changed_at, layouts)
	}

	pub fn entries_from(&self, offset: usize) -> &[(ObjectId, Diff)] {
		if offset >= self.entries.len() {
			&[]
		} else {
			&self.entries[offset..]
		}
	}

	pub fn pending_objects(&self) -> Vec<ObjectId> {
		let mut seen = BTreeSet::new();
		self.touched.iter().copied().filter(|object| seen.insert(*object)).collect()
	}
}

fn build_changes(
	entries: Vec<(ObjectId, Diff)>,
	version: CommitVersion,
	changed_at: DateTime,
	layouts: &BTreeMap<ObjectId, RowLayout>,
) -> Result<Vec<Change>, ValueError> {
	let mut grouped: BTreeMap<ObjectId, Vec<Diff>> = BTreeMap::new();
	for (id, diff) in entries {
		grouped.entry(id).or_default().push(diff);
	}

	let mut result: Vec<Change> = Vec::with_capacity(grouped.len());
	for (id, diffs) in grouped {
		let coalesced = consolidate_diffs(diffs, &|_| layouts.get(&id))?;
		if coalesced.is_empty() {
			continue;
		}
		result.push(Change {
			origin: ChangeOrigin::Object(id),
			diffs: coalesced.into(),
			version: ChangeVersion::from(version),
			changed_at,
		});
	}
	Ok(result)
}

#[cfg(test)]
mod tests;
