// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod layer;

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::size_of,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::RowShape,
	view::{Row, RowBase, RowSlot},
};
use reifydb_core::interface::commit::{CommitEntry, CommitLift, CommitObjectLift};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::{catalog::object::ObjectId, change::Change},
	key::any::TaggedKey,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, row_number::RowNumber},
};

use crate::lift::layer::LayerLift;

#[derive(Clone, Copy)]
pub struct RowTarget {
	pub object: ObjectId,
	pub row: RowNumber,
}

struct LiftIndex {
	objects: BTreeMap<ObjectId, CommitObjectLift>,
}

impl LiftIndex {
	fn add(&mut self, index: usize, delta: &Delta) {
		let key = delta.key();
		let Some(target) = tracked_tagged_target(key) else {
			return;
		};
		self.record(index, target, delta);
	}

	fn record(&mut self, index: usize, target: RowTarget, delta: &Delta) {
		let object = self.objects.entry(target.object).or_default();
		if !matches!(
			delta,
			Delta::Remove {
				announce: RemoveAnnounce::Unobserved { .. },
				..
			}
		) {
			object.rows.push((index, target.row));
		}
	}
}

struct EntryLift<'a, 't> {
	entry: &'a CommitEntry,
	catalog: &'a Catalog,
	transaction: &'a mut Transaction<'t>,
}

impl EntryLift<'_, '_> {
	fn lift_once<'o>(&mut self, id: ObjectId, object: &'o CommitObjectLift) -> Result<&'o [Change], ValueError> {
		match object.changes.get() {
			Some(lifted) => Ok(lifted),
			None => self.lift_and_store(id, object),
		}
	}

	fn lift_and_store<'o>(
		&mut self,
		id: ObjectId,
		object: &'o CommitObjectLift,
	) -> Result<&'o [Change], ValueError> {
		let lifted = self.lift_object(id, &object.rows)?;
		let stored = self.store_lifted(object, lifted);
		Ok(stored)
	}

	fn lift_object(&mut self, object: ObjectId, indexed: &[(usize, RowNumber)]) -> Result<Vec<Change>, ValueError> {
		let layers = layer::rows_by_source(self.entry, object, indexed);
		let mut changes = Vec::with_capacity(layers.len());
		for (source, rows) in layers {
			let mut layer = LayerLift {
				object,
				version: ChangeVersion {
					commit: self.entry.version.commit,
					source,
				},
				changed_at: self.entry.at,
				catalog: self.catalog,
				transaction: &mut *self.transaction,
			};
			changes.extend(layer.lift(rows)?);
		}
		Ok(changes)
	}

	fn store_lifted<'o>(&self, object: &'o CommitObjectLift, lifted: Vec<Change>) -> &'o [Change] {
		let bytes = lifted.iter().map(change_bytes).sum();
		if object.changes.set(lifted).is_ok() {
			self.entry.charge(bytes);
		}
		object.changes.get().expect("the lifted changes were stored by this or a racing lift")
	}
}

struct RowLift<'a> {
	shape: &'a RowShape,
	commit: CommitVersion,
}

impl RowLift<'_> {
	fn lift(&self, id: RowNumber, bytes: &EncodedBytes) -> Row {
		let shape = self.shape.clone();
		let bytes = bytes.clone();
		lifted_row(shape, id, bytes, self.commit)
	}
}

pub fn tagged_row_target(key: &TaggedKey) -> Option<RowTarget> {
	let (storage, row) = match key {
		TaggedKey::Row(key) => (key.storage, key.row),
		TaggedKey::SeriesRow(key) => (key.storage, RowNumber(key.sequence)),
		TaggedKey::PartitionedRow(key) => (key.storage, key.row),
		TaggedKey::PartitionedSeriesRow(key) => (key.storage, RowNumber(key.sequence)),
		TaggedKey::SortedViewRow(key) => (key.storage, key.row.0),
		TaggedKey::PartitionedSortedViewRow(key) => (key.storage, key.row.0),
		_ => return None,
	};
	Some(RowTarget {
		object: ObjectId::from(storage),
		row,
	})
}

fn tracked_tagged_target(key: &TaggedKey) -> Option<RowTarget> {
	let target = tagged_row_target(key)?;
	untracked_queue(target)
}

fn untracked_queue(target: RowTarget) -> Option<RowTarget> {
	if matches!(target.object, ObjectId::Queue(_)) {
		return None;
	}
	Some(target)
}

fn entry_lift_index(entry: &CommitEntry) -> &CommitLift {
	entry.lift_with(build_lift_index)
}

fn build_lift_index(entry: &CommitEntry) -> CommitLift {
	let mut lift = LiftIndex {
		objects: BTreeMap::new(),
	};
	for (index, delta) in entry.deltas.iter().enumerate() {
		lift.add(index, delta);
	}
	CommitLift {
		objects: lift.objects,
	}
}

pub fn entry_changed_objects(entry: &CommitEntry) -> &BTreeSet<ObjectId> {
	entry.changed_objects_with(collect_changed_objects)
}

fn collect_changed_objects(entry: &CommitEntry) -> BTreeSet<ObjectId> {
	let index = entry_lift_index(entry);
	indexed_objects(index)
}

fn indexed_objects(index: &CommitLift) -> BTreeSet<ObjectId> {
	index.objects.keys().copied().collect()
}

pub fn entry_lifted_objects(entry: &CommitEntry) -> BTreeSet<ObjectId> {
	let index = entry_lift_index(entry);
	for object in index.objects.values() {
		assert_object_pres(entry, object);
	}
	objects_with_rows(index)
}

fn assert_object_pres(entry: &CommitEntry, object: &CommitObjectLift) {
	for (row, _) in &object.rows {
		assert_entry_pre(entry, &entry.deltas[*row]);
	}
}

fn objects_with_rows(index: &CommitLift) -> BTreeSet<ObjectId> {
	index.objects.iter().filter(|(_, object)| !object.rows.is_empty()).map(|(id, _)| *id).collect()
}

fn assert_entry_pre(entry: &CommitEntry, delta: &Delta) {
	match delta {
		Delta::Set {
			key,
			pre: SetPre::Unknown,
			..
		} => panic!(
			"a set at version {} reached the flow lift with an unresolved pre: {:?}",
			entry.version.commit.0, key
		),
		Delta::Remove {
			key,
			announce: RemoveAnnounce::Silent,
		} => panic!(
			"a remove at version {} reached the flow lift without an announced pre: {:?}",
			entry.version.commit.0, key
		),
		_ => {}
	}
}

pub fn lift_entry_changes(
	entry: &CommitEntry,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	accept: impl Fn(ObjectId) -> bool,
) -> Result<Vec<Change>, ValueError> {
	let index = entry_lift_index(entry);
	let lift = EntryLift {
		entry,
		catalog,
		transaction: txn,
	};
	lift_accepted(lift, index, accept)
}

fn lift_accepted<A>(mut lift: EntryLift<'_, '_>, index: &CommitLift, accept: A) -> Result<Vec<Change>, ValueError>
where
	A: Fn(ObjectId) -> bool,
{
	let mut changes: Vec<Change> = Vec::new();
	for (id, object) in index.objects.iter().filter(|(id, _)| accept(**id)) {
		let lifted = lift.lift_once(*id, object)?;
		changes.extend(lifted.iter().cloned());
	}
	Ok(changes)
}

fn change_bytes(change: &Change) -> u64 {
	let rows: usize = change
		.diffs
		.iter()
		.flat_map(|diff| diff.pre().into_iter().chain(diff.post()))
		.flat_map(|rows| rows.iter())
		.map(Row::overlay_size)
		.sum();
	(size_of::<Change>() + rows) as u64
}

pub fn lifted_rows(shape: &RowShape, ids: &[RowNumber], rows: &[EncodedBytes], commit: CommitVersion) -> Vec<Row> {
	let lift = RowLift {
		shape,
		commit,
	};
	ids.iter().zip(rows).map(|(id, bytes)| lift.lift(*id, bytes)).collect()
}

pub fn lifted_row(shape: RowShape, id: RowNumber, bytes: EncodedBytes, commit: CommitVersion) -> Row {
	let mut row = Row::single(RowBase::new(bytes, shape, id), Default::default());
	row.extend_overlay([Value::Uint64(id.0), Value::Uint64(commit.0)]);
	row
}

pub fn lifted_series_rows(
	shape: &RowShape,
	ids: &[RowNumber],
	tags: &[Option<u8>],
	rows: &[EncodedBytes],
	commit: CommitVersion,
) -> Vec<Row> {
	assert_eq!(tags.len(), rows.len(), "tags/rows length mismatch");
	ids.iter()
		.zip(tags)
		.zip(rows)
		.map(|((id, tag), bytes)| lifted_series_row(shape.clone(), *id, *tag, bytes.clone(), commit))
		.collect()
}

pub fn lifted_series_row(
	shape: RowShape,
	id: RowNumber,
	tag: Option<u8>,
	bytes: EncodedBytes,
	commit: CommitVersion,
) -> Row {
	let mut row = Row::single(RowBase::new(bytes, shape, id), Default::default());
	let key = row.value(RowSlot::Base {
		base: 0,
		index: 0,
	});
	let stamps = [Value::Uint64(id.0), Value::Uint64(commit.0)];
	row.extend_overlay([key].into_iter().chain(tag.map(Value::Uint8)).chain(stamps));
	row
}

pub fn series_tag(key: &TaggedKey) -> Option<u8> {
	match key {
		TaggedKey::SeriesRow(key) => key.variant_tag,
		TaggedKey::PartitionedSeriesRow(key) => key.variant_tag,
		_ => None,
	}
}

#[cfg(test)]
mod tests;
