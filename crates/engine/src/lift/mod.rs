// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::size_of,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::{EncodedBytes, read_fingerprint},
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	view::{Row, RowBase, RowSlot},
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin, Diff, Diffs},
		commit::{CommitEntry, CommitLift, CommitObjectLift},
	},
	internal_error,
	key::any::TaggedKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, row_number::RowNumber},
};
use smallvec::smallvec;

#[derive(Clone, Copy)]
pub struct RowTarget {
	pub object: ObjectId,
	pub row: RowNumber,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum LiftedKind {
	Remove,
	Update,
	Insert,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct BucketKey {
	kind: LiftedKind,
	post_shape: RowShapeFingerprint,
	pre_shape: RowShapeFingerprint,
}

struct LiftedRow {
	target: RowTarget,
	pre: Option<EncodedBytes>,
	post: Option<EncodedBytes>,
}

#[derive(Default)]
struct Bucket {
	ids: Vec<RowNumber>,
	pre: Vec<EncodedBytes>,
	post: Vec<EncodedBytes>,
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
	untracked_queue(tagged_row_target(key)?)
}

fn untracked_queue(target: RowTarget) -> Option<RowTarget> {
	if matches!(target.object, ObjectId::Queue(_)) {
		return None;
	}
	Some(target)
}

fn entry_lift_index(entry: &CommitEntry) -> &CommitLift {
	entry.lift_with(|entry| {
		let mut objects: BTreeMap<ObjectId, CommitObjectLift> = BTreeMap::new();
		for (index, delta) in entry.deltas.iter().enumerate() {
			let Some(target) = tracked_tagged_target(delta.key()) else {
				continue;
			};
			let object = objects.entry(target.object).or_default();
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
		CommitLift {
			objects,
		}
	})
}

pub fn entry_changed_objects(entry: &CommitEntry) -> &BTreeSet<ObjectId> {
	entry.changed_objects_with(|entry| entry_lift_index(entry).objects.keys().copied().collect())
}

pub fn entry_lifted_objects(entry: &CommitEntry) -> BTreeSet<ObjectId> {
	let index = entry_lift_index(entry);
	for object in index.objects.values() {
		for (row, _) in &object.rows {
			assert_entry_pre(entry, &entry.deltas[*row]);
		}
	}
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
	let mut changes: Vec<Change> = Vec::new();
	for (id, object) in index.objects.iter().filter(|(id, _)| accept(**id)) {
		let lifted = match object.changes.get() {
			Some(lifted) => lifted,
			None => {
				let lifted = lift_entry_object(entry, *id, &object.rows, catalog, txn)?;
				let bytes = lifted.iter().map(change_bytes).sum();
				if object.changes.set(lifted).is_ok() {
					entry.charge(bytes);
				}
				object.changes.get().expect("the lifted changes were stored by this or a racing lift")
			}
		};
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

fn lift_entry_object(
	entry: &CommitEntry,
	object: ObjectId,
	indexed: &[(usize, RowNumber)],
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
) -> Result<Vec<Change>, ValueError> {
	let mut layers: BTreeMap<SourceVersion, Vec<LiftedRow>> = BTreeMap::new();
	for (index, row) in indexed {
		let (pre, post) = match &entry.deltas[*index] {
			Delta::Set {
				bytes,
				pre: SetPre::Absent,
				..
			} => (None, Some(bytes.clone())),
			Delta::Set {
				bytes,
				pre: SetPre::Present(pre),
				..
			} => (Some(pre.clone()), Some(bytes.clone())),
			Delta::Set {
				key,
				pre: SetPre::Unknown,
				..
			} => panic!(
				"a set at version {} reached the flow lift with an unresolved pre: {:?}",
				entry.version.commit.0, key
			),
			Delta::Remove {
				announce: RemoveAnnounce::Announced {
					pre,
				},
				..
			} => (Some(pre.clone()), None),
			Delta::Remove {
				key,
				..
			} => panic!(
				"a remove at version {} reached the flow lift without an announced pre: {:?}",
				entry.version.commit.0, key
			),
		};
		layers.entry(entry.source_at(*index)).or_default().push(LiftedRow {
			target: RowTarget {
				object,
				row: *row,
			},
			pre,
			post,
		});
	}
	let mut changes = Vec::with_capacity(layers.len());
	for (source, rows) in layers {
		let version = ChangeVersion {
			commit: entry.version.commit,
			source,
		};
		changes.extend(lift_rows(object, rows, version, entry.at, catalog, txn)?);
	}
	Ok(changes)
}

fn lift_rows(
	object: ObjectId,
	mut rows: Vec<LiftedRow>,
	version: ChangeVersion,
	changed_at: DateTime,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
) -> Result<Option<Change>, ValueError> {
	pair_moved_rows(&mut rows);

	let mut buckets: BTreeMap<BucketKey, Bucket> = BTreeMap::new();
	for row in rows {
		let key = match (&row.pre, &row.post) {
			(None, Some(post)) => {
				let fingerprint = read_fingerprint(post);
				BucketKey {
					kind: LiftedKind::Insert,
					post_shape: fingerprint,
					pre_shape: fingerprint,
				}
			}
			(Some(pre), Some(post)) => BucketKey {
				kind: LiftedKind::Update,
				post_shape: read_fingerprint(post),
				pre_shape: read_fingerprint(pre),
			},
			(Some(pre), None) => {
				let fingerprint = read_fingerprint(pre);
				BucketKey {
					kind: LiftedKind::Remove,
					post_shape: fingerprint,
					pre_shape: fingerprint,
				}
			}
			(None, None) => continue,
		};

		let bucket = buckets.entry(key).or_default();
		bucket.ids.push(row.target.row);
		if let Some(pre) = row.pre {
			bucket.pre.push(pre);
		}
		if let Some(post) = row.post {
			bucket.post.push(post);
		}
	}

	if buckets.is_empty() {
		return Ok(None);
	}

	let keyed = matches!(object, ObjectId::Series(_));
	let commit = version.commit;
	let mut diffs: Diffs = Diffs::new();
	for (key, bucket) in buckets {
		let diff = match key.kind {
			LiftedKind::Insert => {
				let shape = load_shape(catalog, txn, key.post_shape)?;
				Diff::insert(lifted_rows(&shape, &bucket.ids, &bucket.post, commit, keyed))
			}
			LiftedKind::Update => {
				let pre_shape = load_shape(catalog, txn, key.pre_shape)?;
				let post_shape = load_shape(catalog, txn, key.post_shape)?;
				Diff::update(
					lifted_rows(&pre_shape, &bucket.ids, &bucket.pre, commit, keyed),
					lifted_rows(&post_shape, &bucket.ids, &bucket.post, commit, keyed),
				)
			}
			LiftedKind::Remove => {
				let shape = load_shape(catalog, txn, key.pre_shape)?;
				Diff::remove(lifted_rows(&shape, &bucket.ids, &bucket.pre, commit, keyed))
			}
		};
		diffs.push(diff);
	}
	Ok(Some(Change {
		origin: ChangeOrigin::Object(object),
		diffs,
		version,
		changed_at,
	}))
}

pub(crate) fn lifted_rows(
	shape: &RowShape,
	ids: &[RowNumber],
	rows: &[EncodedBytes],
	commit: CommitVersion,
	keyed: bool,
) -> Vec<Row> {
	ids.iter().zip(rows).map(|(id, bytes)| lifted_row(shape.clone(), *id, bytes.clone(), commit, keyed)).collect()
}

pub(crate) fn lifted_row(
	shape: RowShape,
	id: RowNumber,
	bytes: EncodedBytes,
	commit: CommitVersion,
	keyed: bool,
) -> Row {
	let row = Row::new(
		smallvec![RowBase::new(bytes, shape, id)],
		smallvec![Value::Uint64(id.0), Value::Uint64(commit.0)],
	);
	if !keyed {
		return row;
	}
	let key = row.value(RowSlot::Base {
		base: 0,
		index: 0,
	});
	let (bases, mut overlay) = row.into_parts();
	overlay.insert(0, key);
	Row::new(bases, overlay)
}

fn pair_moved_rows(rows: &mut Vec<LiftedRow>) {
	let mut inserts: BTreeMap<(ObjectId, RowNumber), usize> = BTreeMap::new();
	for (index, row) in rows.iter().enumerate() {
		if row.pre.is_none() {
			inserts.insert((row.target.object, row.target.row), index);
		}
	}
	for index in 0..rows.len() {
		if rows[index].pre.is_none() || rows[index].post.is_some() {
			continue;
		}
		if let Some(insert) = inserts.remove(&(rows[index].target.object, rows[index].target.row)) {
			rows[index].post = rows[insert].post.take();
		}
	}
	rows.retain(|row| row.pre.is_some() || row.post.is_some());
}

fn load_shape(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	fingerprint: RowShapeFingerprint,
) -> Result<RowShape, ValueError> {
	catalog.get_or_load_row_shape(fingerprint, txn)?.ok_or_else(|| {
		internal_error!("RowShape with fingerprint {:?} not found while lifting commit changes", fingerprint)
	})
}

#[cfg(test)]
mod tests;
