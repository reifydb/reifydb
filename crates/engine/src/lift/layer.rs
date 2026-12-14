// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::{EncodedBytes, read_fingerprint},
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	view::Row,
};
use reifydb_core::{
	common::{ChangeVersion, SourceVersion},
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin, Diff, Diffs},
		commit::CommitEntry,
	},
	internal_error,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::lift::{RowTarget, lifted_rows};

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

pub(crate) struct LiftedRow {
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

pub(crate) struct LayerLift<'a, 't> {
	pub(crate) object: ObjectId,
	pub(crate) version: ChangeVersion,
	pub(crate) changed_at: DateTime,
	pub(crate) catalog: &'a Catalog,
	pub(crate) transaction: &'a mut Transaction<'t>,
}

pub(crate) fn rows_by_source(
	entry: &CommitEntry,
	object: ObjectId,
	indexed: &[(usize, RowNumber)],
) -> BTreeMap<SourceVersion, Vec<LiftedRow>> {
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
	layers
}

impl LayerLift<'_, '_> {
	pub(crate) fn lift(&mut self, mut rows: Vec<LiftedRow>) -> Result<Option<Change>, ValueError> {
		pair_moved_rows(&mut rows);
		let buckets = bucket_rows(rows);
		if buckets.is_empty() {
			return Ok(None);
		}
		let diffs = self.build_diffs(buckets)?;
		let change = self.build_change(diffs);
		let lifted = Some(change);
		Ok(lifted)
	}

	fn build_diffs(&mut self, buckets: BTreeMap<BucketKey, Bucket>) -> Result<Diffs, ValueError> {
		let mut diffs = Diffs::new();
		for (key, bucket) in buckets {
			self.push_diff(&mut diffs, key, &bucket)?;
		}
		Ok(diffs)
	}

	fn push_diff(&mut self, diffs: &mut Diffs, key: BucketKey, bucket: &Bucket) -> Result<(), ValueError> {
		let diff = self.build_diff(key, bucket)?;
		diffs.push(diff);
		Ok(())
	}

	fn build_diff(&mut self, key: BucketKey, bucket: &Bucket) -> Result<Diff, ValueError> {
		match key.kind {
			LiftedKind::Insert => self.build_insert(key.post_shape, bucket),
			LiftedKind::Update => self.build_update(key, bucket),
			LiftedKind::Remove => self.build_remove(key.pre_shape, bucket),
		}
	}

	fn build_insert(&mut self, post_shape: RowShapeFingerprint, bucket: &Bucket) -> Result<Diff, ValueError> {
		let shape = self.load_shape(post_shape)?;
		let post = self.lift_bytes(&shape, &bucket.ids, &bucket.post);
		let diff = Diff::insert(post);
		Ok(diff)
	}

	fn build_update(&mut self, key: BucketKey, bucket: &Bucket) -> Result<Diff, ValueError> {
		let pre_shape = self.load_shape(key.pre_shape)?;
		let post_shape = self.load_shape(key.post_shape)?;
		let pre = self.lift_bytes(&pre_shape, &bucket.ids, &bucket.pre);
		let post = self.lift_bytes(&post_shape, &bucket.ids, &bucket.post);
		let diff = Diff::update(pre, post);
		Ok(diff)
	}

	fn build_remove(&mut self, pre_shape: RowShapeFingerprint, bucket: &Bucket) -> Result<Diff, ValueError> {
		let shape = self.load_shape(pre_shape)?;
		let pre = self.lift_bytes(&shape, &bucket.ids, &bucket.pre);
		let diff = Diff::remove(pre);
		Ok(diff)
	}

	fn load_shape(&mut self, fingerprint: RowShapeFingerprint) -> Result<RowShape, ValueError> {
		self.catalog.get_or_load_row_shape(fingerprint, self.transaction)?.ok_or_else(|| {
			internal_error!(
				"RowShape with fingerprint {:?} not found while lifting commit changes",
				fingerprint
			)
		})
	}

	fn lift_bytes(&self, shape: &RowShape, ids: &[RowNumber], rows: &[EncodedBytes]) -> Vec<Row> {
		let keyed = matches!(self.object, ObjectId::Series(_));
		lifted_rows(shape, ids, rows, self.version.commit, keyed)
	}

	fn build_change(&self, diffs: Diffs) -> Change {
		Change {
			origin: ChangeOrigin::Object(self.object),
			diffs,
			version: self.version,
			changed_at: self.changed_at,
		}
	}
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

fn bucket_rows(rows: Vec<LiftedRow>) -> BTreeMap<BucketKey, Bucket> {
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
	buckets
}
