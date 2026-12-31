// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{
	bytes::{EncodedBytes, read_shape_id},
	shape::{RowShape, id::RowShapeId},
	view::Row,
};
use reifydb_core::interface::commit::CommitEntry;
use reifydb_model::{
	common::{ChangeVersion, SourceVersion},
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin, Diff, Diffs},
	},
	internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::lift::{RowTarget, lifted_row, lifted_series_row, series_tag};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum LiftedKind {
	Remove,
	Update,
	Insert,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct BucketKey {
	kind: LiftedKind,
	post_shape: RowShapeId,
	pre_shape: RowShapeId,
}

struct StoredRow {
	bytes: EncodedBytes,
	tag: Option<u8>,
}

pub(crate) struct LiftedRow {
	target: RowTarget,
	pre: Option<StoredRow>,
	post: Option<StoredRow>,
}

#[derive(Default)]
struct Bucket {
	ids: Vec<RowNumber>,
	pre: Vec<StoredRow>,
	post: Vec<StoredRow>,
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
		let delta = &entry.deltas[*index];
		let stored = |bytes: &EncodedBytes| StoredRow {
			bytes: bytes.clone(),
			tag: series_tag(delta.key()),
		};
		let (pre, post) = match delta {
			Delta::Set {
				bytes,
				pre: SetPre::Absent,
				..
			} => (None, Some(stored(bytes))),
			Delta::Set {
				bytes,
				pre: SetPre::Present(pre),
				..
			} => (Some(stored(pre)), Some(stored(bytes))),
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
			} => (Some(stored(pre)), None),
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

	fn build_insert(&mut self, post_shape: RowShapeId, bucket: &Bucket) -> Result<Diff, ValueError> {
		let shape = self.load_shape(post_shape)?;
		let post = self.lift_stored(&shape, &bucket.ids, &bucket.post);
		let diff = Diff::insert(post);
		Ok(diff)
	}

	fn build_update(&mut self, key: BucketKey, bucket: &Bucket) -> Result<Diff, ValueError> {
		let pre_shape = self.load_shape(key.pre_shape)?;
		let post_shape = self.load_shape(key.post_shape)?;
		let pre = self.lift_stored(&pre_shape, &bucket.ids, &bucket.pre);
		let post = self.lift_stored(&post_shape, &bucket.ids, &bucket.post);
		let diff = Diff::update(pre, post);
		Ok(diff)
	}

	fn build_remove(&mut self, pre_shape: RowShapeId, bucket: &Bucket) -> Result<Diff, ValueError> {
		let shape = self.load_shape(pre_shape)?;
		let pre = self.lift_stored(&shape, &bucket.ids, &bucket.pre);
		let diff = Diff::remove(pre);
		Ok(diff)
	}

	fn load_shape(&mut self, shape_id: RowShapeId) -> Result<RowShape, ValueError> {
		self.catalog.get_or_load_row_shape(shape_id, self.transaction)?.ok_or_else(|| {
			internal_error!("RowShape with id {:?} not found while lifting commit changes", shape_id)
		})
	}

	fn lift_stored(&self, shape: &RowShape, ids: &[RowNumber], rows: &[StoredRow]) -> Vec<Row> {
		let commit = self.version.commit;
		let is_series = matches!(self.object, ObjectId::Series(_));
		ids.iter()
			.zip(rows)
			.map(|(id, row)| match is_series {
				true => lifted_series_row(shape.clone(), *id, row.tag, row.bytes.clone(), commit),
				false => lifted_row(shape.clone(), *id, row.bytes.clone(), commit),
			})
			.collect()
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
				let shape_id = read_shape_id(&post.bytes);
				BucketKey {
					kind: LiftedKind::Insert,
					post_shape: shape_id,
					pre_shape: shape_id,
				}
			}
			(Some(pre), Some(post)) => BucketKey {
				kind: LiftedKind::Update,
				post_shape: read_shape_id(&post.bytes),
				pre_shape: read_shape_id(&pre.bytes),
			},
			(Some(pre), None) => {
				let shape_id = read_shape_id(&pre.bytes);
				BucketKey {
					kind: LiftedKind::Remove,
					post_shape: shape_id,
					pre_shape: shape_id,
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
