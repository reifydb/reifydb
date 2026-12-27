// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter::Peekable, mem, num::NonZeroUsize, ops::Range, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_value::{
	error::ValueError,
	value::{change_op::ChangeOp, datetime::DateTime, diff_type::DiffType},
};
use serde::{Deserialize, Serialize};
use smallvec::{IntoIter, SmallVec};

use crate::{
	common::ChangeVersion,
	interface::{
		catalog::{flow::OperatorId, object::ObjectId},
		consolidate::{RowKey, coalesce_diffs},
	},
};

pub type Diffs = SmallVec<[Diff; 4]>;

pub type StagedBatch = (ChangeOp, Arc<RowLayout>, Vec<Row>);

pub type StagedCommit = Vec<StagedBatch>;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChangeOrigin {
	Object(ObjectId),
	Flow(OperatorId),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Diff {
	Insert {
		post: Arc<[Row]>,
		origin: Option<ChangeOrigin>,
	},
	Update {
		pre: Arc<[Row]>,
		post: Arc<[Row]>,
		origin: Option<ChangeOrigin>,
	},
	Remove {
		pre: Arc<[Row]>,
		origin: Option<ChangeOrigin>,
	},
}

impl Diff {
	pub fn insert(post: impl Into<Arc<[Row]>>) -> Self {
		Diff::Insert {
			post: post.into(),
			origin: None,
		}
	}

	pub fn update(pre: impl Into<Arc<[Row]>>, post: impl Into<Arc<[Row]>>) -> Self {
		Self::update_with_origin(pre, post, None)
	}

	pub fn update_with_origin(
		pre: impl Into<Arc<[Row]>>,
		post: impl Into<Arc<[Row]>>,
		origin: Option<ChangeOrigin>,
	) -> Self {
		let pre = pre.into();
		let post = post.into();
		assert!(
			pre.len() == post.len(),
			"an update change needs as many pre rows as post rows, got {} pre and {} post",
			pre.len(),
			post.len()
		);
		Diff::Update {
			pre,
			post,
			origin,
		}
	}

	pub fn remove(pre: impl Into<Arc<[Row]>>) -> Self {
		Diff::Remove {
			pre: pre.into(),
			origin: None,
		}
	}

	pub fn pre(&self) -> Option<&Arc<[Row]>> {
		match self {
			Diff::Insert {
				..
			} => None,
			Diff::Update {
				pre,
				..
			} => Some(pre),
			Diff::Remove {
				pre,
				..
			} => Some(pre),
		}
	}

	pub fn post(&self) -> Option<&Arc<[Row]>> {
		match self {
			Diff::Insert {
				post,
				..
			} => Some(post),
			Diff::Update {
				post,
				..
			} => Some(post),
			Diff::Remove {
				..
			} => None,
		}
	}

	pub fn kind(&self) -> DiffType {
		match self {
			Diff::Insert {
				..
			} => DiffType::Insert,
			Diff::Update {
				..
			} => DiffType::Update,
			Diff::Remove {
				..
			} => DiffType::Remove,
		}
	}

	pub fn row_count(&self) -> usize {
		match self {
			Diff::Insert {
				post,
				..
			} => post.len(),
			Diff::Update {
				post,
				..
			} => post.len(),
			Diff::Remove {
				pre,
				..
			} => pre.len(),
		}
	}

	pub fn origin(&self) -> Option<&ChangeOrigin> {
		match self {
			Diff::Insert {
				origin,
				..
			} => origin.as_ref(),
			Diff::Update {
				origin,
				..
			} => origin.as_ref(),
			Diff::Remove {
				origin,
				..
			} => origin.as_ref(),
		}
	}

	pub fn set_origin(&mut self, new_origin: Option<ChangeOrigin>) {
		match self {
			Diff::Insert {
				origin,
				..
			} => *origin = new_origin,
			Diff::Update {
				origin,
				..
			} => *origin = new_origin,
			Diff::Remove {
				origin,
				..
			} => *origin = new_origin,
		}
	}

	fn slice(&self, rows: Range<usize>) -> Self {
		match self {
			Diff::Insert {
				post,
				origin,
			} => Diff::Insert {
				post: post[rows].into(),
				origin: origin.clone(),
			},
			Diff::Update {
				pre,
				post,
				origin,
			} => Diff::Update {
				pre: pre[rows.clone()].into(),
				post: post[rows].into(),
				origin: origin.clone(),
			},
			Diff::Remove {
				pre,
				origin,
			} => Diff::Remove {
				pre: pre[rows].into(),
				origin: origin.clone(),
			},
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct Change {
	pub origin: ChangeOrigin,

	pub diffs: Diffs,

	pub version: ChangeVersion,

	pub changed_at: DateTime,
}

impl Change {
	pub fn from_object(
		object: ObjectId,
		version: ChangeVersion,
		diffs: impl Into<Diffs>,
		changed_at: DateTime,
	) -> Self {
		Self {
			origin: ChangeOrigin::Object(object),
			diffs: diffs.into(),
			version,
			changed_at,
		}
	}

	pub fn from_flow(
		from: OperatorId,
		version: ChangeVersion,
		diffs: impl Into<Diffs>,
		changed_at: DateTime,
	) -> Self {
		Self {
			origin: ChangeOrigin::Flow(from),
			diffs: diffs.into(),
			version,
			changed_at,
		}
	}

	pub fn from_operator(
		operator: OperatorId,
		version: ChangeVersion,
		changed_at: DateTime,
		result: Change,
	) -> Self {
		Self::from_flow(operator, version, result.diffs, changed_at.max(result.changed_at))
	}

	pub fn row_count(&self) -> usize {
		self.diffs.iter().map(Diff::row_count).sum()
	}

	pub fn into_batches(self, rows_max: NonZeroUsize) -> ChangeBatches {
		let rows_left = self.row_count();
		if rows_left <= rows_max.get() {
			return ChangeBatches::Whole(Some(self));
		}
		ChangeBatches::Split {
			origin: self.origin,
			version: self.version,
			changed_at: self.changed_at,
			diffs: self.diffs.into_iter().peekable(),
			taken: 0,
			rows_max,
			rows_left,
			continues: false,
		}
	}

	pub fn merge(changes: Vec<Change>, key: RowKey<'_>) -> Result<Change, ValueError> {
		let mut iter = changes.into_iter();
		let mut merged = iter.next().expect("Change::merge requires at least one Change");
		for mut ch in iter {
			if ch.changed_at > merged.changed_at {
				merged.changed_at = ch.changed_at;
			}
			if ch.version.commit > merged.version.commit {
				merged.version.commit = ch.version.commit;
			}
			if ch.version.source > merged.version.source {
				merged.version.source = ch.version.source;
			}
			if ch.origin != merged.origin {
				for diff in ch.diffs.iter_mut() {
					if diff.origin().is_none() {
						diff.set_origin(Some(ch.origin.clone()));
					}
				}
			}
			merged.diffs.extend(ch.diffs);
		}
		merged.coalesce(key)?;
		Ok(merged)
	}

	pub fn coalesce(&mut self, key: RowKey<'_>) -> Result<(), ValueError> {
		if self.diffs.len() <= 1 {
			return Ok(());
		}
		let original = mem::take(&mut self.diffs);
		let origin = self.origin.clone();
		self.diffs =
			SmallVec::from_vec(coalesce_diffs(original.into_vec(), &|diff| key(diff.or(Some(&origin))))?);
		Ok(())
	}
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BatchPlace {
	pub continues: bool,
	pub more: bool,
}

impl BatchPlace {
	pub fn is_whole(&self) -> bool {
		!self.continues && !self.more
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChangeBatch {
	pub place: BatchPlace,
	pub change: Change,
}

pub enum ChangeBatches {
	Whole(Option<Change>),
	Split {
		origin: ChangeOrigin,
		version: ChangeVersion,
		changed_at: DateTime,
		diffs: Peekable<IntoIter<[Diff; 4]>>,
		taken: usize,
		rows_max: NonZeroUsize,
		rows_left: usize,
		continues: bool,
	},
}

impl Iterator for ChangeBatches {
	type Item = ChangeBatch;

	fn next(&mut self) -> Option<ChangeBatch> {
		let (origin, version, changed_at, diffs, taken, rows_max, rows_left, continues) = match self {
			ChangeBatches::Whole(change) => {
				return change.take().map(|change| ChangeBatch {
					place: BatchPlace::default(),
					change,
				});
			}
			ChangeBatches::Split {
				origin,
				version,
				changed_at,
				diffs,
				taken,
				rows_max,
				rows_left,
				continues,
			} => (origin, version, changed_at, diffs, taken, rows_max, rows_left, continues),
		};
		let mut batch = Diffs::new();
		let mut room = rows_max.get();
		while let Some(diff) = diffs.peek() {
			let rows = diff.row_count();
			let left = rows - *taken;
			if left > room {
				if room > 0 {
					batch.push(diff.slice(*taken..*taken + room));
					*taken += room;
					room = 0;
				}
				break;
			}
			room -= left;
			match mem::take(taken) {
				0 => batch.extend(diffs.next()),
				start => {
					batch.push(diff.slice(start..rows));
					diffs.next();
				}
			}
		}
		if batch.is_empty() {
			return None;
		}
		*rows_left -= rows_max.get() - room;
		Some(ChangeBatch {
			place: BatchPlace {
				continues: mem::replace(continues, true),
				more: *rows_left > 0,
			},
			change: Change {
				origin: origin.clone(),
				diffs: batch,
				version: *version,
				changed_at: *changed_at,
			},
		})
	}
}
