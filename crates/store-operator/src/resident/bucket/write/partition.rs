// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, iter::Peekable, ops::Bound};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	key::operator::{state::group::GroupId, traits::Keyspace},
	state::typed::SuffixBytes,
};

use crate::{
	resident::bucket::{FrozenRows, write::WriteEntry},
	types::Scan,
};

pub(crate) struct Partition<K: Keyspace> {
	pub(crate) live: BTreeMap<K::Suffix, WriteEntry>,
	pub(crate) deleted: BTreeMap<K::Suffix, WriteEntry>,
}

impl<K: Keyspace> Partition<K> {
	pub(crate) fn new() -> Self {
		Self {
			live: BTreeMap::new(),
			deleted: BTreeMap::new(),
		}
	}

	pub(crate) fn is_empty(&self) -> bool {
		self.live.is_empty() && self.deleted.is_empty()
	}

	pub(crate) fn get(&self, suffix: &K::Suffix) -> Option<&WriteEntry> {
		match self.live.get(suffix) {
			Some(entry) => Some(entry),
			None => self.deleted.get(suffix),
		}
	}

	pub(crate) fn merged(&self) -> Merged<impl Iterator<Item = (&K::Suffix, &WriteEntry)>> {
		Merged {
			live: self.live.iter().peekable(),
			deleted: self.deleted.iter().peekable(),
			scan: Scan::Forward,
		}
	}

	pub(crate) fn merged_range(
		&self,
		bounds: (Bound<K::Suffix>, Bound<K::Suffix>),
		scan: Scan,
		limit: usize,
	) -> Vec<(&K::Suffix, &WriteEntry)> {
		match scan {
			Scan::Forward => take_rows(
				Merged {
					live: self.live.range(bounds.clone()).peekable(),
					deleted: self.deleted.range(bounds).peekable(),
					scan,
				},
				limit,
			),
			Scan::Backward => {
				let mut out = take_rows(
					Merged {
						live: self.live.range(bounds.clone()).rev().peekable(),
						deleted: self.deleted.range(bounds).rev().peekable(),
						scan,
					},
					limit,
				);
				out.reverse();
				out
			}
		}
	}
}

fn take_rows<'a, S: 'a>(
	entries: impl Iterator<Item = (&'a S, &'a WriteEntry)>,
	limit: usize,
) -> Vec<(&'a S, &'a WriteEntry)> {
	let mut out = Vec::new();
	let mut rows = 0usize;
	for (suffix, entry) in entries {
		if entry.post.is_some() {
			rows += 1;
		}
		out.push((suffix, entry));
		if rows == limit {
			break;
		}
	}
	out
}

pub(crate) struct Merged<I: Iterator> {
	live: Peekable<I>,
	deleted: Peekable<I>,
	scan: Scan,
}

impl<'a, S: Ord + 'a, I: Iterator<Item = (&'a S, &'a WriteEntry)>> Iterator for Merged<I> {
	type Item = (&'a S, &'a WriteEntry);

	fn next(&mut self) -> Option<Self::Item> {
		match (self.live.peek(), self.deleted.peek()) {
			(None, None) => None,
			(Some(_), None) => self.live.next(),
			(None, Some(_)) => self.deleted.next(),
			(Some((live, _)), Some((deleted, _))) => {
				let ahead = match self.scan {
					Scan::Forward => live <= deleted,
					Scan::Backward => live >= deleted,
				};
				match ahead {
					true => self.live.next(),
					false => self.deleted.next(),
				}
			}
		}
	}
}

pub(crate) type PendingRows<K> = BTreeMap<(GroupId, <K as Keyspace>::Suffix), Option<EncodedPodRow>>;

pub(crate) struct FrozenBucket<K: Keyspace> {
	pub(crate) rows: PendingRows<K>,
	pub(crate) _groups: BTreeMap<GroupId, usize>,
}

impl<K: Keyspace> FrozenRows for FrozenBucket<K> {
	fn for_each(&self, visit: &mut dyn FnMut(GroupId, &[u8], &Option<EncodedPodRow>)) {
		for ((group, suffix), post) in &self.rows {
			visit(*group, &suffix.to_suffix_bytes(), post);
		}
	}
}
