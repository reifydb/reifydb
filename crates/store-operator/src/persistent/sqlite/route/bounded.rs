// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, ops::Bound};

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{KEYSPACES, KeyspaceVisitor, dispatch},
			state::{KeyspaceId, group::GroupId, mask::KeyspaceMask},
			traits::{Keyspace, group_scoped},
		},
		typed::range::KeyRange,
	},
};
use rusqlite::Connection;

use crate::{
	bound::{KeyspaceIds, span, split_bound},
	persistent::sqlite::{
		registry::TableMask,
		route::{encode, highest, lowest, outside_root_only, typed_key, within},
		typed,
	},
};

struct Bounded<'a> {
	conn: &'a Connection,
	operator: OperatorId,
	start_group: Option<GroupId>,
	start: Bound<Vec<u8>>,
	end_group: Option<GroupId>,
	end: Bound<Vec<u8>>,
	full: &'a EncodedKeyRange,
	limit: u64,
	reverse: bool,
}

impl KeyspaceVisitor for Bounded<'_> {
	type Output = Vec<(EncodedKey, Vec<u8>)>;

	fn visit<K: Keyspace>(self) -> Self::Output {
		if outside_root_only::<K>(self.start_group, self.end_group) {
			return Vec::new();
		}
		let start = match (self.start_group, &self.start) {
			(None, _) => Bound::Unbounded,
			(Some(group), Bound::Unbounded) => Bound::Included(typed_key::<K>(group, &[], lowest::<K>())),
			(Some(group), Bound::Included(suffix)) => {
				Bound::Included(typed_key::<K>(group, suffix, lowest::<K>()))
			}
			(Some(group), Bound::Excluded(suffix)) => {
				Bound::Excluded(typed_key::<K>(group, suffix, highest::<K>()))
			}
		};
		let end = match (self.end_group, &self.end) {
			(None, _) => Bound::Unbounded,
			(Some(group), Bound::Unbounded) => Bound::Included(typed_key::<K>(group, &[], highest::<K>())),
			(Some(group), Bound::Included(suffix)) => {
				Bound::Included(typed_key::<K>(group, suffix, highest::<K>()))
			}
			(Some(group), Bound::Excluded(suffix)) => {
				Bound::Excluded(typed_key::<K>(group, suffix, lowest::<K>()))
			}
		};
		let range = KeyRange::new(start, end);
		let rows = match self.reverse {
			false => typed::range::<K>(self.conn, self.operator, &range, self.limit),
			true => typed::last::<K>(self.conn, self.operator, &range, self.limit),
		};
		let full = self.full;
		let inside_one_group = const { group_scoped::<K>() };
		rows.into_iter()
			.map(|(key, bytes)| (encode::<K>(&key), bytes))
			.filter(|(key, _)| inside_one_group || within(full, key))
			.collect()
	}
}

fn keyspace_start(
	id: KeyspaceId,
	group: Option<GroupId>,
	at: Option<KeyspaceId>,
	suffix: &Bound<Vec<u8>>,
) -> Option<(Option<GroupId>, Bound<Vec<u8>>)> {
	let Some(group) = group else {
		return Some((None, Bound::Unbounded));
	};
	let Some(at) = at else {
		return Some((Some(group), Bound::Unbounded));
	};
	if id == at {
		return Some((Some(group), suffix.clone()));
	}
	if id.0 < at.0 {
		return Some((Some(group), Bound::Unbounded));
	}
	group.predecessor().map(|next| (Some(next), Bound::Unbounded))
}

fn keyspace_end(
	id: KeyspaceId,
	group: Option<GroupId>,
	at: Option<KeyspaceId>,
	suffix: &Bound<Vec<u8>>,
) -> Option<(Option<GroupId>, Bound<Vec<u8>>)> {
	let Some(group) = group else {
		return Some((None, Bound::Unbounded));
	};
	let Some(at) = at else {
		return Some((Some(group), Bound::Unbounded));
	};
	if id == at {
		return Some((Some(group), suffix.clone()));
	}
	if id.0 > at.0 {
		return Some((Some(group), Bound::Unbounded));
	}
	group.successor().map(|previous| (Some(previous), Bound::Unbounded))
}

fn every_keyspace() -> KeyspaceIds {
	let mut ids: KeyspaceIds = KEYSPACES.iter().map(|spec| spec.id).collect();
	ids.sort_by_key(|id| Reverse(id.0));
	ids
}

pub(crate) fn bounded(
	conn: &Connection,
	operator: OperatorId,
	tables: TableMask,
	range: &EncodedKeyRange,
	limit: u64,
	reverse: bool,
) -> Vec<(EncodedKey, Vec<u8>)> {
	let (start, start_group, start_at) = split_bound(range.start.as_ref());
	let (end, end_group, end_at) = split_bound(range.end.as_ref());
	let end_open = matches!(end, Bound::Excluded(ref suffix) if suffix.is_empty());
	let one_group = matches!((start_group, end_group), (Some(first), Some(second)) if first == second);

	let mut ids = match one_group {
		true => span(start_at, end_at, end_open),
		false => every_keyspace(),
	};
	ids.retain(|id| tables.holds(*id));
	if reverse {
		ids.reverse();
	}

	let mut out: Vec<(EncodedKey, Vec<u8>)> = Vec::new();
	let mut remaining = limit;
	for id in ids {
		if one_group && remaining == 0 {
			break;
		}
		let (Some((keyspace_start_group, keyspace_start)), Some((keyspace_end_group, keyspace_end))) =
			(keyspace_start(id, start_group, start_at, &start), keyspace_end(id, end_group, end_at, &end))
		else {
			continue;
		};
		let rows = dispatch(
			id,
			Bounded {
				conn,
				operator,
				start_group: keyspace_start_group,
				start: keyspace_start,
				end_group: keyspace_end_group,
				end: keyspace_end,
				full: range,
				limit: match one_group {
					true => remaining,
					false => limit,
				},
				reverse,
			},
		)
		.expect("an operator state range must name a keyspace in the catalogue");
		remaining -= rows.len().min(remaining as usize) as u64;
		out.extend(rows);
	}
	if !one_group {
		out.sort_by(|left, right| match reverse {
			false => left.0.as_slice().cmp(right.0.as_slice()),
			true => right.0.as_slice().cmp(left.0.as_slice()),
		});
		out.truncate(limit as usize);
	}
	out
}

struct GroupSet<'a> {
	conn: &'a Connection,
	operator: OperatorId,
	groups: &'a [GroupId],
	root: bool,
	start: Bound<Vec<u8>>,
	end: Bound<Vec<u8>>,
	limit: u64,
	reverse: bool,
}

impl KeyspaceVisitor for GroupSet<'_> {
	type Output = Vec<(EncodedKey, Vec<u8>)>;

	fn visit<K: Keyspace>(self) -> Self::Output {
		let grouped = const { group_scoped::<K>() };
		if !grouped && !self.root {
			return Vec::new();
		}
		let start = match &self.start {
			Bound::Unbounded => Bound::Unbounded,
			Bound::Included(suffix) => {
				Bound::Included(typed_key::<K>(GroupId::ROOT, suffix, lowest::<K>()))
			}
			Bound::Excluded(suffix) => {
				Bound::Excluded(typed_key::<K>(GroupId::ROOT, suffix, highest::<K>()))
			}
		};
		let end = match &self.end {
			Bound::Unbounded => Bound::Unbounded,
			Bound::Included(suffix) => {
				Bound::Included(typed_key::<K>(GroupId::ROOT, suffix, highest::<K>()))
			}
			Bound::Excluded(suffix) => {
				Bound::Excluded(typed_key::<K>(GroupId::ROOT, suffix, lowest::<K>()))
			}
		};
		let range = KeyRange::new(start, end);
		let rows = match (grouped, self.reverse) {
			(true, false) => {
				typed::range_in::<K>(self.conn, self.operator, self.groups, &range, self.limit, "ASC")
			}
			(true, true) => {
				typed::range_in::<K>(self.conn, self.operator, self.groups, &range, self.limit, "DESC")
			}
			(false, false) => typed::range::<K>(self.conn, self.operator, &range, self.limit),
			(false, true) => typed::last::<K>(self.conn, self.operator, &range, self.limit),
		};
		rows.into_iter().map(|(key, bytes)| (encode::<K>(&key), bytes)).collect()
	}
}

fn window(at: Option<KeyspaceId>, id: KeyspaceId, suffix: &Bound<Vec<u8>>) -> Bound<Vec<u8>> {
	match at {
		Some(at) if at == id => suffix.clone(),
		_ => Bound::Unbounded,
	}
}

pub(crate) fn bounded_in(
	conn: &Connection,
	operator: OperatorId,
	groups: &[GroupId],
	range: &EncodedKeyRange,
	limit: u64,
	reverse: bool,
	mask: KeyspaceMask,
) -> Vec<(EncodedKey, Vec<u8>)> {
	if groups.is_empty() {
		return Vec::new();
	}
	let (start, _, start_at) = split_bound(range.start.as_ref());
	let (end, _, end_at) = split_bound(range.end.as_ref());
	let end_open = matches!(end, Bound::Excluded(ref suffix) if suffix.is_empty());
	let mut ids = span(start_at, end_at, end_open);
	ids.retain(|id| mask.holds(*id));
	if reverse {
		ids.reverse();
	}
	let one_group = groups.len() == 1;
	let root = groups.iter().any(GroupId::is_root);

	let mut out: Vec<(EncodedKey, Vec<u8>)> = Vec::new();
	let mut remaining = limit;
	for id in ids {
		if one_group && remaining == 0 {
			break;
		}
		let rows = dispatch(
			id,
			GroupSet {
				conn,
				operator,
				groups,
				root,
				start: window(start_at, id, &start),
				end: window(end_at, id, &end),
				limit: match one_group {
					true => remaining,
					false => limit,
				},
				reverse,
			},
		)
		.expect("an operator state group sweep must name a keyspace in the catalogue");
		remaining -= rows.len().min(remaining as usize) as u64;
		out.extend(rows);
	}
	if !one_group {
		out.sort_by(|left, right| match reverse {
			false => left.0.as_slice().cmp(right.0.as_slice()),
			true => right.0.as_slice().cmp(left.0.as_slice()),
		});
		out.truncate(limit as usize);
	}
	out
}
