// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::BTreeMap, marker::PhantomData, ops::Bound};

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{KEYSPACES, KeyspaceVisitor, dispatch, suffix_width_of},
			state::{GroupId, KeyspaceId, KeyspaceMask, OperatorStateKey},
			traits::{Keyspace, group_scoped},
		},
		typed::{BoundedKey, layout::KeyLayout, range::KeyRange},
	},
	state::typed::SuffixBytes,
};
use rusqlite::{Connection, Transaction};

use crate::{
	bound::{KeyspaceIds, parts, span, split_bound},
	error::StoreOperatorError,
	persistent::sqlite::{census::Census, registry::TableMask, typed},
	types::{ForgottenRows, OperatorStateCensus},
};

fn encode<K: Keyspace>(key: &K::GroupedKey) -> EncodedKey {
	let (group, suffix) = K::split(key);
	OperatorStateKey::inner_encoded(group, K::ID, suffix.to_suffix_bytes()).into_encoded()
}

fn typed_key<K: Keyspace>(group: GroupId, suffix: &[u8], edge: K::Suffix) -> K::GroupedKey {
	let template = edge.to_suffix_bytes();
	let mut bytes = suffix.to_vec();
	bytes.truncate(template.len());
	bytes.extend_from_slice(&template[bytes.len()..]);
	K::join(
		group,
		<K::Suffix as SuffixBytes>::from_suffix_bytes(&bytes)
			.expect("an operator state suffix must decode as its own keyspace layout"),
	)
}

fn lowest<K: Keyspace>() -> K::Suffix {
	<K::Suffix as BoundedKey>::low()
}

fn highest<K: Keyspace>() -> K::Suffix {
	<K::Suffix as KeyLayout>::high()
}

fn within(range: &EncodedKeyRange, key: &EncodedKey) -> bool {
	let after_start = match &range.start {
		Bound::Unbounded => true,
		Bound::Included(start) => key.as_slice() >= start.as_slice(),
		Bound::Excluded(start) => key.as_slice() > start.as_slice(),
	};
	let before_end = match &range.end {
		Bound::Unbounded => true,
		Bound::Included(end) => key.as_slice() <= end.as_slice(),
		Bound::Excluded(end) => key.as_slice() < end.as_slice(),
	};
	after_start && before_end
}

fn outside_root_only<K: Keyspace>(start: Option<GroupId>, end: Option<GroupId>) -> bool {
	match (const { group_scoped::<K>() }, start, end) {
		(false, Some(start), Some(end)) => !start.is_root() && !end.is_root(),
		_ => false,
	}
}

type GetManyItem<'a> = (KeyspaceId, usize, GroupId, &'a [u8]);

trait BatchRead {
	type Out: Clone;

	fn read<K: Keyspace>(
		conn: &Connection,
		operator: OperatorId,
		probes: &[K::GroupedKey],
	) -> Vec<(K::GroupedKey, Self::Out)>;
}

struct Payloads;

impl BatchRead for Payloads {
	type Out = Vec<u8>;

	fn read<K: Keyspace>(
		conn: &Connection,
		operator: OperatorId,
		probes: &[K::GroupedKey],
	) -> Vec<(K::GroupedKey, Vec<u8>)> {
		typed::get::<K>(conn, operator, probes)
	}
}

struct Sizes;

impl BatchRead for Sizes {
	type Out = u64;

	fn read<K: Keyspace>(
		conn: &Connection,
		operator: OperatorId,
		probes: &[K::GroupedKey],
	) -> Vec<(K::GroupedKey, u64)> {
		typed::sizes_batch::<K>(conn, operator, probes)
	}
}

struct GetMany<'a, R> {
	conn: &'a Connection,
	operator: OperatorId,
	tables: TableMask,
	items: &'a [GetManyItem<'a>],
	read: PhantomData<R>,
}

impl<R: BatchRead> KeyspaceVisitor for GetMany<'_, R> {
	type Output = Vec<(usize, R::Out)>;

	fn visit<K: Keyspace>(self) -> Self::Output {
		if !self.tables.holds(K::ID) {
			return Vec::new();
		}
		let mut probes = Vec::with_capacity(self.items.len());
		let mut matcher: Vec<(EncodedKey, usize)> = Vec::with_capacity(self.items.len());
		for (_, index, group, suffix) in self.items {
			if !const { group_scoped::<K>() } && !group.is_root() {
				continue;
			}
			let typed = typed_key::<K>(*group, suffix, lowest::<K>());
			matcher.push((encode::<K>(&typed), *index));
			probes.push(typed);
		}
		matcher.sort_unstable();
		let mut out = Vec::with_capacity(matcher.len());
		for (typed, answer) in R::read::<K>(self.conn, self.operator, &probes) {
			let found = encode::<K>(&typed);
			let start = matcher.partition_point(|(key, _)| *key < found);
			let end = matcher.partition_point(|(key, _)| *key <= found);
			if let Some(((_, last), rest)) = matcher[start..end].split_last() {
				for (_, index) in rest {
					out.push((*index, answer.clone()));
				}
				out.push((*last, answer));
			}
		}
		out
	}
}

pub(super) fn get(
	conn: &Connection,
	operator: OperatorId,
	tables: TableMask,
	keys: &[&EncodedKey],
) -> Result<Vec<Option<Vec<u8>>>, StoreOperatorError> {
	read_many::<Payloads>(conn, operator, tables, keys)
}

pub(super) fn sizes_many(
	conn: &Connection,
	operator: OperatorId,
	tables: TableMask,
	keys: &[&EncodedKey],
) -> Result<Vec<Option<u64>>, StoreOperatorError> {
	read_many::<Sizes>(conn, operator, tables, keys)
}

fn read_many<R: BatchRead>(
	conn: &Connection,
	operator: OperatorId,
	tables: TableMask,
	keys: &[&EncodedKey],
) -> Result<Vec<Option<R::Out>>, StoreOperatorError> {
	let mut items: Vec<GetManyItem> = keys
		.iter()
		.enumerate()
		.map(|(index, key)| {
			let (group, keyspace, suffix) = parts(key);
			if let Some(expected) = suffix_width_of(keyspace)
				&& expected != suffix.len()
			{
				return Err(StoreOperatorError::SuffixWidth {
					operator,
					keyspace,
					expected,
					found: suffix.len(),
				});
			}
			Ok((keyspace, index, group, suffix))
		})
		.collect::<Result<_, StoreOperatorError>>()?;
	items.sort_unstable_by_key(|(keyspace, index, _, _)| (*keyspace, *index));
	let mut answers = vec![None; keys.len()];
	for run in items.chunk_by(|left, right| left.0 == right.0) {
		let found = dispatch(
			run[0].0,
			GetMany::<R> {
				conn,
				operator,
				tables,
				items: run,
				read: PhantomData,
			},
		)
		.expect("an operator state key must name a keyspace in the catalogue");
		for (index, answer) in found {
			answers[index] = Some(answer);
		}
	}
	Ok(answers)
}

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

pub(super) fn bounded(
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

pub(super) fn bounded_in(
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

struct Clear<'a> {
	txn: &'a Transaction<'a>,
	operator: OperatorId,
}

impl KeyspaceVisitor for Clear<'_> {
	type Output = ();

	fn visit<K: Keyspace>(self) -> Self::Output {
		typed::clear::<K>(self.txn, self.operator)
	}
}

struct ForgetGroup<'a> {
	txn: &'a Transaction<'a>,
	operator: OperatorId,
	group: GroupId,
}

impl KeyspaceVisitor for ForgetGroup<'_> {
	type Output = (u64, u64);

	fn visit<K: Keyspace>(self) -> Self::Output {
		typed::forget_group::<K>(self.txn, self.operator, self.group)
	}
}

pub(super) fn forget_group(
	txn: &Transaction,
	operator: OperatorId,
	group: GroupId,
	keyspaces: &[KeyspaceId],
	forgotten: &mut Vec<ForgottenRows>,
) {
	for keyspace in keyspaces {
		let (keys, value_bytes) = dispatch(
			*keyspace,
			ForgetGroup {
				txn,
				operator,
				group,
			},
		)
		.expect("every catalogue entry must dispatch to its own keyspace");
		if keys > 0 {
			forgotten.push(ForgottenRows {
				operator,
				keyspace: *keyspace,
				keys,
				value_bytes,
			});
		}
	}
}

pub(super) fn drop_operator(txn: &Transaction, operator: OperatorId, tables: TableMask) {
	for keyspace in tables.held() {
		dispatch(
			keyspace,
			Clear {
				txn,
				operator,
			},
		)
		.expect("every catalogue entry must dispatch to its own keyspace");
	}
}

struct Occupied<'a> {
	conn: &'a Connection,
	operator: OperatorId,
}

impl KeyspaceVisitor for Occupied<'_> {
	type Output = bool;

	fn visit<K: Keyspace>(self) -> Self::Output {
		typed::occupied::<K>(self.conn, self.operator)
	}
}

pub(super) fn occupied_keyspaces(conn: &Connection, operator: OperatorId, tables: TableMask) -> Vec<KeyspaceId> {
	tables.held()
		.into_iter()
		.filter(|keyspace| {
			dispatch(
				*keyspace,
				Occupied {
					conn,
					operator,
				},
			)
			.expect("every catalogue entry must dispatch to its own keyspace")
		})
		.collect()
}

struct KeysAfter<'a> {
	conn: &'a Connection,
	operator: OperatorId,
	tables: TableMask,
	after: Option<&'a EncodedKey>,
	limit: u64,
}

impl KeyspaceVisitor for KeysAfter<'_> {
	type Output = Vec<EncodedKey>;

	fn visit<K: Keyspace>(self) -> Self::Output {
		if !self.tables.holds(K::ID) {
			return Vec::new();
		}
		let cursor = self.after.map(|key| {
			let (group, _, suffix) = parts(key);
			typed_key::<K>(group, suffix, lowest::<K>())
		});
		typed::keys_after::<K>(self.conn, self.operator, cursor.as_ref(), self.limit)
			.iter()
			.map(encode::<K>)
			.collect()
	}
}

pub(super) fn keys_after(
	conn: &Connection,
	operator: OperatorId,
	tables: TableMask,
	keyspace: KeyspaceId,
	after: Option<&EncodedKey>,
	limit: u64,
) -> Vec<EncodedKey> {
	dispatch(
		keyspace,
		KeysAfter {
			conn,
			operator,
			tables,
			after,
			limit,
		},
	)
	.expect("an operator state keyspace must appear in the catalogue")
}

pub(super) fn census(conn: &Connection, tables: &BTreeMap<OperatorId, TableMask>) -> Vec<OperatorStateCensus> {
	let mut out = Vec::new();
	for (operator, mask) in tables {
		for keyspace in mask.held() {
			let entry = dispatch(
				keyspace,
				Census {
					conn,
					operator: *operator,
				},
			)
			.expect("every catalogue entry must dispatch to its own keyspace");
			out.extend(entry);
		}
	}
	out.sort_by_key(|entry| (entry.operator, entry.keyspace));
	out
}

#[cfg(test)]
mod tests;
