// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod bounded;
pub(crate) mod read;

use std::{collections::BTreeMap, ops::Bound};

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{KeyspaceVisitor, dispatch},
			state::{KeyspaceId, OperatorStateKey, group::GroupId},
			traits::{Keyspace, group_scoped},
		},
		typed::{BoundedKey, layout::KeyLayout},
	},
	state::typed::SuffixBytes,
};
use rusqlite::{Connection, Transaction};

use crate::{
	bound::parts,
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

pub(crate) fn forget_group(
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

pub(crate) fn drop_operator(txn: &Transaction, operator: OperatorId, tables: TableMask) {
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

pub(crate) fn occupied_keyspaces(conn: &Connection, operator: OperatorId, tables: TableMask) -> Vec<KeyspaceId> {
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

pub(crate) fn keys_after(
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

pub(crate) fn census(conn: &Connection, tables: &BTreeMap<OperatorId, TableMask>) -> Vec<OperatorStateCensus> {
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
