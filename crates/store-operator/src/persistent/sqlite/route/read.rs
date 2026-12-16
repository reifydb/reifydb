// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::{KeyspaceVisitor, dispatch, suffix_fits, suffix_width_of},
		state::{KeyspaceId, group::GroupId},
		traits::{Keyspace, group_scoped},
	},
};
use rusqlite::Connection;

use crate::{
	bound::parts,
	error::StoreOperatorError,
	persistent::sqlite::{
		registry::TableMask,
		route::{encode, lowest, typed_key},
		typed,
	},
};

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

struct Presence;

impl BatchRead for Presence {
	type Out = ();

	fn read<K: Keyspace>(
		conn: &Connection,
		operator: OperatorId,
		probes: &[K::GroupedKey],
	) -> Vec<(K::GroupedKey, ())> {
		typed::exists_batch::<K>(conn, operator, probes).into_iter().map(|key| (key, ())).collect()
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

pub(crate) fn get(
	conn: &Connection,
	operator: OperatorId,
	tables: TableMask,
	keys: &[&EncodedKey],
) -> Result<Vec<Option<Vec<u8>>>, StoreOperatorError> {
	read_many::<Payloads>(conn, operator, tables, keys)
}

pub(crate) fn exists_many(
	conn: &Connection,
	operator: OperatorId,
	tables: TableMask,
	keys: &[&EncodedKey],
) -> Result<Vec<bool>, StoreOperatorError> {
	Ok(read_many::<Presence>(conn, operator, tables, keys)?.into_iter().map(|found| found.is_some()).collect())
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
				&& suffix_fits(keyspace, suffix.len()) == Some(false)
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
