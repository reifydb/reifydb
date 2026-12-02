// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{state::group::GroupId, traits::Keyspace},
		typed::{
			layout::{KeyColumn, KeyValue},
			range::KeyRange,
		},
	},
};
use rusqlite::{Connection, params_from_iter, types::Value};

use crate::persistent::sqlite::typed::{
	SqlKey,
	column::to_sql,
	template::{Statement, sql},
};

pub(crate) fn bound_clause<K: Keyspace>(bound: Bound<()>, op_included: &str, op_excluded: &str, from: usize) -> String {
	if K::columns().is_empty() {
		return String::new();
	}
	match bound {
		Bound::Unbounded => String::new(),
		Bound::Included(_) => {
			format!(" AND ({}) {} ({})", K::column_list(), op_included, K::placeholders(from))
		}
		Bound::Excluded(_) => {
			format!(" AND ({}) {} ({})", K::column_list(), op_excluded, K::placeholders(from))
		}
	}
}

pub(crate) fn bound_key<K: Keyspace>(bound: Bound<&K::GroupedKey>) -> Option<&K::GroupedKey> {
	match bound {
		Bound::Unbounded => None,
		Bound::Included(key) | Bound::Excluded(key) => Some(key),
	}
}

fn slots(count: usize, from: usize) -> String {
	(0..count).map(|at| format!("?{}", from + at)).collect::<Vec<_>>().join(", ")
}

pub(crate) fn group_column<K: Keyspace>() -> &'static KeyColumn {
	K::columns().first().expect("a group scoped keyspace must lead its key layout with the group column")
}

pub(crate) fn group_clause<K: Keyspace>(groups: usize, from: usize) -> String {
	format!(" AND \"{}\" IN ({})", group_column::<K>().name, slots(groups, from))
}

pub(crate) fn bind_groups<K: Keyspace>(groups: &[GroupId]) -> Vec<Value> {
	let direction = group_column::<K>().direction;
	groups.iter().map(|group| to_sql(KeyValue::Blob24(*group.as_bytes()), direction)).collect()
}

pub(crate) fn suffix_width<K: Keyspace>() -> usize {
	K::columns().len().saturating_sub(1)
}

fn suffix_list<K: Keyspace>() -> String {
	K::columns()[1..].iter().map(|column| format!("\"{}\"", column.name)).collect::<Vec<_>>().join(", ")
}

pub(crate) fn suffix_clause<K: Keyspace>(
	bound: Bound<&K::GroupedKey>,
	op_included: &str,
	op_excluded: &str,
	from: usize,
) -> String {
	let width = suffix_width::<K>();
	if width == 0 {
		return String::new();
	}
	match bound {
		Bound::Unbounded => String::new(),
		Bound::Included(_) => {
			format!(" AND ({}) {} ({})", suffix_list::<K>(), op_included, slots(width, from))
		}
		Bound::Excluded(_) => {
			format!(" AND ({}) {} ({})", suffix_list::<K>(), op_excluded, slots(width, from))
		}
	}
}

pub(crate) fn bind_suffix<K: Keyspace>(key: &K::GroupedKey) -> Vec<Value> {
	let mut values = K::bind_key(key);
	values.split_off(1)
}

pub(crate) fn bounded<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	range: &KeyRange<K::GroupedKey>,
	limit: u64,
	order: &'static str,
) -> Vec<(K::GroupedKey, Vec<u8>)> {
	let width = K::columns().len();
	let statement = Statement::Bounded(range.start.as_ref().map(|_| ()), range.end.as_ref().map(|_| ()), order);
	let sql = sql::<K>(statement, operator, Some(limit));
	let mut params = Vec::new();
	if !K::columns().is_empty() {
		for bound in [range.start.as_ref(), range.end.as_ref()] {
			if let Some(key) = bound_key::<K>(bound) {
				params.extend(K::bind_key(key));
			}
		}
	}
	let mut stmt = conn.prepare_cached(&sql).expect("operator state range could not be prepared");
	let mut rows = stmt.query(params_from_iter(params)).expect("operator state range failed");
	let mut out = Vec::new();
	while let Some(row) = rows.next().expect("operator state range row failed") {
		let key = K::read_key(row, 0).expect("an operator state row does not decode as its own key layout");
		let bytes: Vec<u8> = row.get(width).expect("operator state read failed");
		out.push((key, bytes));
	}
	out
}
