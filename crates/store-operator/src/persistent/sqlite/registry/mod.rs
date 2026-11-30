// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::KEYSPACES,
		state::{KeyspaceId, KeyspaceMask},
	},
};
use reifydb_runtime::sync::rwlock::RwLock;
use rusqlite::Connection;

use crate::persistent::sqlite::sql::TABLE_NAMES_SQL;

#[derive(Clone, Copy, Default)]
pub(super) struct TableMask(KeyspaceMask);

impl TableMask {
	pub(super) fn holds(self, keyspace: KeyspaceId) -> bool {
		self.0.holds(keyspace)
	}

	pub(super) fn held(self) -> Vec<KeyspaceId> {
		self.0.held()
	}

	pub(super) fn keyspaces(self) -> KeyspaceMask {
		self.0
	}

	fn insert(&mut self, keyspace: KeyspaceId) {
		self.0.insert(keyspace);
	}
}

pub(super) struct TableRegistry {
	masks: RwLock<BTreeMap<OperatorId, TableMask>>,
}

impl TableRegistry {
	pub(super) fn load(conn: &Connection) -> Self {
		let mut stmt = conn.prepare(TABLE_NAMES_SQL).expect("operator state tables could not be listed");
		let names: Vec<String> = stmt
			.query_map([], |row| row.get(0))
			.expect("operator state tables could not be listed")
			.collect::<Result<_, _>>()
			.expect("operator state table name could not be read");
		let mut masks: BTreeMap<OperatorId, TableMask> = BTreeMap::new();
		for name in names {
			let Some(rest) = name.strip_prefix("operator_") else {
				continue;
			};
			let (operator, keyspace) = parse(rest).unwrap_or_else(|| {
				panic!("operator state table {name} does not name a keyspace and an operator")
			});
			masks.entry(operator).or_default().insert(keyspace);
		}
		Self {
			masks: RwLock::new(masks),
		}
	}

	pub(super) fn mask(&self, operator: OperatorId) -> TableMask {
		self.masks.read().get(&operator).copied().unwrap_or_default()
	}

	pub(super) fn snapshot(&self) -> BTreeMap<OperatorId, TableMask> {
		self.masks.read().clone()
	}

	pub(super) fn is_empty(&self) -> bool {
		self.masks.read().is_empty()
	}

	pub(super) fn add(&self, created: &[(OperatorId, KeyspaceId)]) {
		if created.is_empty() {
			return;
		}
		let mut masks = self.masks.write();
		for (operator, keyspace) in created {
			masks.entry(*operator).or_default().insert(*keyspace);
		}
	}
}

fn parse(rest: &str) -> Option<(OperatorId, KeyspaceId)> {
	let (keyspace, digits) = rest.rsplit_once('_')?;
	let operator: u64 = digits.parse().ok()?;
	if operator.to_string() != digits {
		return None;
	}
	let spec = KEYSPACES.iter().find(|spec| spec.name.to_ascii_lowercase() == keyspace)?;
	Some((OperatorId(operator), spec.id))
}

#[cfg(test)]
mod tests;
