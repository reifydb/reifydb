// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUES, OperatorQueueSpec, operator_queue_slot},
		state::KeyspaceId,
	},
};
use rusqlite::{Connection, Params, Transaction, params};

use crate::{
	operator_queue::{OperatorQueueFlush, coalesce::OperatorQueueDelete},
	persistent::sqlite::SqlitePersistent,
};

pub(crate) fn table(spec: &OperatorQueueSpec) -> String {
	spec.name.to_ascii_lowercase()
}

pub(crate) fn create_tables(conn: &Connection) {
	for spec in OPERATOR_QUEUES.iter() {
		conn.execute_batch(&format!(
			r#"CREATE TABLE IF NOT EXISTS "{}" (
	"operator" INTEGER NOT NULL,
	"key" BLOB NOT NULL,
	"row" BLOB NOT NULL,
	PRIMARY KEY ("operator", "key")
) WITHOUT ROWID;"#,
			table(spec)
		))
		.unwrap_or_else(|err| panic!("operator queue table {} could not be created: {err}", spec.name));
	}
}

pub(crate) fn write(txn: &Transaction, flushes: &[OperatorQueueFlush]) {
	for flush in flushes {
		let table = table_of(flush.queue);
		let operator = flush.operator.0 as i64;
		for delete in &flush.changes.deletes {
			match delete {
				OperatorQueueDelete::Lead(lead) => match next_prefix(lead) {
					Some(next) => execute(
						txn,
						&format!(
							r#"DELETE FROM "{table}" WHERE "operator" = ?1 AND "key" >= ?2 AND "key" < ?3"#
						),
						params![operator, lead.as_slice(), next],
					),
					None => execute(
						txn,
						&format!(
							r#"DELETE FROM "{table}" WHERE "operator" = ?1 AND "key" >= ?2"#
						),
						params![operator, lead.as_slice()],
					),
				},
				OperatorQueueDelete::Range {
					first,
					last,
				} => execute(
					txn,
					&format!(
						r#"DELETE FROM "{table}" WHERE "operator" = ?1 AND "key" BETWEEN ?2 AND ?3"#
					),
					params![operator, first.as_slice(), last.as_slice()],
				),
				OperatorQueueDelete::Key(key) => execute(
					txn,
					&format!(r#"DELETE FROM "{table}" WHERE "operator" = ?1 AND "key" = ?2"#),
					params![operator, key.as_slice()],
				),
			}
		}
	}
	for flush in flushes {
		let table = table_of(flush.queue);
		let sql = format!(r#"INSERT INTO "{table}" ("operator", "key", "row") VALUES (?1, ?2, ?3)
	   ON CONFLICT ("operator", "key") DO UPDATE SET "row" = excluded."row""#);
		for (key, row) in &flush.changes.upserts {
			execute(txn, &sql, params![flush.operator.0 as i64, key.as_slice(), row.as_slice()]);
		}
	}
}

pub(crate) fn drop_operator(txn: &Transaction, operator: OperatorId) {
	for spec in OPERATOR_QUEUES.iter() {
		execute(
			txn,
			&format!(r#"DELETE FROM "{}" WHERE "operator" = ?1"#, table(spec)),
			params![operator.0 as i64],
		);
	}
}

impl SqlitePersistent {
	pub fn load_operator_queues(&self, each: &mut dyn FnMut(OperatorId, KeyspaceId, &[u8], EncodedPodRow)) {
		let guard = self.inner.conn.lock();
		let conn = guard.as_ref().expect("operator queue load ran without an open connection");
		for spec in OPERATOR_QUEUES.iter() {
			let mut statement = conn
				.prepare(&format!(
					r#"SELECT "operator", "key", "row" FROM "{}" ORDER BY "operator", "key""#,
					table(spec)
				))
				.unwrap_or_else(|err| {
					panic!("operator queue {} load could not be prepared: {err}", spec.name)
				});
			let mut rows = statement.query([]).unwrap_or_else(|err| {
				panic!("operator queue {} load could not start: {err}", spec.name)
			});
			while let Some(row) = rows
				.next()
				.unwrap_or_else(|err| panic!("operator queue {} load failed: {err}", spec.name))
			{
				let operator: i64 = row.get(0).unwrap_or_else(|err| {
					panic!("operator queue {} row has no operator: {err}", spec.name)
				});
				let key = row.get_ref(1).and_then(|value| Ok(value.as_blob()?)).unwrap_or_else(|err| {
					panic!("operator queue {} row has no key: {err}", spec.name)
				});
				let body =
					row.get_ref(2).and_then(|value| Ok(value.as_blob()?)).unwrap_or_else(|err| {
						panic!("operator queue {} row has no body: {err}", spec.name)
					});
				each(OperatorId(operator as u64), spec.id, key, EncodedPodRow::new(body));
			}
		}
	}
}

fn table_of(queue: KeyspaceId) -> String {
	let slot = operator_queue_slot(queue).unwrap_or_else(|| panic!("keyspace {} is not a queue", queue.name()));
	table(&OPERATOR_QUEUES[slot])
}

fn next_prefix(lead: &EncodedKey) -> Option<Vec<u8>> {
	let mut next = lead.as_slice().to_vec();
	while let Some(last) = next.pop() {
		if last != 0xFF {
			next.push(last + 1);
			return Some(next);
		}
	}
	None
}

fn execute(txn: &Transaction, sql: &str, params: impl Params) {
	txn.prepare_cached(sql)
		.unwrap_or_else(|err| panic!("operator queue statement could not be prepared: {err}"))
		.execute(params)
		.unwrap_or_else(|err| panic!("operator queue statement failed: {err}"));
}

#[cfg(test)]
mod tests;
