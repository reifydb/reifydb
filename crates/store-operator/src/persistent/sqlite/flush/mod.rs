// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, group::GroupId, range::group_inner_range},
};
use reifydb_sqlite::batch::values_placeholders;
use reifydb_store_api::operator::types::{DropMarker, StagedWrite};
use rusqlite::{Transaction, TransactionBehavior, params, params_from_iter, types::Value};
use tracing::instrument;

use crate::{
	persistent::sqlite::{
		SqlitePersistent, operator_queue,
		sql::{CHECKPOINT_REMOVE_SQL, CHECKPOINT_SET_SQL, SAVED_LSN_SET_SQL, STATE_DROP_SQL, key_bound},
	},
	types::FlushBatch,
};

const WRITE_CHUNK: usize = 100;

impl SqlitePersistent {
	#[instrument(name = "store::operator::persistent::sqlite::flush_batch", level = "debug", skip(self, batch), fields(
		drop_count = batch.drops.len(),
		state_count = batch.writes.len(),
		checkpoint_count = batch.checkpoints.len()
	))]
	pub fn flush_batch(&self, batch: &FlushBatch) {
		if !batch.writes.is_empty() {
			self.mark_state_written();
		}
		let guard = self.inner.conn.lock();
		let conn = guard.as_ref().expect("operator state flush ran without an open connection");
		let transaction = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.expect("operator state flush could not begin");
		for marker in &batch.drops {
			match marker {
				DropMarker::OperatorState(operator) => {
					transaction
						.prepare_cached(STATE_DROP_SQL)
						.expect("operator state drop could not be prepared")
						.execute(params![operator.0 as i64])
						.expect("operator state drop failed");
					operator_queue::drop_operator(&transaction, *operator);
				}
			}
		}

		write_state(&transaction, &batch.writes);

		for (operator, group) in &batch.forgotten {
			forget_group(&transaction, *operator, *group);
		}

		operator_queue::write(&transaction, &batch.operator_queues);

		for (flow, entry) in &batch.checkpoints {
			match entry {
				Some(checkpoint) => transaction
					.prepare_cached(CHECKPOINT_SET_SQL)
					.expect("flow checkpoint write could not be prepared")
					.execute(params![
						flow.0 as i64,
						checkpoint.version.0 as i64,
						checkpoint.lsn.as_u64() as i64,
						checkpoint.head.map(|head| head.0 as i64)
					])
					.expect("flow checkpoint write failed"),
				None => transaction
					.prepare_cached(CHECKPOINT_REMOVE_SQL)
					.expect("flow checkpoint delete could not be prepared")
					.execute(params![flow.0 as i64])
					.expect("flow checkpoint delete failed"),
			};
		}

		if let Some(through) = batch.through {
			transaction
				.prepare_cached(SAVED_LSN_SET_SQL)
				.expect("operator saved lsn write could not be prepared")
				.execute(params![through.as_u64().to_le_bytes().to_vec()])
				.unwrap_or_else(|err| {
					panic!("operator saved lsn {} could not be written: {err}", through.as_u64())
				});
		}

		transaction.commit().expect("operator state flush could not commit");
	}
}

fn write_state(txn: &Transaction, writes: &[(OperatorId, GroupStateKey, StagedWrite)]) {
	let mut last: BTreeMap<(OperatorId, &[u8]), &StagedWrite> = BTreeMap::new();
	for (operator, key, write) in writes {
		last.insert((*operator, key.as_slice()), write);
	}
	let mut sets: Vec<[Value; 3]> = Vec::new();
	let mut removes: Vec<[Value; 2]> = Vec::new();
	for ((operator, key), write) in last {
		let operator = Value::Integer(operator.0 as i64);
		let key = Value::Blob(key.to_vec());
		match write {
			StagedWrite::Set(row) => sets.push([operator, key, Value::Blob(row.as_slice().to_vec())]),
			StagedWrite::Remove => removes.push([operator, key]),
		}
	}
	for chunk in sets.chunks(WRITE_CHUNK) {
		let sql = format!(
			r#"INSERT INTO "operator_state" ("operator", "key", "row") VALUES {}
	   ON CONFLICT ("operator", "key") DO UPDATE SET "row" = excluded."row""#,
			values_placeholders(chunk.len(), 3)
		);
		txn.prepare_cached(&sql)
			.expect("operator state write could not be prepared")
			.execute(params_from_iter(chunk.iter().flatten()))
			.expect("operator state write failed");
	}
	for chunk in removes.chunks(WRITE_CHUNK) {
		let sql = format!(
			r#"DELETE FROM "operator_state" WHERE ("operator", "key") IN (VALUES {})"#,
			values_placeholders(chunk.len(), 2)
		);
		txn.prepare_cached(&sql)
			.expect("operator state delete could not be prepared")
			.execute(params_from_iter(chunk.iter().flatten()))
			.expect("operator state delete failed");
	}
}

fn forget_group(txn: &Transaction, operator: OperatorId, group: GroupId) {
	let range = group_inner_range(group);
	let mut params = vec![Value::Integer(operator.0 as i64)];
	let lower = key_bound(&range.start, ">=", ">", &mut params);
	let upper = key_bound(&range.end, "<=", "<", &mut params);
	txn.prepare_cached(&format!(r#"DELETE FROM "operator_state" WHERE "operator" = ?1{lower}{upper}"#))
		.expect("operator state group forget could not be prepared")
		.execute(params_from_iter(params))
		.expect("operator state group forget failed");
}

#[cfg(test)]
mod tests;
