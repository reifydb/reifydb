// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::{KEYSPACES, KeyspaceVisitor, dispatch},
		state::{KeyspaceId, OperatorStateKey},
		traits::Keyspace,
	},
};
use rusqlite::{Transaction, TransactionBehavior, params};
use tracing::instrument;

use crate::{
	persistent::sqlite::{
		SqlitePersistent, operator_queue,
		registry::TableRegistry,
		route,
		sample::sample_changes,
		sql::{CHECKPOINT_REMOVE_SQL, CHECKPOINT_SET_SQL, SAVED_LSN_SET_SQL},
		typed,
	},
	resident::bucket::{Bucket, BucketMap, write::StandardBucket},
	types::{DropMarker, FlushBatch, StagedWrite},
};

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
					route::drop_operator(
						&transaction,
						*operator,
						self.inner.tables.mask(*operator),
					);
					operator_queue::drop_operator(&transaction, *operator);
				}
			}
		}

		let created = write_state(&state_of(batch), &transaction, &self.inner.tables);

		for (operator, group) in &batch.forgotten {
			let mut mask = self.inner.tables.mask(*operator).held();
			for (made, keyspace) in &created {
				if made == operator && !mask.contains(keyspace) {
					mask.push(*keyspace);
				}
			}
			route::forget_group(&transaction, *operator, *group, &mask);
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
						checkpoint.lsn.as_u64() as i64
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

		let mut changes = sample_changes(&self.inner.samples.lock(), batch);
		let listed = self
			.inner
			.samples
			.lock()
			.save(&transaction, &mut changes)
			.expect("operator size sample could not be saved");

		transaction.commit().expect("operator state flush could not commit");
		self.inner.samples.lock().apply(changes, listed);
		self.inner.tables.add(&created);
	}
}

fn state_of(batch: &FlushBatch) -> BucketMap {
	let mut state = BucketMap::default();
	for (operator, key, write) in &batch.writes {
		let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice())
			.expect("a staged operator state key must decode as one");
		let post = match write {
			StagedWrite::Set(row) => Some(row.clone()),
			StagedWrite::Remove => None,
		};
		state.record_bytes(*operator, keyspace, group, suffix, post);
	}
	state
}

fn write_state(state: &BucketMap, txn: &Transaction, tables: &TableRegistry) -> Vec<(OperatorId, KeyspaceId)> {
	let mut created = Vec::new();
	for ((operator, keyspace), bucket) in state.buckets() {
		let made = dispatch(
			*keyspace,
			Write {
				bucket,
				txn,
				tables,
			},
		)
		.expect("a bucketed keyspace must be in the catalogue");
		if made {
			created.push((*operator, *keyspace));
		}
	}
	created
}

struct Write<'a> {
	bucket: &'a dyn Bucket,
	txn: &'a Transaction<'a>,
	tables: &'a TableRegistry,
}

impl KeyspaceVisitor for Write<'_> {
	type Output = bool;

	fn visit<K: Keyspace>(self) -> Self::Output {
		let bucket = self
			.bucket
			.as_any()
			.downcast_ref::<StandardBucket<K>>()
			.expect("a keyspace id must map to exactly one key type");
		let operator = bucket.operator();
		let mut sets: Vec<(K::GroupedKey, Vec<u8>)> = Vec::new();
		let mut removes: Vec<K::GroupedKey> = Vec::new();
		for (group, suffix, entry) in bucket.entries() {
			let key = K::join(group, suffix.clone());
			match &entry.post {
				Some(row) => sets.push((key, row.as_slice().to_vec())),
				None => removes.push(key),
			}
		}
		let exists = self.tables.mask(operator).holds(K::ID);
		if !exists && sets.is_empty() {
			return false;
		}
		if !exists {
			let spec = KEYSPACES
				.iter()
				.find(|spec| spec.id == K::ID)
				.expect("a bucketed keyspace must be in the catalogue");
			self.txn.execute_batch(&typed::create_table(spec, operator))
				.expect("operator state table could not be created");
		}
		typed::set_chunked::<K>(self.txn, operator, &sets);
		if exists {
			typed::remove_chunked::<K>(self.txn, operator, &removes);
		}
		!exists
	}
}

#[cfg(test)]
mod tests;
