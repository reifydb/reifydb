// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::pod::EncodedPodRow};
use reifydb_core::interface::store::SingleVersionRange;
use reifydb_model::interface::catalog::{id::durability::Durability, object::ObjectId, storage::StorageId};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_single::SingleStore;
use reifydb_value::{error::ValueError, util::hex::encode as hex_encode};

use super::{WatermarkKey, WatermarkValue, map::WatermarkMap};
use crate::{error::TransactionError, single::SingleTransaction};

const HYDRATE_BATCH: u64 = 1024;

fn outlives_restart(object: ObjectId) -> bool {
	StorageId::from_object(object).is_none_or(|storage| storage.durability() == Durability::Persistent)
}

pub fn persist<K: WatermarkKey, V: WatermarkValue>(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	entries: &[(ObjectId, V)],
) -> Result<(), ValueError> {
	if entries.is_empty() {
		return Ok(());
	}
	let anchor = K::key(entries[0].0).encode();
	let mut txn = single.begin_command_ranged(ctx, [&anchor], vec![K::range()])?;
	txn.set(entries
		.iter()
		.map(|(object, value)| (K::key(*object), EncodedPodRow::new(&value.encode()).into_bytes()))
		.collect())?;
	txn.commit()?;
	Ok(())
}

pub fn hydrate<K: WatermarkKey, V: WatermarkValue>(
	ctx: &Arc<TransactionContext>,
	store: &SingleStore,
) -> Result<Vec<(ObjectId, V)>, ValueError> {
	let mut out = Vec::new();
	let mut range = K::range();
	loop {
		let batch = SingleVersionRange::range_batch(store, ctx, range.clone(), HYDRATE_BATCH)?;
		for row in &batch.items {
			let object = K::object(&row.key).ok_or_else(|| TransactionError::WatermarkKeyUndecodable {
				key: hex_encode(row.key.as_bytes()),
			})?;
			if !outlives_restart(object) {
				continue;
			}
			out.push((object, V::decode(EncodedPodRow::view(&row.bytes).body())?));
		}
		match batch.items.last() {
			Some(last) if batch.has_more => {
				range = EncodedKeyRange::new(Bound::Excluded(last.key.clone()), range.end);
			}
			_ => return Ok(out),
		}
	}
}

pub fn sweep<K: WatermarkKey, V: WatermarkValue>(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	map: &WatermarkMap<V>,
) -> Result<(), ValueError> {
	let Some((generation, mut entries, removed)) = map.unpersisted() else {
		return Ok(());
	};
	entries.retain(|(object, _)| outlives_restart(*object));
	let Some(first) = entries.first().map(|(object, _)| *object).or_else(|| removed.first().copied()) else {
		map.mark_persisted(generation, &removed);
		return Ok(());
	};
	let anchor = K::key(first).encode();
	let mut txn = single.begin_command_ranged(ctx, [&anchor], vec![K::range()])?;
	txn.set(entries
		.iter()
		.map(|(object, value)| (K::key(*object), EncodedPodRow::new(&value.encode()).into_bytes()))
		.collect())?;
	txn.remove(&removed.iter().map(|object| K::key(*object)).collect::<Vec<_>>())?;
	txn.commit()?;
	map.mark_persisted(generation, &removed);
	Ok(())
}

#[cfg(test)]
mod tests;
