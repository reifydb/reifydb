// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap, btree_set},
	slice::from_ref,
	sync::Arc,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	interface::{catalog::id::buffer::QueueId, store::SingleVersionRangeRev},
	key::queue::QueueKeyActiveKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::ValueError,
	util::cowvec::CowVec,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::single::{SingleTransaction, write::SingleWriteTransaction};

#[derive(Debug, Default)]
pub struct ChainOverlay {
	added: BTreeSet<(u64, RowNumber)>,
	removed: BTreeSet<(u64, RowNumber)>,
	stored: HashMap<(u64, u64), Vec<RowNumber>>,
}

impl ChainOverlay {
	fn of_key(set: &BTreeSet<(u64, RowNumber)>, key_hash: u64) -> KeyRows<'_> {
		KeyRows {
			rows: set.range((key_hash, RowNumber(0))..=(key_hash, RowNumber(u64::MAX))),
		}
	}
}

struct KeyRows<'set> {
	rows: btree_set::Range<'set, (u64, RowNumber)>,
}

impl Iterator for KeyRows<'_> {
	type Item = RowNumber;

	fn next(&mut self) -> Option<RowNumber> {
		self.rows.next().map(|(_, row)| *row)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.rows.size_hint()
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainHead {
	Empty,
	Single(RowNumber),
	Multiple(RowNumber),
}

pub fn chain_peek(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	overlay: &mut ChainOverlay,
	queue: QueueId,
	partition: Partition,
	key_hash: u64,
) -> Result<ChainHead, ValueError> {
	let budget = 2 + ChainOverlay::of_key(&overlay.removed, key_hash).count() as u64;
	if !overlay.stored.contains_key(&(key_hash, budget)) {
		#[cfg(feature = "testing")]
		single.range_call();
		let store = single.read_store();
		let batch = SingleVersionRangeRev::range_rev_batch(
			&store,
			ctx,
			QueueKeyActiveKey::key_scan(queue, partition, key_hash).encode(),
			budget,
		)?;
		let stored =
			batch.items.iter().filter_map(|item| QueueKeyActiveKey::decode(&item.key)).map(|key| key.row);
		overlay.stored.insert((key_hash, budget), stored.collect());
	}

	let mut rows: BTreeSet<RowNumber> = overlay.stored[&(key_hash, budget)]
		.iter()
		.copied()
		.filter(|row| !overlay.removed.contains(&(key_hash, *row)))
		.collect();
	rows.extend(ChainOverlay::of_key(&overlay.added, key_hash));

	let mut ascending = rows.into_iter();

	Ok(match (ascending.next(), ascending.next()) {
		(None, _) => ChainHead::Empty,
		(Some(row), None) => ChainHead::Single(row),
		(Some(row), Some(_)) => ChainHead::Multiple(row),
	})
}

pub fn chain_add(
	tx: &mut SingleWriteTransaction<'_>,
	overlay: &mut ChainOverlay,
	queue: QueueId,
	partition: Partition,
	key_hash: u64,
	row: RowNumber,
) -> Result<(), ValueError> {
	tx.set(vec![(QueueKeyActiveKey::new(queue, partition, key_hash, row), EncodedBytes(CowVec::new(vec![])))])?;
	overlay.removed.remove(&(key_hash, row));
	overlay.added.insert((key_hash, row));

	Ok(())
}

pub fn chain_remove(
	tx: &mut SingleWriteTransaction<'_>,
	overlay: &mut ChainOverlay,
	queue: QueueId,
	partition: Partition,
	key_hash: u64,
	row: RowNumber,
) -> Result<(), ValueError> {
	tx.remove(from_ref(&QueueKeyActiveKey::new(queue, partition, key_hash, row)))?;
	overlay.added.remove(&(key_hash, row));
	overlay.removed.insert((key_hash, row));

	Ok(())
}
