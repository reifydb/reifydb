// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::row_ttl::{RowTtlEntry, RowTtlEntryKey},
			state::KeyspaceId,
		},
		typed::direction::Asc,
	},
	state::{
		operator_queue::DueOperatorQueue,
		row_ttl::{
			address::BlockRow,
			block::{BLOCK_BYTES, Block},
		},
		typed::SuffixBytes,
	},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	error::FlowAsyncError,
	operator::sink::row_ttl::due::bucket,
	transaction::{
		deferred::DeferredTransaction,
		operator_queue::{OperatorQueueExtension, TxnOperatorQueue},
	},
};

const QUEUE: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY;

type RowTtlQueue = DueOperatorQueue<RowTtlEntry>;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DueRows {
	pub(crate) rows: Vec<BlockRow>,
	pub(crate) next: Option<DateTime>,
}

struct Held {
	second: DateTime,
	block: Block,
	stored: Option<(EncodedKey, EncodedPodRow)>,
	next: Option<RowNumber>,
	changed: bool,
}

impl Held {
	fn takes(&self, second: DateTime, row: RowNumber) -> bool {
		self.second == second && self.block.first_row() <= row && self.next.is_none_or(|next| row < next)
	}
}

pub(crate) fn put_rows(
	txn: &mut DeferredTransaction,
	operator: OperatorId,
	mut rows: Vec<BlockRow>,
) -> Result<Vec<Partition>, ValueError> {
	rows.sort_by_key(|row| (bucket(row.due), row.row));
	let mut left: Vec<Partition> = Vec::new();
	let mut held: Option<Held> = None;
	for row in rows {
		let second = bucket(row.due);
		let current = match held.take() {
			Some(current) if current.takes(second, row.row) => Some(current),
			other => {
				if let Some(done) = other {
					store(txn, operator, done);
				}
				block_before(txn, operator, second, row.row)?
			}
		};
		held = Some(match current {
			None => started(txn, operator, second, row)?,
			Some(mut current) if row.row > current.block.last_row() => match grown(&current.block, &row) {
				Some(block) => {
					current.block = block;
					current.changed = true;
					current
				}
				None => {
					store(txn, operator, current);
					started(txn, operator, second, row)?
				}
			},
			Some(current) => {
				let (current, partition) = inserted(txn, operator, current, row);
				left.extend(partition);
				current
			}
		});
	}
	if let Some(done) = held {
		store(txn, operator, done);
	}
	left.sort();
	left.dedup();
	Ok(left)
}

pub(crate) fn pop_due(
	txn: &mut DeferredTransaction,
	operator: OperatorId,
	line: DateTime,
	limit: usize,
) -> Result<DueRows, ValueError> {
	let mut rows = Vec::new();
	let mut kept: Vec<(DateTime, Block)> = Vec::new();
	while rows.len() < limit {
		let Some((key, payload)) =
			RowTtlQueue::pop_due(&mut queue(txn, operator), &line, 1)?.into_iter().next()
		else {
			break;
		};
		let (due, rest) = Block::decode(key.due.0, &payload)?.cut(line);
		rows.extend(due);
		kept.extend(rest.map(|rest| (key.due.0, rest)));
	}
	let queued = RowTtlQueue::earliest(&mut queue(txn, operator))?.map(|key| key.due.0);
	let next = kept.iter().map(|(_, block)| block.earliest_due()).chain(queued).min();
	let back =
		kept.into_iter().map(|(second, block)| (key_of(second, block.first_row()), block.encode())).collect();
	txn.operator_queue_push(operator, QUEUE, back);
	Ok(DueRows {
		rows,
		next,
	})
}

fn block_before(
	txn: &mut DeferredTransaction,
	operator: OperatorId,
	second: DateTime,
	row: RowNumber,
) -> Result<Option<Held>, ValueError> {
	let Some(stored) = txn.operator_queue_last_in_lead(operator, QUEUE, key_of(second, row).as_slice()) else {
		return Ok(None);
	};
	Ok(Some(Held {
		second,
		block: Block::decode(second, &stored.1)?,
		next: block_after(txn, operator, &stored.0)?.map(|(first, _)| first),
		stored: Some(stored),
		changed: false,
	}))
}

fn started(
	txn: &mut DeferredTransaction,
	operator: OperatorId,
	second: DateTime,
	row: BlockRow,
) -> Result<Held, ValueError> {
	let after = block_after(txn, operator, &key_of(second, row.row))?;
	let next = after.as_ref().map(|(first, _)| *first);
	if let Some((_, stored)) = after
		&& let Some(block) = grown(&Block::decode(second, &stored.1)?, &row)
	{
		return Ok(Held {
			second,
			block,
			next: block_after(txn, operator, &stored.0)?.map(|(first, _)| first),
			stored: Some(stored),
			changed: true,
		});
	}
	Ok(Held {
		second,
		block: Block::of(second, row),
		stored: None,
		next,
		changed: true,
	})
}

fn grown(block: &Block, row: &BlockRow) -> Option<Block> {
	if block.is_full() {
		return None;
	}
	let mut grown = block.clone();
	grown.put(row.clone());
	if !grown.is_full() {
		return Some(grown);
	}
	let size = grown.encode().len();
	let alone = Block::of(bucket(row.due), row.clone()).encode().len();
	(size <= BLOCK_BYTES || size - block.encode().len() <= alone).then_some(grown)
}

fn inserted(
	txn: &mut DeferredTransaction,
	operator: OperatorId,
	mut current: Held,
	row: BlockRow,
) -> (Held, Option<Partition>) {
	let at = row.row;
	let before = current.block.is_full().then(|| current.block.encode().len());
	let left = current.block.put(row);
	current.changed = true;
	if !current.block.is_full() || before.is_some_and(|before| current.block.encode().len() <= before) {
		return (current, left);
	}
	let Held {
		second,
		block,
		mut stored,
		next,
		..
	} = current;
	let mut waiting = vec![block];
	let mut after = Vec::new();
	let mut found = None;
	while let Some(block) = waiting.pop() {
		let (block, right) = block.split();
		if let Some(right) = right {
			waiting.push(right);
			waiting.push(block);
			continue;
		}
		let part = Held {
			second,
			block,
			stored: stored.take(),
			next: None,
			changed: true,
		};
		if part.block.last_row() < at {
			store(txn, operator, part);
		} else if found.is_none() {
			found = Some(part);
		} else {
			after.push(part);
		}
	}
	let mut found = found.expect("the row that was just put is in one of the parts");
	found.next = after.first().map(|part| part.block.first_row()).or(next);
	for part in after {
		store(txn, operator, part);
	}
	(found, left)
}

fn store(txn: &mut DeferredTransaction, operator: OperatorId, held: Held) {
	if !held.changed {
		return;
	}
	let key = key_of(held.second, held.block.first_row());
	let payload = held.block.encode();
	if let Some((old, stored)) = held.stored {
		if old != key {
			txn.operator_queue_remove(operator, QUEUE, &[old]);
		} else if stored == payload {
			return;
		}
	}
	txn.operator_queue_push(operator, QUEUE, vec![(key, payload)]);
}

fn block_after(
	txn: &mut DeferredTransaction,
	operator: OperatorId,
	key: &EncodedKey,
) -> Result<Option<(RowNumber, (EncodedKey, EncodedPodRow))>, ValueError> {
	txn.operator_queue_first_after(operator, QUEUE, key.as_slice())
		.map(|stored| Ok((entry_key(&stored.0)?.first_row.0, stored)))
		.transpose()
}

pub(crate) fn entry_key(key: &EncodedKey) -> Result<RowTtlEntryKey, ValueError> {
	RowTtlEntryKey::from_suffix_bytes(key.as_slice()).ok_or_else(|| {
		ValueError::from(FlowAsyncError::Decode {
			state: "RowTtlQueue",
			cause: "a row ttl entry key must decode".to_string(),
		})
	})
}

fn key_of(second: DateTime, row: RowNumber) -> EncodedKey {
	EncodedKey::new(
		RowTtlEntryKey {
			due: Asc(second),
			first_row: Asc(row),
		}
		.to_suffix_bytes(),
	)
}

fn queue(txn: &mut DeferredTransaction, operator: OperatorId) -> TxnOperatorQueue<'_, DeferredTransaction> {
	TxnOperatorQueue {
		txn,
		operator,
	}
}

#[cfg(test)]
mod tests;
