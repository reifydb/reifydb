// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	ops::Bound,
};

use reifydb_core::{
	interface::catalog::{id::object::TableId, object::ObjectId, storage::StorageId},
	key::{any::TaggedKey, partition::PartitionKey, row::partitioned::StoragePartitionedRowKey},
	partition::{PartitionError, registry_matches, registry_row},
};
use reifydb_flow::writer::table::TableRowAddress;
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition, row_number::RowNumber},
};

pub fn row_key_from_partition(table_id: TableId, partition: Option<Partition>, row_number: RowNumber) -> TaggedKey {
	TableRowAddress {
		storage: table_id.into(),
		partition,
		row: row_number,
	}
	.tagged()
}

pub fn resolve_partitions(
	txn: &mut Transaction<'_>,
	object: ObjectId,
	distinct: &[(Partition, Vec<Value>)],
	verified: &mut HashMap<Partition, Vec<Value>>,
) -> Result<(), ValueError> {
	for (partition, values) in distinct {
		match verified.get(partition) {
			Some(known) if known != values => return Err(collision(object, *partition)),
			Some(_) => {}
			None => {
				check_or_register(txn, object, *partition, values)?;
				verified.insert(*partition, values.clone());
			}
		}
	}
	Ok(())
}

fn check_or_register(
	txn: &mut Transaction<'_>,
	object: ObjectId,
	partition: Partition,
	values: &[Value],
) -> Result<(), ValueError> {
	let key = PartitionKey::new(object, partition);
	match txn.get(&[key.clone().into()])?.pop().flatten() {
		Some(multi) if !registry_matches(&multi.bytes, values) => Err(collision(object, partition)),
		Some(_) => Ok(()),
		None => txn.set(vec![(key.clone().into(), registry_row(values))]),
	}
}

pub fn register(
	txn: &mut Transaction<'_>,
	object: ObjectId,
	partition: Partition,
	values: &[Value],
) -> Result<(), ValueError> {
	let key = PartitionKey::new(object, partition);
	match txn.get(&[key.clone().into()])?.pop().flatten() {
		Some(multi) if !registry_matches(&multi.bytes, values) => Err(collision(object, partition)),
		_ => txn.set(vec![(key.into(), registry_row(values))]),
	}
}

pub fn forget_empty_partitions(
	txn: &mut Transaction<'_>,
	storage: StorageId,
	partitions: impl IntoIterator<Item = Partition>,
) -> Result<(), ValueError> {
	let distinct: BTreeSet<Partition> = partitions.into_iter().collect();
	let mut emptied = Vec::new();
	for partition in distinct {
		let start = Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MAX)));
		let end = Bound::Included(StoragePartitionedRowKey::new(partition, RowNumber(u64::MIN)));
		let first = txn.range_partitioned_row(storage, start, end, RangeScope::All, 1)?.next().transpose()?;
		if first.is_none() {
			emptied.push((PartitionKey::new(ObjectId::from(storage), partition).into(), None));
		}
	}
	if emptied.is_empty() {
		return Ok(());
	}
	txn.remove(emptied)
}

fn collision(object: ObjectId, partition: Partition) -> ValueError {
	PartitionError::PartitionHashCollision {
		object,
		hash: partition.0,
	}
	.into()
}
