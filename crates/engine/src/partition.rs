// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_core::{
	interface::catalog::{id::object::TableId, object::ObjectId},
	key::{any::TaggedKey, partition::PartitionKey},
	partition::{PartitionError, registry_matches, registry_row},
};
use reifydb_flow::writer::table::TableRowAddress;
use reifydb_transaction::transaction::Transaction;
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

fn collision(object: ObjectId, partition: Partition) -> ValueError {
	PartitionError::PartitionHashCollision {
		object,
		hash: partition.0,
	}
	.into()
}
