// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, slice};

use reifydb_model::{
	interface::catalog::object::ObjectId,
	key::partition::PartitionKey,
	partition::{BatchPartitions, layout::PartitionLayout, partition_exists_row},
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	operator::{sink::SinkRows, source::ResolvedIds},
	txn::{FlowBatch, FlowGet, Resolve},
};

const VERIFIED_PARTITIONS_CAPACITY: usize = 65_536;

pub fn partition_rows<T: Resolve + ?Sized>(
	txn: &mut T,
	layout: &PartitionLayout,
	rows: &SinkRows<'_>,
) -> Result<BatchPartitions, ValueError> {
	let keys = (0..rows.len())
		.map(|row| layout.indices().iter().map(|&column| rows.value(row, column).into_owned()).collect())
		.collect();
	layout.partitions(&mut ResolvedIds(txn), keys)
}

pub fn resolve_partitions_flow<T: FlowGet + FlowBatch + ?Sized>(
	txn: &mut T,
	object: ObjectId,
	distinct: &[Partition],
	verified: &mut HashSet<Partition>,
) -> Result<(), ValueError> {
	let mut fresh: Vec<&Partition> = Vec::new();
	let mut keys = Vec::new();
	for partition in distinct {
		if verified.contains(partition) || fresh.contains(&partition) {
			continue;
		}
		let key = PartitionKey::encoded(object, partition.clone());
		if txn.get(slice::from_ref(&key))?.pop().flatten().is_none() {
			keys.push(key);
		}
		fresh.push(partition);
	}
	if !keys.is_empty() {
		let rows = keys.iter().map(|_| partition_exists_row()).collect();
		txn.set(keys, rows)?;
	}
	for partition in fresh {
		if verified.len() >= VERIFIED_PARTITIONS_CAPACITY {
			verified.clear();
		}
		verified.insert(partition.clone());
	}
	Ok(())
}

pub fn forget_partition<T: FlowBatch + ?Sized>(
	txn: &mut T,
	object: ObjectId,
	partition: Partition,
	verified: &mut HashSet<Partition>,
) -> Result<(), ValueError> {
	verified.remove(&partition);
	txn.remove(vec![PartitionKey::encoded(object, partition)])
}
