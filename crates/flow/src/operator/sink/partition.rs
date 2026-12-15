// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, slice};

use reifydb_core::{
	interface::catalog::object::ObjectId,
	key::partition::PartitionKey,
	partition::{BatchPartitions, partition_exists_row, partition_of_values},
};
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition, value_type::ValueType},
};

use crate::txn::{FlowBatch, FlowGet};

const VERIFIED_PARTITIONS_CAPACITY: usize = 65_536;

pub fn partition_rows(
	indices: &[usize],
	types: &[ValueType],
	values: &[Vec<Value>],
) -> Result<BatchPartitions, ValueError> {
	let mut seen: HashSet<Partition> = HashSet::new();
	let mut partitions = BatchPartitions::default();
	let mut keys: Vec<Value> = Vec::with_capacity(indices.len());
	for row in values {
		keys.clear();
		keys.extend(indices.iter().map(|&index| row[index].clone()));
		let partition = partition_of_values(&keys, types)?;
		if seen.insert(partition.clone()) {
			partitions.distinct.push(partition.clone());
		}
		partitions.rows.push(partition);
	}
	Ok(partitions)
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
