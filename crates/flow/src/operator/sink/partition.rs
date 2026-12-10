// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	slice,
};

use reifydb_core::{
	interface::catalog::object::ObjectId,
	key::partition::PartitionKey,
	partition::{BatchPartitions, PartitionError, partition_value, registry_matches, registry_row},
};
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition},
};

use crate::txn::{FlowBatch, FlowGet};

const VERIFIED_PARTITIONS_CAPACITY: usize = 65_536;

pub fn partition_rows(indices: &[usize], values: &[Vec<Value>]) -> BatchPartitions {
	let mut seen: HashSet<Partition> = HashSet::new();
	let mut partitions = BatchPartitions::default();
	for row in values {
		let keys: Vec<Value> = indices.iter().map(|&index| partition_value(&row[index])).collect();
		let partition = Partition::of(&keys);
		if seen.insert(partition) {
			partitions.distinct.push((partition, keys));
		}
		partitions.rows.push(partition);
	}
	partitions
}

pub fn resolve_partitions_flow<T: FlowGet + FlowBatch + ?Sized>(
	txn: &mut T,
	object: ObjectId,
	distinct: &[(Partition, Vec<Value>)],
	verified: &mut HashMap<Partition, Vec<Value>>,
) -> Result<(), ValueError> {
	let collision = |partition: Partition| -> Result<(), ValueError> {
		Err(PartitionError::PartitionHashCollision {
			object,
			hash: partition.0,
		}
		.into())
	};
	let mut fresh: HashMap<Partition, &[Value]> = HashMap::new();
	let mut keys = Vec::new();
	let mut rows = Vec::new();
	for (partition, values) in distinct {
		let known = verified.get(partition).map(Vec::as_slice).or_else(|| fresh.get(partition).copied());
		if let Some(known) = known {
			if known != values.as_slice() {
				return collision(*partition);
			}
			continue;
		}
		let key = PartitionKey::encoded(object, *partition);
		match txn.get(slice::from_ref(&key))?.pop().flatten() {
			Some(row) => {
				if !registry_matches(&row, values) {
					return collision(*partition);
				}
			}
			None => {
				keys.push(key);
				rows.push(registry_row(values));
			}
		}
		fresh.insert(*partition, values);
	}
	if !keys.is_empty() {
		txn.set(keys, rows)?;
	}
	for (partition, values) in fresh {
		if verified.len() >= VERIFIED_PARTITIONS_CAPACITY {
			verified.clear();
		}
		verified.insert(partition, values.to_vec());
	}
	Ok(())
}

pub fn forget_partition<T: FlowBatch + ?Sized>(
	txn: &mut T,
	object: ObjectId,
	partition: Partition,
	verified: &mut HashMap<Partition, Vec<Value>>,
) -> Result<(), ValueError> {
	verified.remove(&partition);
	txn.remove(vec![PartitionKey::encoded(object, partition)])
}
