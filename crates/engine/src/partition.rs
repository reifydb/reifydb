// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashSet},
	ops::Bound,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_flow::{operator::source::ResolvedIds, txn::Resolve, writer::table::TableRowAddress};
use reifydb_model::{
	interface::catalog::{dictionary::Dictionary, id::object::TableId, object::ObjectId, storage::StorageId},
	key::{any::TaggedKey, partition::PartitionKey, row::partitioned::StoragePartitionedRowKey},
	partition::{BatchPartitions, layout::PartitionLayout, partition_exists_row},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		partition::Partition,
		row_number::RowNumber,
	},
};

pub(crate) struct CatalogIds<'a, 't> {
	pub(crate) catalog: &'a Catalog,
	pub(crate) txn: &'a mut Transaction<'t>,
}

impl Resolve for CatalogIds<'_, '_> {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		self.catalog.find_dictionary(self.txn, id)
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		self.txn.get_from_dictionary(dictionary, ids)
	}
}

pub(crate) fn key_partitions(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	layout: &PartitionLayout,
	keys: Vec<Vec<Value>>,
) -> Result<BatchPartitions, ValueError> {
	layout.partitions(
		&mut ResolvedIds(&mut CatalogIds {
			catalog,
			txn,
		}),
		keys,
	)
}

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
	distinct: &[Partition],
	verified: &mut HashSet<Partition>,
) -> Result<(), ValueError> {
	for partition in distinct {
		if verified.contains(partition) {
			continue;
		}
		let key = PartitionKey::new(object, partition.clone());
		if read_registry(txn, &key)?.is_none() {
			write_registry(txn, key)?;
		}
		verified.insert(partition.clone());
	}
	Ok(())
}

fn read_registry(
	transaction: &mut Transaction<'_>,
	key: &PartitionKey,
) -> Result<Option<MultiVersionRow<TaggedKey>>, ValueError> {
	Ok(transaction.get(&[key.clone().into()])?.pop().flatten())
}

fn write_registry(transaction: &mut Transaction<'_>, key: PartitionKey) -> Result<(), ValueError> {
	transaction.set(vec![(key.into(), partition_exists_row())])
}

pub fn register(txn: &mut Transaction<'_>, object: ObjectId, partition: Partition) -> Result<(), ValueError> {
	write_registry(txn, PartitionKey::new(object, partition))
}

pub fn forget_empty_partitions(
	txn: &mut Transaction<'_>,
	storage: StorageId,
	partitions: impl IntoIterator<Item = Partition>,
) -> Result<(), ValueError> {
	let distinct: BTreeSet<Partition> = partitions.into_iter().collect();
	let mut emptied = Vec::new();
	for partition in distinct {
		let start = Bound::Included(StoragePartitionedRowKey::new(partition.clone(), RowNumber(u64::MAX)));
		let end = Bound::Included(StoragePartitionedRowKey::new(partition.clone(), RowNumber(u64::MIN)));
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
