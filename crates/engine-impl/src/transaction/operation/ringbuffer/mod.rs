// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod removal;
pub(crate) mod rows;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{bytes::EncodedBytes, shape::RowShape};
use reifydb_flow::writer::ring::{RingCounters, RingMetadata, ring_row_tagged};
use reifydb_model::{
	interface::catalog::{
		object::ObjectId,
		ringbuffer::{RingBuffer, RingBufferMetadata},
	},
	key::{any::TaggedKey, partition::PartitionKey},
	partition::{partition_col_indices, stored_partitions_of_rows},
	ring::{Evicted, Placement, Ring},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::transaction::operation::{
	ringbuffer::rows::{remove_rows, update_rows, write_rows},
	storage::DmlTransaction,
};

pub fn ringbuffer_key(ringbuffer: &RingBuffer, partition: Option<Partition>, row_number: RowNumber) -> TaggedKey {
	ring_row_tagged(ringbuffer.id.into(), partition, row_number)
}

fn stored_partitions(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	rows: &[EncodedBytes],
) -> Result<Vec<Partition>, ValueError> {
	stored_partitions_of_rows(shape, &partition_col_indices(&ringbuffer.columns, &ringbuffer.partition_by), rows)
}

struct CatalogRing<'a> {
	catalog: &'a Catalog,
	ringbuffer: &'a RingBuffer,
}

impl RingCounters<DmlTransaction<'_>> for CatalogRing<'_> {
	fn metadata(
		&self,
		txn: &mut DmlTransaction<'_>,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		self.catalog.find_partition_metadata_untracked(&mut txn.tx, self.ringbuffer, partitions)
	}

	fn reserve(&self, txn: &mut DmlTransaction<'_>, batch_count: u64) -> Result<u64, ValueError> {
		Ok(self.catalog.reserve_ringbuffer_row_numbers(&mut txn.tx, self.ringbuffer.id, batch_count)?.0)
	}
}

pub fn place_ring_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	ringbuffer: &RingBuffer,
	ring: &mut Ring,
	requests: &[(Option<Partition>, Vec<RowNumber>)],
) -> Result<Vec<Vec<Placement>>, ValueError> {
	let counters = CatalogRing {
		catalog,
		ringbuffer,
	};
	RingMetadata::new(&mut DmlTransaction::over(txn.reborrow()), ringbuffer.id.into())
		.place(&counters, ring, requests)
}

pub fn reserve_ring_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	ringbuffer: &RingBuffer,
	count: usize,
) -> Result<u64, ValueError> {
	let counters = CatalogRing {
		catalog,
		ringbuffer,
	};
	RingMetadata::new(&mut DmlTransaction::over(txn.reborrow()), ringbuffer.id.into()).reserve(&counters, count)
}

pub fn release_ring_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	ringbuffer: &RingBuffer,
	ring: &mut Ring,
	requests: &[(Option<Partition>, Vec<RowNumber>)],
) -> Result<Vec<Vec<Option<EncodedBytes>>>, ValueError> {
	let counters = CatalogRing {
		catalog,
		ringbuffer,
	};
	RingMetadata::new(&mut DmlTransaction::over(txn.reborrow()), ringbuffer.id.into())
		.release(&counters, ring, requests)
}

pub fn save_ring(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	ringbuffer: &RingBuffer,
	ring: &Ring,
) -> Result<(), ValueError> {
	let changes = ring.changes();
	if changes.is_empty() {
		return Ok(());
	}
	let object = ObjectId::ringbuffer(ringbuffer.id);
	let emptied: Vec<_> = changes
		.iter()
		.filter(|(_, change)| change.written.is_empty())
		.filter_map(|(partition, _)| partition.clone())
		.map(|partition| (PartitionKey::new(object, partition).into(), None))
		.collect();
	catalog.merge_ring_metadata(txn, ringbuffer, changes)?;
	if emptied.is_empty() {
		return Ok(());
	}
	txn.remove(emptied)
}

pub trait RingBufferOperations {
	fn write_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError>;

	fn update_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError>;

	fn remove_from_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError>;
}

impl RingBufferOperations for CommandTransaction {
	fn write_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		write_rows(self, namespace, ringbuffer, shape, partitions, ids, rows, evicted)
	}

	fn update_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		update_rows(self, namespace, ringbuffer, partitions, ids, rows, pres)
	}

	fn remove_from_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError> {
		remove_rows(self, namespace, ringbuffer, partitions, ids, displayed)
	}
}

impl RingBufferOperations for AdminTransaction {
	fn write_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		write_rows(self, namespace, ringbuffer, shape, partitions, ids, rows, evicted)
	}

	fn update_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		update_rows(self, namespace, ringbuffer, partitions, ids, rows, pres)
	}

	fn remove_from_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError> {
		remove_rows(self, namespace, ringbuffer, partitions, ids, displayed)
	}
}

impl RingBufferOperations for Transaction<'_> {
	fn write_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		match self {
			Transaction::Command(txn) => {
				txn.write_ringbuffer(namespace, ringbuffer, shape, partitions, ids, rows, evicted)
			}
			Transaction::Admin(txn) => {
				txn.write_ringbuffer(namespace, ringbuffer, shape, partitions, ids, rows, evicted)
			}
			Transaction::Test(t) => {
				t.inner.write_ringbuffer(namespace, ringbuffer, shape, partitions, ids, rows, evicted)
			}
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn update_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		match self {
			Transaction::Command(txn) => {
				txn.update_ringbuffer(namespace, ringbuffer, partitions, ids, rows, pres)
			}
			Transaction::Admin(txn) => {
				txn.update_ringbuffer(namespace, ringbuffer, partitions, ids, rows, pres)
			}
			Transaction::Test(t) => {
				t.inner.update_ringbuffer(namespace, ringbuffer, partitions, ids, rows, pres)
			}
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn remove_from_ringbuffer(
		&mut self,
		namespace: &str,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => {
				txn.remove_from_ringbuffer(namespace, ringbuffer, partitions, ids, displayed)
			}
			Transaction::Admin(txn) => {
				txn.remove_from_ringbuffer(namespace, ringbuffer, partitions, ids, displayed)
			}
			Transaction::Test(t) => {
				t.inner.remove_from_ringbuffer(namespace, ringbuffer, partitions, ids, displayed)
			}
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}
}

#[cfg(test)]
mod tests;
