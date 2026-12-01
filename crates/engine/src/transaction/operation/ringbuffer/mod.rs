// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	ringbuffer::EncodedRingBufferRow,
	shape::{RowFamily, RowShape},
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	delta::SetPre,
	interface::{
		catalog::{
			object::ObjectId,
			ringbuffer::{RingBuffer, RingBufferMetadata},
		},
		change::{Change, ChangeOrigin, Diff},
	},
	key::any::TaggedKey,
	partition::{PartitionError, partition_col_indices, partitions_of_rows},
	ring::{Evicted, Placement, Ring, oldest_first},
	row::row_shape_from_columns,
	value::batch::from_encoded_bytes,
};
use reifydb_flow::writer::ring::{RingAdapter, RingCounters, RingMetadata, RingWriter, ring_row_tagged};
use reifydb_transaction::{
	interceptor::ringbuffer_row::RingBufferRowInterceptor,
	transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use smallvec::{SmallVec, smallvec};

use crate::transaction::operation::{storage::DmlTransaction, table::TableDml};

pub fn ringbuffer_key(ringbuffer: &RingBuffer, partition: Option<Partition>, row_number: RowNumber) -> TaggedKey {
	ring_row_tagged(ringbuffer.id.into(), partition, row_number)
}

fn moved_partitions(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	partitions: &[Partition],
	rows: &[EncodedBytes],
) -> Result<bool, ValueError> {
	let indices = partition_col_indices(&ringbuffer.columns, &ringbuffer.partition_by);
	Ok(!indices.is_empty() && partitions_of_rows(shape, &indices, rows)? != partitions)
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
		self.catalog.find_partition_metadata(&mut txn.tx, self.ringbuffer, partitions)
	}

	fn reserve(&self, txn: &mut DmlTransaction<'_>, batch_count: u64) -> Result<u64, ValueError> {
		Ok(self.catalog.reserve_ringbuffer_row_numbers(&mut txn.tx, self.ringbuffer.id, batch_count)?.0)
	}

	fn save_metadata(
		&self,
		txn: &mut DmlTransaction<'_>,
		entries: &[(Option<Partition>, RingBufferMetadata)],
	) -> Result<(), ValueError> {
		self.catalog.save_partition_metadata(&mut txn.tx, self.ringbuffer, entries)
	}

	fn remove_metadata(
		&self,
		txn: &mut DmlTransaction<'_>,
		partitions: &[Option<Partition>],
	) -> Result<(), ValueError> {
		self.catalog.remove_partition_metadata(&mut txn.tx, self.ringbuffer, partitions)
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

pub fn ring_rows_oldest_first(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	ringbuffer: &RingBuffer,
	partition: Option<Partition>,
) -> Result<Vec<RowNumber>, ValueError> {
	let counters = CatalogRing {
		catalog,
		ringbuffer,
	};
	oldest_first(
		&mut RingAdapter {
			txn: &mut DmlTransaction::over(txn.reborrow()),
			counters: &counters,
			storage: ringbuffer.id.into(),
		},
		partition,
	)
}

pub fn save_ring(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	ringbuffer: &RingBuffer,
	ring: &Ring,
) -> Result<(), ValueError> {
	let counters = CatalogRing {
		catalog,
		ringbuffer,
	};
	RingMetadata::new(&mut DmlTransaction::over(txn.reborrow()), ringbuffer.id.into()).save(&counters, ring)
}

fn ringbuffer_change(ringbuffer: &RingBuffer, diffs: SmallVec<[Diff; 4]>) -> Change {
	Change {
		origin: ChangeOrigin::Object(ObjectId::ringbuffer(ringbuffer.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs,
		changed_at: DateTime::default(),
	}
}

fn build_ringbuffer_write_change(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	ids: &[RowNumber],
	rows: &[EncodedBytes],
	evicted: &[Option<Evicted>],
) -> Result<Change, ValueError> {
	let mut diffs: SmallVec<[Diff; 4]> = SmallVec::new();
	let (victim_ids, victim_rows): (Vec<RowNumber>, Vec<EncodedBytes>) =
		evicted.iter().flatten().map(|victim| (victim.row, victim.bytes.clone())).unzip();
	if !victim_ids.is_empty() {
		diffs.push(Diff::remove(from_encoded_bytes(shape, &victim_ids, &victim_rows)?));
	}
	diffs.push(Diff::insert(from_encoded_bytes(shape, ids, rows)?));
	Ok(ringbuffer_change(ringbuffer, diffs))
}

fn build_ringbuffer_update_change(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	ids: &[RowNumber],
	pres: &[EncodedBytes],
	posts: &[EncodedBytes],
) -> Result<Change, ValueError> {
	Ok(ringbuffer_change(
		ringbuffer,
		smallvec![Diff::update(from_encoded_bytes(shape, ids, pres)?, from_encoded_bytes(shape, ids, posts)?)],
	))
}

fn build_ringbuffer_remove_change(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	ids: &[RowNumber],
	rows: &[EncodedBytes],
) -> Result<Change, ValueError> {
	Ok(ringbuffer_change(ringbuffer, smallvec![Diff::remove(from_encoded_bytes(shape, ids, rows)?)]))
}

pub trait RingBufferOperations {
	fn write_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError>;

	fn update_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError>;

	fn remove_from_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError>;
}

fn write_rows<T: TableDml>(
	txn: &mut T,
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	partitions: &[Partition],
	ids: &[RowNumber],
	rows: &[EncodedBytes],
	evicted: &[Option<Evicted>],
) -> Result<Vec<EncodedBytes>, ValueError> {
	assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
	assert_eq!(ids.len(), evicted.len(), "ids/evicted length mismatch");
	if ids.is_empty() {
		return Ok(Vec::new());
	}

	let keys: Vec<TaggedKey> = ids
		.iter()
		.enumerate()
		.map(|(idx, &row_number)| ringbuffer_key(ringbuffer, partitions.get(idx).copied(), row_number))
		.collect();

	let (evicted_ids, evicted_rows): (Vec<RowNumber>, Vec<EncodedBytes>) =
		evicted.iter().flatten().map(|victim| (victim.row, victim.bytes.clone())).unzip();
	if !evicted_ids.is_empty() && !txn.ringbuffer_row_pre_delete_interceptors().is_empty() {
		RingBufferRowInterceptor::pre_delete(txn, ringbuffer, &evicted_ids)?;
	}
	if !evicted_ids.is_empty() && !txn.ringbuffer_row_post_delete_interceptors().is_empty() {
		RingBufferRowInterceptor::post_delete(txn, ringbuffer, &evicted_ids, &evicted_rows)?;
	}

	let written: Vec<EncodedBytes> = if txn.ringbuffer_row_pre_insert_interceptors().is_empty() {
		rows.to_vec()
	} else {
		let mut builders: Vec<_> =
			rows.iter().map(|bytes| EncodedRingBufferRow::from(bytes.clone()).thaw()).collect();
		RingBufferRowInterceptor::pre_insert(txn, ringbuffer, &mut builders)?;
		let written: Vec<EncodedBytes> = builders.into_iter().map(|builder| builder.freeze_bytes()).collect();
		if moved_partitions(ringbuffer, shape, partitions, &written)? {
			return Err(PartitionError::PartitionColumnChangedByHook {
				object: ObjectId::ringbuffer(ringbuffer.id),
			}
			.into());
		}
		written
	};

	let victims: Vec<(TaggedKey, EncodedBytes)> = evicted
		.iter()
		.enumerate()
		.filter_map(|(idx, victim)| {
			victim.as_ref().map(|victim| {
				(
					ringbuffer_key(ringbuffer, partitions.get(idx).copied(), victim.row),
					victim.bytes.clone(),
				)
			})
		})
		.collect();
	let written = {
		let mut dml = DmlTransaction::over(txn.transaction());
		let mut writer = RingWriter::new(&mut dml);
		if !victims.is_empty() {
			writer.delete(victims)?;
		}
		writer.insert(keys.into_iter().zip(written).map(|(key, row)| (key, row, SetPre::Absent)).collect())?
			.written
	};

	if !txn.ringbuffer_row_post_insert_interceptors().is_empty() {
		RingBufferRowInterceptor::post_insert(txn, ringbuffer, ids, &written)?;
	}

	let object = ObjectId::ringbuffer(ringbuffer.id);
	txn.touch_flow_object(object);
	if txn.wants_flow_diff(object) {
		txn.track_flow_change(build_ringbuffer_write_change(ringbuffer, shape, ids, &written, evicted)?);
	}

	Ok(written)
}

fn update_rows<T: TableDml>(
	txn: &mut T,
	ringbuffer: &RingBuffer,
	partitions: &[Partition],
	ids: &[RowNumber],
	rows: &[EncodedBytes],
	pres: &[EncodedBytes],
) -> Result<Vec<EncodedBytes>, ValueError> {
	assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
	assert_eq!(ids.len(), pres.len(), "ids/pres length mismatch");
	let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer.columns);

	let keys: Vec<TaggedKey> = ids
		.iter()
		.enumerate()
		.map(|(idx, &id)| ringbuffer_key(ringbuffer, partitions.get(idx).copied(), id))
		.collect();

	let posts: Vec<EncodedBytes> = if txn.ringbuffer_row_pre_update_interceptors().is_empty() {
		rows.to_vec()
	} else {
		let mut builders: Vec<_> =
			rows.iter().map(|bytes| EncodedRingBufferRow::from(bytes.clone()).thaw()).collect();
		RingBufferRowInterceptor::pre_update(txn, ringbuffer, ids, &mut builders)?;
		let posts: Vec<EncodedBytes> = builders.into_iter().map(|builder| builder.freeze_bytes()).collect();
		if moved_partitions(ringbuffer, &shape, partitions, &posts)? {
			return Err(PartitionError::ImmutablePartitionColumn {
				object: ObjectId::ringbuffer(ringbuffer.id),
			}
			.into());
		}
		posts
	};

	let posts = RingWriter::new(&mut DmlTransaction::over(txn.transaction()))
		.update(keys.into_iter().zip(posts).collect())?
		.written;

	if !txn.ringbuffer_row_post_update_interceptors().is_empty() {
		RingBufferRowInterceptor::post_update(txn, ringbuffer, ids, &posts, pres)?;
	}

	let object = ObjectId::ringbuffer(ringbuffer.id);
	txn.touch_flow_object(object);
	if txn.wants_flow_diff(object) {
		txn.track_flow_change(build_ringbuffer_update_change(ringbuffer, &shape, ids, pres, &posts)?);
	}

	Ok(posts)
}

fn remove_rows<T: TableDml>(
	txn: &mut T,
	ringbuffer: &RingBuffer,
	partitions: &[Partition],
	ids: &[RowNumber],
	displayed: &[EncodedBytes],
) -> Result<(), ValueError> {
	assert_eq!(ids.len(), displayed.len(), "ids/displayed length mismatch");
	if ids.is_empty() {
		return Ok(());
	}
	let keys: Vec<TaggedKey> = ids
		.iter()
		.enumerate()
		.map(|(idx, &id)| ringbuffer_key(ringbuffer, partitions.get(idx).copied(), id))
		.collect();

	let committed: Vec<Option<EncodedBytes>> =
		txn.get_committed(&keys)?.into_iter().map(|row| row.map(|v| v.bytes)).collect();
	let removed: Vec<EncodedBytes> = committed
		.iter()
		.zip(displayed)
		.map(|(committed, displayed)| committed.clone().unwrap_or_else(|| displayed.clone()))
		.collect();

	if !txn.ringbuffer_row_pre_delete_interceptors().is_empty() {
		RingBufferRowInterceptor::pre_delete(txn, ringbuffer, ids)?;
	}

	let removed = RingWriter::new(&mut DmlTransaction::over(txn.transaction()))
		.delete(keys.into_iter().zip(removed).collect())?
		.replaced;

	if !txn.ringbuffer_row_post_delete_interceptors().is_empty() {
		RingBufferRowInterceptor::post_delete(txn, ringbuffer, ids, &removed)?;
	}

	let object = ObjectId::ringbuffer(ringbuffer.id);
	txn.touch_flow_object(object);
	if txn.wants_flow_diff(object) {
		let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer.columns);
		txn.track_flow_change(build_ringbuffer_remove_change(ringbuffer, &shape, ids, &removed)?);
	}

	Ok(())
}

impl RingBufferOperations for CommandTransaction {
	fn write_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		write_rows(self, ringbuffer, shape, partitions, ids, rows, evicted)
	}

	fn update_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		update_rows(self, ringbuffer, partitions, ids, rows, pres)
	}

	fn remove_from_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError> {
		remove_rows(self, ringbuffer, partitions, ids, displayed)
	}
}

impl RingBufferOperations for AdminTransaction {
	fn write_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		write_rows(self, ringbuffer, shape, partitions, ids, rows, evicted)
	}

	fn update_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		update_rows(self, ringbuffer, partitions, ids, rows, pres)
	}

	fn remove_from_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError> {
		remove_rows(self, ringbuffer, partitions, ids, displayed)
	}
}

impl RingBufferOperations for Transaction<'_> {
	fn write_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		shape: &RowShape,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		evicted: &[Option<Evicted>],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		match self {
			Transaction::Command(txn) => {
				txn.write_ringbuffer(ringbuffer, shape, partitions, ids, rows, evicted)
			}
			Transaction::Admin(txn) => {
				txn.write_ringbuffer(ringbuffer, shape, partitions, ids, rows, evicted)
			}
			Transaction::Test(t) => {
				t.inner.write_ringbuffer(ringbuffer, shape, partitions, ids, rows, evicted)
			}
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn update_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		rows: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		match self {
			Transaction::Command(txn) => txn.update_ringbuffer(ringbuffer, partitions, ids, rows, pres),
			Transaction::Admin(txn) => txn.update_ringbuffer(ringbuffer, partitions, ids, rows, pres),
			Transaction::Test(t) => t.inner.update_ringbuffer(ringbuffer, partitions, ids, rows, pres),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}

	fn remove_from_ringbuffer(
		&mut self,
		ringbuffer: &RingBuffer,
		partitions: &[Partition],
		ids: &[RowNumber],
		displayed: &[EncodedBytes],
	) -> Result<(), ValueError> {
		match self {
			Transaction::Command(txn) => txn.remove_from_ringbuffer(ringbuffer, partitions, ids, displayed),
			Transaction::Admin(txn) => txn.remove_from_ringbuffer(ringbuffer, partitions, ids, displayed),
			Transaction::Test(t) => t.inner.remove_from_ringbuffer(ringbuffer, partitions, ids, displayed),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
		}
	}
}

#[cfg(test)]
mod tests;
