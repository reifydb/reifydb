// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;
#[cfg(reifydb_assertions)]
use std::slice;

use reifydb_codec::{
	key::{encode_u64_asc, encoded::EncodedKey},
	row::{
		layout::RowLayout,
		pod::EncodedPodRow,
		shape::{RowFamily, RowShape},
	},
};
use reifydb_core::{
	interface::{
		catalog::{
			flow::OperatorId,
			ringbuffer::{
				EvictionVisibility, RingBufferMetadata, decode_ringbuffer_metadata,
				encode_ringbuffer_metadata,
			},
			storage::StorageId,
			view::View,
		},
		resolved::view::ResolvedView,
	},
	key::{
		operator::{
			keyspace::ringbuffer::{
				PartitionedRingbufferEntry, PartitionedRingbufferEntryKey, PartitionedRingbufferMeta,
				PartitionedRingbufferMetaKey, PartitionedRingbufferTtlArm,
				PartitionedRingbufferTtlArmKey, RingbufferEntry, RingbufferEntryKey, RingbufferMeta,
				RingbufferMetaKey, RingbufferNextRow, RingbufferNextRowKey, RingbufferTtlArm,
				RingbufferTtlArmKey,
			},
			state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
		},
		ringbuffer::RingBufferMetadataKey,
		typed::direction::Asc,
	},
	partition::partition_col_indices,
	ring::{Evicted, MetadataWrite, Ring},
	row::row_shape_from_columns,
	state::typed::typed_key,
};
use reifydb_flow::{
	operator::sink::partition::forget_partition,
	txn::{FlowBatch, FlowGet},
	writer::ring::{RingMetadata, ring_row_encoded},
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, datetime::DateTime, duration::Duration, partition::Partition, row_number::RowNumber},
};

use crate::{
	operator::sink::ringbuffer_view::codec::{decode_u64, encode_u64},
	transaction::deferred::DeferredTransaction,
};

pub(crate) mod apply;
pub(crate) mod codec;
mod counters;
mod expiry;
mod sink;

const EXPIRY_WALK: usize = 64;

pub struct SinkRingBufferViewOperator {
	operator: OperatorId,
	view: ResolvedView,
	shape: RowShape,
	storage: StorageId,
	capacity: u64,
	ttl: Option<Duration>,
	ttl_eviction: EvictionVisibility,
	partition_indices: Vec<usize>,
	verified_partitions: HashMap<Partition, Vec<Value>>,
	runtime_context: RuntimeContext,
	input_layout: Option<RowLayout>,
}

struct Placed {
	row_idx: usize,
	partition: Option<Partition>,
	row: RowNumber,
	evicted: Option<Evicted>,
}

impl SinkRingBufferViewOperator {
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		operator: OperatorId,
		view: ResolvedView,
		capacity: u64,
		ttl: Option<Duration>,
		partition_by: Vec<String>,
		runtime_context: RuntimeContext,
	) -> Self {
		let partition_indices = partition_col_indices(view.def().columns(), &partition_by);
		let storage = view.def().storage_id();
		let shape = row_shape_from_columns(RowFamily::RingBuffer, view.def().columns());
		let View::RingBuffer(_) = view.def() else {
			panic!(
				"ring buffer view sink {:?} was built over a view that is not ring buffer backed",
				operator
			)
		};
		Self {
			operator,
			view,
			shape,
			storage,
			capacity,
			ttl,
			ttl_eviction: EvictionVisibility::Silent,
			partition_indices,
			verified_partitions: HashMap::new(),
			runtime_context,
			input_layout: None,
		}
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub fn with_ttl_eviction(mut self, ttl_eviction: EvictionVisibility) -> Self {
		self.ttl_eviction = ttl_eviction;
		self
	}

	#[inline]
	fn is_partitioned(&self) -> bool {
		!self.partition_indices.is_empty()
	}

	#[inline]
	fn rb_key(&self, rn: RowNumber, partition: Option<Partition>) -> EncodedKey {
		ring_row_encoded(self.storage, partition, rn)
	}

	fn meta_key(&self, partition: Option<Partition>) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRingbufferMeta>(
				GroupId::ROOT,
				&PartitionedRingbufferMetaKey {
					partition: Asc(partition),
				},
			),
			None => typed_key::<RingbufferMeta>(GroupId::ROOT, &RingbufferMetaKey {}),
		}
	}

	#[cfg(reifydb_assertions)]
	fn read_meta_mirror(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
	) -> Result<Option<RingBufferMetadata>, ValueError> {
		let key = self.meta_key(partition);
		let Some(row) = self.state_get(txn, slice::from_ref(&key))?.pop().flatten() else {
			return Ok(None);
		};
		Ok(Some(decode_ringbuffer_metadata(&EncodedPodRow::new(row.body()))?))
	}

	fn write_meta_mirror(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		metadata: &RingBufferMetadata,
	) -> Result<(), ValueError> {
		let key = self.meta_key(partition);
		let row = EncodedPodRow::new(encode_ringbuffer_metadata(metadata).as_slice());
		self.state_set(txn, vec![(key, row)])
	}

	#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
	fn assert_mirrors_mvcc(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		mvcc: &EncodedKey,
	) -> Result<(), ValueError> {
		reifydb_assertions! {
			let mirrored = self.read_meta_mirror(txn, partition)?;
			let stored = txn.get(slice::from_ref(mvcc))?.pop().flatten().map(|row| decode_ringbuffer_metadata(EncodedPodRow::view(&row))).transpose()?;
			assert_eq!(
				mirrored, stored,
				"the ringbuffer metadata mirror and its mvcc row disagree right after a write; the \
				 mirror is what replay reads, so any drift hands catch-up different metadata than the \
				 live run wrote and the operator state forward map diverges silently"
			);
		}
		Ok(())
	}

	fn read_metadata(
		&self,
		txn: &mut DeferredTransaction,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		let mirrors: Vec<GroupStateKey> =
			partitions.iter().map(|partition| self.meta_key(*partition)).collect();
		let mut found: Vec<Option<RingBufferMetadata>> = self
			.state_get(txn, &mirrors)?
			.into_iter()
			.map(|row| {
				row.map(|row| decode_ringbuffer_metadata(&EncodedPodRow::new(row.body()))).transpose()
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let misses: Vec<usize> = (0..partitions.len()).filter(|&index| found[index].is_none()).collect();
		if misses.is_empty() {
			return Ok(found);
		}
		let keys: Vec<EncodedKey> = misses
			.iter()
			.map(|&index| RingBufferMetadataKey::encoded_of(self.storage, partitions[index]))
			.collect();
		for (index, row) in misses.into_iter().zip(txn.get(&keys)?) {
			let Some(row) = row else {
				continue;
			};
			let metadata = decode_ringbuffer_metadata(EncodedPodRow::view(&row))?;
			self.write_meta_mirror(txn, partitions[index], &metadata)?;
			found[index] = Some(metadata);
		}
		Ok(found)
	}

	fn write_metadata(
		&self,
		txn: &mut DeferredTransaction,
		entries: &[(Option<Partition>, RingBufferMetadata)],
	) -> Result<(), ValueError> {
		if entries.is_empty() {
			return Ok(());
		}
		let keys: Vec<EncodedKey> = entries
			.iter()
			.map(|(partition, _)| RingBufferMetadataKey::encoded_of(self.storage, *partition))
			.collect();
		let rows =
			entries.iter().map(|(_, metadata)| encode_ringbuffer_metadata(metadata).into_bytes()).collect();
		txn.set(keys.clone(), rows)?;
		let mirrors = entries
			.iter()
			.map(|(partition, metadata)| {
				(
					self.meta_key(*partition),
					EncodedPodRow::new(encode_ringbuffer_metadata(metadata).as_slice()),
				)
			})
			.collect();
		self.state_set(txn, mirrors)?;
		for ((partition, _), key) in entries.iter().zip(&keys) {
			self.assert_mirrors_mvcc(txn, *partition, key)?;
		}
		Ok(())
	}

	fn remove_metadata(
		&self,
		txn: &mut DeferredTransaction,
		partitions: &[Option<Partition>],
	) -> Result<(), ValueError> {
		if partitions.is_empty() {
			return Ok(());
		}
		let keys: Vec<EncodedKey> = partitions
			.iter()
			.map(|partition| RingBufferMetadataKey::encoded_of(self.storage, *partition))
			.collect();
		txn.remove(keys.clone())?;
		let mirrors: Vec<GroupStateKey> =
			partitions.iter().map(|partition| self.meta_key(*partition)).collect();
		self.state_remove(txn, &mirrors)?;
		for (partition, key) in partitions.iter().zip(&keys) {
			self.assert_mirrors_mvcc(txn, *partition, key)?;
		}
		Ok(())
	}

	fn save_ring(&mut self, txn: &mut DeferredTransaction, ring: &Ring) -> Result<(), ValueError> {
		RingMetadata::new(txn, self.storage).save(self, ring)?;
		for write in ring.writes() {
			if let MetadataWrite::Remove(Some(partition)) = write {
				forget_partition(txn, self.storage.into(), partition, &mut self.verified_partitions)?;
			}
		}
		Ok(())
	}

	fn next_row_key(&self) -> GroupStateKey {
		typed_key::<RingbufferNextRow>(GroupId::ROOT, &RingbufferNextRowKey {})
	}

	fn read_next_row(&self, txn: &mut DeferredTransaction) -> Result<u64, ValueError> {
		match self.state_get(txn, &[self.next_row_key()])?.pop().flatten() {
			Some(row) => decode_u64(&row, "RingBufferNextRow"),
			None => Ok(1),
		}
	}

	fn write_next_row(&self, txn: &mut DeferredTransaction, next_row: u64) -> Result<(), ValueError> {
		self.state_set(txn, vec![(self.next_row_key(), encode_u64(next_row, "RingBufferNextRow")?)])
	}

	fn forward_key(&self, source_rn: RowNumber) -> GroupStateKey {
		OperatorStateKey::inner_encoded(
			GroupId::ROOT,
			KeyspaceId::RINGBUFFER_FORWARD,
			encode_u64_asc(source_rn.0),
		)
	}

	fn forwards(
		&self,
		txn: &mut DeferredTransaction,
		source_rns: &[RowNumber],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		let keys: Vec<GroupStateKey> = source_rns.iter().map(|rn| self.forward_key(*rn)).collect();
		self.state_get(txn, &keys)?
			.into_iter()
			.map(|row| row.map(|row| decode_u64(&row, "RingBufferForward").map(RowNumber)).transpose())
			.collect()
	}

	fn row_entry_key(&self, partition: Option<Partition>, storage_rn: RowNumber) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRingbufferEntry>(
				GroupId::ROOT,
				&PartitionedRingbufferEntryKey {
					partition: Asc(partition),
					row: Asc(storage_rn),
				},
			),
			None => typed_key::<RingbufferEntry>(
				GroupId::ROOT,
				&RingbufferEntryKey {
					row: Asc(storage_rn),
				},
			),
		}
	}

	fn arm_key(&self, partition: Option<Partition>) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRingbufferTtlArm>(
				GroupId::ROOT,
				&PartitionedRingbufferTtlArmKey {
					partition: Asc(partition),
				},
			),
			None => typed_key::<RingbufferTtlArm>(GroupId::ROOT, &RingbufferTtlArmKey {}),
		}
	}

	fn expires_at(&self, time: Option<DateTime>) -> Option<i64> {
		let ttl = self.ttl?;
		let time = time?;
		let ttl_ms = ttl.milliseconds().ok()?;
		Some(time.to_millis().saturating_add(ttl_ms))
	}

	fn row_sources(
		&self,
		txn: &mut DeferredTransaction,
		rows: &[(Option<Partition>, RowNumber)],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		let keys: Vec<GroupStateKey> =
			rows.iter().map(|(partition, rn)| self.row_entry_key(*partition, *rn)).collect();
		self.state_get(txn, &keys)?
			.into_iter()
			.map(|row| row.map(|row| decode_u64(&row, "RingBufferRowEntry").map(RowNumber)).transpose())
			.collect()
	}

	fn release_rows(
		&self,
		txn: &mut DeferredTransaction,
		rows: &[(Option<Partition>, RowNumber)],
		removes: &mut Vec<GroupStateKey>,
	) -> Result<(), ValueError> {
		for (&(partition, rn), source) in rows.iter().zip(self.row_sources(txn, rows)?) {
			if let Some(source) = source {
				removes.push(self.forward_key(source));
			}
			removes.push(self.row_entry_key(partition, rn));
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
