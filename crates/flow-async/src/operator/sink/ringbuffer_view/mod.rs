// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;
#[cfg(reifydb_assertions)]
use std::slice;

use reifydb_codec::{
	key::{encode_u64_asc, encoded::EncodedKey},
	row::{
		bytes::EncodedBytes,
		layout::RowLayout,
		pod::EncodedPodRow,
		shape::{RowFamily, RowShape},
		view::{Row, RowBase, RowSlot},
	},
};
use reifydb_core::{
	interface::{
		catalog::{
			flow::OperatorId,
			partition::PartitionColumn,
			ringbuffer::{RingBufferMetadata, decode_ringbuffer_metadata, encode_ringbuffer_metadata},
			storage::StorageId,
			view::View,
		},
		resolved::view::ResolvedView,
	},
	key::{
		operator::{
			keyspace::ringbuffer::{
				PartitionedRingbufferEntry, PartitionedRingbufferEntryKey, PartitionedRingbufferMeta,
				PartitionedRingbufferMetaKey, RingbufferEntry, RingbufferEntryKey, RingbufferMeta,
				RingbufferMetaKey, RingbufferNextRow, RingbufferNextRowKey,
			},
			state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
		},
		ringbuffer::RingBufferMetadataKey,
		typed::direction::Asc,
	},
	partition::layout::PartitionLayout,
	ring::{Evicted, MetadataWrite, Ring},
	row::row_shape_from_columns,
	state::typed::typed_key,
};
use reifydb_flow::{
	operator::sink::{SinkPlan, partition::forget_partition, table::dictionary::KnownIds},
	txn::{FlowBatch, FlowGet},
	writer::ring::{RingMetadata, ring_row_encoded},
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value, partition::Partition, row_number::RowNumber, system_columns::SystemColumn, value_type::ValueType,
	},
};
use smallvec::{SmallVec, smallvec};

use crate::{
	operator::sink::{
		ringbuffer_view::codec::{decode_u64, encode_u64},
		row_ttl::RowTtl,
	},
	transaction::deferred::DeferredTransaction,
};

pub(crate) mod codec;
mod counters;
mod delete;
mod expiry;
mod insert;
mod sink;
mod update;

pub struct SinkRingBufferViewOperator {
	operator: OperatorId,
	view: ResolvedView,
	shape: RowShape,
	storage: StorageId,
	capacity: u64,
	row_ttl: Option<RowTtl>,
	partition_layout: PartitionLayout,
	verified_partitions: HashSet<Partition>,
	known_ids: KnownIds,
	plan: Option<SinkPlan>,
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
		partition_by: Vec<PartitionColumn>,
		runtime_context: RuntimeContext,
	) -> Self {
		let partition_layout = PartitionLayout::of(view.def().columns(), &partition_by);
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
			row_ttl: None,
			partition_layout,
			verified_partitions: HashSet::new(),
			known_ids: KnownIds::default(),
			plan: None,
			runtime_context,
			input_layout: None,
		}
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub fn with_row_ttl(mut self, row_ttl: RowTtl) -> Self {
		self.row_ttl = Some(row_ttl);
		self
	}

	#[inline]
	fn is_partitioned(&self) -> bool {
		!self.partition_layout.indices().is_empty()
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
			partitions.iter().map(|partition| self.meta_key(partition.clone())).collect();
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
			.map(|&index| RingBufferMetadataKey::encoded_of(self.storage, partitions[index].clone()))
			.collect();
		for (index, row) in misses.into_iter().zip(txn.get(&keys)?) {
			let Some(row) = row else {
				continue;
			};
			let metadata = decode_ringbuffer_metadata(EncodedPodRow::view(&row))?;
			self.write_meta_mirror(txn, partitions[index].clone(), &metadata)?;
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
			.map(|(partition, _)| RingBufferMetadataKey::encoded_of(self.storage, partition.clone()))
			.collect();
		let rows =
			entries.iter().map(|(_, metadata)| encode_ringbuffer_metadata(metadata).into_bytes()).collect();
		txn.set(keys.clone(), rows)?;
		let mirrors = entries
			.iter()
			.map(|(partition, metadata)| {
				(
					self.meta_key(partition.clone()),
					EncodedPodRow::new(encode_ringbuffer_metadata(metadata).as_slice()),
				)
			})
			.collect();
		self.state_set(txn, mirrors)?;
		for ((partition, _), key) in entries.iter().zip(&keys) {
			self.assert_mirrors_mvcc(txn, partition.clone(), key)?;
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
			.map(|partition| RingBufferMetadataKey::encoded_of(self.storage, partition.clone()))
			.collect();
		txn.remove(keys.clone())?;
		let mirrors: Vec<GroupStateKey> =
			partitions.iter().map(|partition| self.meta_key(partition.clone())).collect();
		self.state_remove(txn, &mirrors)?;
		for (partition, key) in partitions.iter().zip(&keys) {
			self.assert_mirrors_mvcc(txn, partition.clone(), key)?;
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

	fn row_sources(
		&self,
		txn: &mut DeferredTransaction,
		rows: &[(Option<Partition>, RowNumber)],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		let keys: Vec<GroupStateKey> =
			rows.iter().map(|(partition, rn)| self.row_entry_key(partition.clone(), *rn)).collect();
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
		for ((partition, rn), source) in rows.iter().zip(self.row_sources(txn, rows)?) {
			if let Some(source) = source {
				removes.push(self.forward_key(source));
			}
			removes.push(self.row_entry_key(partition.clone(), *rn));
		}
		Ok(())
	}
}

pub(crate) fn stored_rows(
	layout: &RowLayout,
	shape: &RowShape,
	row_numbers: &[RowNumber],
	bytes: &[EncodedBytes],
) -> Vec<Row> {
	let mut overlay: Vec<(usize, Option<ValueType>)> = layout
		.columns()
		.iter()
		.filter_map(|column| match column.slot {
			RowSlot::Overlay(index) => Some((
				usize::from(index),
				match column.name == SystemColumn::RowNumbers.name() {
					true => None,
					false => Some(column.field_type.value_type.clone()),
				},
			)),
			_ => None,
		})
		.collect();
	overlay.sort_by_key(|(index, _)| *index);
	row_numbers
		.iter()
		.zip(bytes)
		.map(|(row_number, bytes)| {
			let values: SmallVec<[Value; 2]> = overlay
				.iter()
				.map(|(_, value_type)| match value_type {
					None => Value::Uint64(row_number.0),
					Some(value_type) => Value::none_of(value_type.clone()),
				})
				.collect();
			Row::new(smallvec![RowBase::new(bytes.clone(), shape.clone(), *row_number)], values)
		})
		.collect()
}

#[cfg(test)]
mod tests;
