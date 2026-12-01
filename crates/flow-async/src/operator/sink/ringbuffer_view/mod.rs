// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use std::slice;
use std::{
	collections::{HashMap, HashSet},
	mem::take,
};

use arrow_array::RecordBatch;
use indexmap::IndexSet;
use reifydb_codec::{
	key::{encode_u64_asc, encoded::EncodedKey},
	row::{
		bytes::EncodedBytes,
		operator::state::{decode, encode},
		pod::EncodedPodRow,
		ringbuffer::EncodedRingBufferRow,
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
		change::{Change, Diff, Diffs},
		flow::OperatorCapability,
		resolved::ResolvedView,
	},
	internal_err,
	key::{
		operator::{
			keyspace::ringbuffer::{
				PartitionedRingbufferEntry, PartitionedRingbufferEntryKey, PartitionedRingbufferMeta,
				PartitionedRingbufferMetaKey, PartitionedRingbufferTtlArm,
				PartitionedRingbufferTtlArmKey, RingbufferEntry, RingbufferEntryKey, RingbufferMeta,
				RingbufferMetaKey, RingbufferNextRow, RingbufferNextRowKey, RingbufferTtlArm,
				RingbufferTtlArmKey,
			},
			state::{GroupId, GroupStateKey, KeyspaceId, OperatorStateKey},
		},
		ringbuffer::RingBufferMetadataKey,
		typed::direction::Asc,
	},
	partition::partition_col_indices,
	ring::{Evicted, Ring, oldest},
	row::row_shape_from_columns,
	state::{timer::TimerKind, typed::typed_key},
	value::batch::{from_encoded_bytes, take_rows},
};
use reifydb_flow::{
	operator::{
		sink::{
			SourceRowEncoder, coerce_columns,
			partition::{partition_batch, resolve_partitions_flow},
			shape_field_columns,
			table::{
				dictionary_encode_view_columns, dictionary_lookup_partition_columns,
				dictionary_lookup_view_columns,
			},
		},
		source::decode_change_keeping,
	},
	txn::{Emit, FlowBatch, FlowGet},
	writer::ring::{FlowRingWriter, RingAdapter, RingCounters, RingMetadata, ring_row_encoded},
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		datetime::DateTime,
		duration::Duration,
		partition::Partition,
		row_number::RowNumber,
		system_columns::{created_at, require_row_numbers, sequences},
	},
};

use super::DurableSink;
use crate::{
	error::FlowAsyncError,
	operator::{TimedOutput, join::column::JoinedColumnsBuilder},
	timer::{Timer, extension::TimerExtension},
	transaction::{FlowTransaction, deferred::DeferredTransaction, state::StateExtension},
};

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
		}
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

	fn save_ring(&self, txn: &mut DeferredTransaction, ring: &Ring) -> Result<(), ValueError> {
		RingMetadata::new(txn, self.storage).save(self, ring)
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

impl RingCounters<DeferredTransaction> for SinkRingBufferViewOperator {
	fn metadata(
		&self,
		txn: &mut DeferredTransaction,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		self.read_metadata(txn, partitions)
	}

	fn reserve(&self, txn: &mut DeferredTransaction, batch_count: u64) -> Result<u64, ValueError> {
		let base = self.read_next_row(txn)?;
		self.write_next_row(txn, base + batch_count)?;
		Ok(base)
	}

	fn save_metadata(
		&self,
		txn: &mut DeferredTransaction,
		entries: &[(Option<Partition>, RingBufferMetadata)],
	) -> Result<(), ValueError> {
		self.write_metadata(txn, entries)
	}

	fn remove_metadata(
		&self,
		txn: &mut DeferredTransaction,
		partitions: &[Option<Partition>],
	) -> Result<(), ValueError> {
		SinkRingBufferViewOperator::remove_metadata(self, txn, partitions)
	}
}

pub(super) fn encode_u64(value: u64, state: &'static str) -> Result<EncodedPodRow, ValueError> {
	encode(&value).map_err(|e| {
		ValueError::from(FlowAsyncError::Encode {
			state,
			cause: e.to_string(),
		})
	})
}

pub(super) fn decode_u64(row: &EncodedPodRow, state: &'static str) -> Result<u64, ValueError> {
	decode(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state,
			cause: e.to_string(),
		})
	})
}

fn encode_i64(value: i64, state: &'static str) -> Result<EncodedPodRow, ValueError> {
	encode(&value).map_err(|e| {
		ValueError::from(FlowAsyncError::Encode {
			state,
			cause: e.to_string(),
		})
	})
}

fn decode_i64(row: &EncodedPodRow, state: &'static str) -> Result<i64, ValueError> {
	decode(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state,
			cause: e.to_string(),
		})
	})
}

fn sequence_ordered_runs(batches: &[RecordBatch]) -> Result<Vec<RecordBatch>, ValueError> {
	let mut by_sequence: Vec<Vec<u64>> = Vec::with_capacity(batches.len());
	for batch in batches {
		by_sequence.push(sequences(batch)?.to_vec());
	}
	let keyed = match by_sequence.iter().zip(batches).all(|(keys, batch)| keys.len() == batch.num_rows()) {
		true => by_sequence,
		false => {
			let mut by_row = Vec::with_capacity(batches.len());
			for batch in batches {
				by_row.push(require_row_numbers(batch)?.iter().map(|row| row.0).collect::<Vec<u64>>());
			}
			by_row
		}
	};
	let mut rows: Vec<(u64, usize, usize)> = Vec::new();
	for (batch_idx, keys) in keyed.iter().enumerate() {
		rows.extend(keys.iter().enumerate().map(|(row_idx, &key)| (key, batch_idx, row_idx)));
	}
	rows.sort_by_key(|&(key, _, _)| key);
	let mut runs = Vec::new();
	let mut start = 0;
	while start < rows.len() {
		let batch_idx = rows[start].1;
		let end = rows[start..]
			.iter()
			.position(|&(_, idx, _)| idx != batch_idx)
			.map_or(rows.len(), |len| start + len);
		let picks: Vec<usize> = rows[start..end].iter().map(|&(_, _, row_idx)| row_idx).collect();
		runs.push(take_rows(&batches[batch_idx], &picks)?);
		start = end;
	}
	Ok(runs)
}

fn with_sequence(bytes: EncodedBytes, sequence: u64) -> EncodedBytes {
	let mut row = EncodedRingBufferRow::from(bytes).thaw();
	row.set_sequence(sequence);
	row.freeze().into_bytes()
}

impl SinkRingBufferViewOperator {
	fn state_get(
		&self,
		txn: &mut DeferredTransaction,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		txn.state_get(self.operator, keys)
	}

	fn state_set(
		&self,
		txn: &mut DeferredTransaction,
		rows: Vec<(GroupStateKey, EncodedPodRow)>,
	) -> Result<(), ValueError> {
		if rows.is_empty() {
			return Ok(());
		}
		txn.state_set(self.operator, rows)
	}

	fn state_remove(&self, txn: &mut DeferredTransaction, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		if keys.is_empty() {
			return Ok(());
		}
		txn.state_remove(self.operator, keys)
	}
}

impl DurableSink for SinkRingBufferViewOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		let change = decode_change_keeping(txn, change, self.view.def().columns())?;
		let resolved = self.view.clone();
		let view = resolved.def();
		let mut ring = Ring::new(self.capacity);
		let mut touched: IndexSet<Option<Partition>> = IndexSet::new();
		let mut inserts: Vec<RecordBatch> = Vec::new();

		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => inserts.push(post.clone()),
				Diff::Update {
					pre,
					post,
					..
				} => {
					self.flush_inserts(txn, view, &mut ring, &mut inserts, &mut touched)?;
					let mut replaced = self.partition_moves(txn, view, pre, post)?;
					replaced.sort_unstable();
					replaced.dedup();
					let kept: Vec<usize> = (0..post.num_rows())
						.filter(|row_idx| !replaced.contains(row_idx))
						.collect();
					if replaced.is_empty() {
						self.apply_ringbuffer_update(txn, view, pre, post, &mut touched)?;
					} else {
						self.apply_ringbuffer_update(
							txn,
							view,
							&JoinedColumnsBuilder::retain_rows(pre, &kept)?,
							&JoinedColumnsBuilder::retain_rows(post, &kept)?,
							&mut touched,
						)?;
						self.apply_ringbuffer_remove(
							txn,
							view,
							&mut ring,
							&JoinedColumnsBuilder::retain_rows(pre, &replaced)?,
							&mut touched,
						)?;
						inserts.push(JoinedColumnsBuilder::retain_rows(post, &replaced)?);
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					self.flush_inserts(txn, view, &mut ring, &mut inserts, &mut touched)?;
					self.apply_ringbuffer_remove(txn, view, &mut ring, pre, &mut touched)?
				}
			}
		}
		for run in sequence_ordered_runs(&inserts)? {
			self.apply_ringbuffer_insert(txn, view, &mut ring, &run, &mut touched)?;
		}

		self.save_ring(txn, &ring)?;
		let touched: Vec<Option<Partition>> = touched.into_iter().collect();
		self.sync_row_ttl_timer(txn, &touched)?;

		Ok(Change::from_flow(self.operator, change.version, Vec::new(), change.changed_at))
	}

	fn on_timer(&mut self, txn: &mut DeferredTransaction, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		if timer.kind != TimerKind::RowTtl || self.ttl.is_none() {
			return Ok(None);
		}
		let partition = self.timer_partition(&timer.key)?;

		let evicted_any = self.evict_due(txn, partition, timer.due.to_millis())?;
		self.sync_row_ttl_timer(txn, &[partition])?;

		if evicted_any {
			return Ok(Some(TimedOutput::new(Diffs::new(), timer.due)));
		}
		Ok(None)
	}
}

impl SinkRingBufferViewOperator {
	fn timer_key(&self, partition: Option<Partition>) -> EncodedKey {
		RingBufferMetadataKey::encoded_of(self.storage, partition)
	}

	fn timer_partition(&self, key: &EncodedKey) -> Result<Option<Partition>, ValueError> {
		RingBufferMetadataKey::decode(key).and_then(|decoded| decoded.partition()).ok_or_else(|| {
			ValueError::from(FlowAsyncError::Decode {
				state: "RingBufferMetadataKey",
				cause: "a RowTtl timer key must decode as ring buffer metadata".to_string(),
			})
		})
	}

	fn read_armed(
		&self,
		txn: &mut DeferredTransaction,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<i64>>, ValueError> {
		let keys: Vec<GroupStateKey> = partitions.iter().map(|&partition| self.arm_key(partition)).collect();
		self.state_get(txn, &keys)?
			.into_iter()
			.map(|row| match row {
				Some(row) => Ok(Some(decode_i64(&row, "RingBufferTtlArm")?)),
				None => Ok(None),
			})
			.collect()
	}

	fn earliest_expiry(
		&self,
		txn: &mut DeferredTransaction,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<i64>>, ValueError> {
		let mut store = RingAdapter {
			txn,
			counters: self,
			storage: self.storage,
		};
		Ok(oldest(&mut store, partitions)?
			.into_iter()
			.map(|head| {
				head.and_then(|(_, bytes)| self.expires_at(EncodedRingBufferRow::view(&bytes).time()))
			})
			.collect())
	}

	fn sync_row_ttl_timer(
		&self,
		txn: &mut DeferredTransaction,
		partitions: &[Option<Partition>],
	) -> Result<(), ValueError> {
		if self.ttl.is_none() || partitions.is_empty() {
			return Ok(());
		}
		let armed = self.read_armed(txn, partitions)?;
		let earliest = self.earliest_expiry(txn, partitions)?;
		let mut sets: Vec<(GroupStateKey, EncodedPodRow)> = Vec::new();
		let mut removes: Vec<GroupStateKey> = Vec::new();
		for ((&partition, armed), earliest) in partitions.iter().zip(armed).zip(earliest) {
			if armed == earliest {
				continue;
			}
			let key = self.timer_key(partition);
			if let Some(at) = armed {
				txn.disarm_timer(
					self.operator,
					&Timer {
						due: DateTime::from_millis(at),
						kind: TimerKind::RowTtl,
						key: key.clone(),
					},
				)?;
			}
			let arm_key = self.arm_key(partition);
			match earliest {
				Some(at) => {
					txn.arm_timer(
						self.operator,
						&Timer {
							due: DateTime::from_millis(at),
							kind: TimerKind::RowTtl,
							key,
						},
					)?;
					sets.push((arm_key, encode_i64(at, "RingBufferTtlArm")?));
				}
				None => removes.push(arm_key),
			}
		}
		self.state_set(txn, sets)?;
		self.state_remove(txn, &removes)
	}

	fn evict_due(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		at: i64,
	) -> Result<bool, ValueError> {
		let Some(ttl_ms) = self.ttl.and_then(|ttl| ttl.milliseconds().ok()) else {
			return Ok(false);
		};
		let cutoff = DateTime::from_millis(at.saturating_sub(ttl_ms).saturating_add(1));
		let mut ring = Ring::new(self.capacity);
		let expired = {
			let mut store = RingAdapter {
				txn: &mut *txn,
				counters: self,
				storage: self.storage,
			};
			ring.expire(&mut store, partition, cutoff, EXPIRY_WALK)?
		};
		if expired.is_empty() {
			return Ok(false);
		}

		let rows: Vec<(Option<Partition>, RowNumber)> =
			expired.iter().map(|(rn, _)| (partition, *rn)).collect();
		let mut removes = Vec::with_capacity(rows.len() * 2);
		self.release_rows(txn, &rows, &mut removes)?;
		self.state_remove(txn, &removes)?;
		let keys: Vec<EncodedKey> = expired.iter().map(|(rn, _)| self.rb_key(*rn, partition)).collect();
		match self.ttl_eviction {
			EvictionVisibility::Visible => txn.remove(keys)?,
			EvictionVisibility::Silent => txn.remove_unobserved(keys)?,
		}
		self.save_ring(txn, &ring)?;
		Ok(true)
	}

	fn partition_groups(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		source: &RecordBatch,
	) -> Result<Vec<(Option<Partition>, Vec<usize>)>, ValueError> {
		if !self.is_partitioned() {
			return Ok(vec![(None, (0..source.num_rows()).collect())]);
		}
		let parts = partition_batch(view, &self.partition_indices, source)?;
		resolve_partitions_flow(txn, self.storage.into(), &parts.distinct, &mut self.verified_partitions)?;
		let mut groups: Vec<(Option<Partition>, Vec<usize>)> =
			parts.distinct.iter().map(|(partition, _)| (Some(*partition), Vec::new())).collect();
		let index: HashMap<Partition, usize> =
			parts.distinct.iter().enumerate().map(|(group, (partition, _))| (*partition, group)).collect();
		for (row_idx, partition) in parts.rows.iter().enumerate() {
			groups[index[partition]].1.push(row_idx);
		}
		Ok(groups)
	}

	fn flush_inserts(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		ring: &mut Ring,
		inserts: &mut Vec<RecordBatch>,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		for run in sequence_ordered_runs(&take(inserts))? {
			self.apply_ringbuffer_insert(txn, view, ring, &run, touched)?;
		}
		Ok(())
	}

	#[inline]
	fn apply_ringbuffer_insert(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		ring: &mut Ring,
		post: &RecordBatch,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		if post.num_rows() == 0 {
			return Ok(());
		}
		let coerced = coerce_columns(post, view.columns(), &self.runtime_context)?;
		let dict_encoded = dictionary_encode_view_columns(txn, view, &coerced)?;
		let source = dict_encoded.as_ref().unwrap_or(&coerced);
		let field_columns = shape_field_columns(source, &self.shape);
		let encoder = SourceRowEncoder::new(source, &self.shape, &field_columns)?;
		let row_numbers = require_row_numbers(source)?;
		let encoded = encoder.encode_all()?;

		let first = RingMetadata::new(&mut *txn, self.storage).reserve(&*self, source.num_rows())?;
		let mut placed: Vec<Placed> = Vec::with_capacity(source.num_rows());
		let groups = self.partition_groups(txn, view, source)?;
		let kept: Vec<(Option<Partition>, &[usize])> = groups
			.iter()
			.map(|(partition, rows)| {
				(*partition, &rows[rows.len().saturating_sub(self.capacity as usize)..])
			})
			.collect();
		let requests: Vec<(Option<Partition>, Vec<RowNumber>)> = kept
			.iter()
			.map(|(partition, rows)| {
				(*partition, rows.iter().map(|&row_idx| RowNumber(first + row_idx as u64)).collect())
			})
			.collect();
		let placements = RingMetadata::new(&mut *txn, self.storage).place(&*self, ring, &requests)?;
		for ((partition, kept), placements) in kept.into_iter().zip(placements) {
			touched.insert(partition);
			for (&row_idx, placement) in kept.iter().zip(placements) {
				placed.push(Placed {
					row_idx,
					partition,
					row: placement.row,
					evicted: placement.evicted,
				});
			}
		}

		let victims: Vec<(Option<Partition>, RowNumber)> = placed
			.iter()
			.filter_map(|placed| placed.evicted.as_ref().map(|evicted| (placed.partition, evicted.row)))
			.collect();
		let mut removes = Vec::with_capacity(victims.len() * 2);
		self.release_rows(txn, &victims, &mut removes)?;
		self.state_remove(txn, &removes)?;
		if !victims.is_empty() {
			let victim_keys = victims.iter().map(|&(partition, row)| self.rb_key(row, partition)).collect();
			FlowRingWriter::new(&mut *txn).delete(victim_keys)?;
		}

		let mut sets: Vec<(GroupStateKey, EncodedPodRow)> = Vec::with_capacity(placed.len() * 2);
		let mut row_keys: Vec<EncodedKey> = Vec::with_capacity(placed.len());
		let mut values: Vec<EncodedBytes> = Vec::with_capacity(placed.len());
		let mut fresh: Vec<usize> = Vec::new();
		let mut evicting: Vec<usize> = Vec::new();
		let mut victim_rows: Vec<RowNumber> = Vec::new();
		let mut evicted_rows: Vec<EncodedBytes> = Vec::new();
		for placed in placed {
			let source_rn = row_numbers[placed.row_idx];
			sets.push((self.forward_key(source_rn), encode_u64(placed.row.0, "RingBufferForward")?));
			sets.push((
				self.row_entry_key(placed.partition, placed.row),
				encode_u64(source_rn.0, "RingBufferRowEntry")?,
			));
			row_keys.push(self.rb_key(placed.row, placed.partition));
			values.push(with_sequence(encoded[placed.row_idx].clone(), placed.row.0));
			match placed.evicted {
				Some(evicted) => {
					evicting.push(placed.row_idx);
					victim_rows.push(evicted.row);
					evicted_rows.push(evicted.bytes);
				}
				None => fresh.push(placed.row_idx),
			}
		}
		self.state_set(txn, sets)?;
		FlowRingWriter::new(&mut *txn).insert(row_keys, values)?;

		if !fresh.is_empty() {
			txn.emit(view.id(), Diff::insert(JoinedColumnsBuilder::retain_rows(&coerced, &fresh)?))?;
		}
		if !evicting.is_empty() {
			txn.emit(
				view.id(),
				Diff::remove(from_encoded_bytes(&self.shape, &victim_rows, &evicted_rows)?),
			)?;
			txn.emit(view.id(), Diff::insert(JoinedColumnsBuilder::retain_rows(&coerced, &evicting)?))?;
		}
		Ok(())
	}

	#[inline]
	fn apply_ringbuffer_update(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		pre: &RecordBatch,
		post: &RecordBatch,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		if pre.num_rows() != post.num_rows() {
			return internal_err!(
				"ringbuffer update has {} pre rows but {} post rows",
				pre.num_rows(),
				post.num_rows()
			);
		}
		if post.num_rows() == 0 {
			return Ok(());
		}
		let coerced_pre = coerce_columns(pre, view.columns(), &self.runtime_context)?;
		let coerced_post = coerce_columns(post, view.columns(), &self.runtime_context)?;
		let dict_pre = if self.is_partitioned() {
			dictionary_lookup_partition_columns(txn, view, &self.partition_indices, &coerced_pre)?
		} else {
			None
		};
		let dict_post = dictionary_encode_view_columns(txn, view, &coerced_post)?;
		let source_pre = dict_pre.as_ref().unwrap_or(&coerced_pre);
		let source_post = dict_post.as_ref().unwrap_or(&coerced_post);
		let pre_row_numbers = require_row_numbers(source_pre)?;
		let post_partitions: Option<Vec<Partition>> = if self.is_partitioned() {
			let post_parts = partition_batch(view, &self.partition_indices, source_post)?;
			resolve_partitions_flow(
				txn,
				self.storage.into(),
				&post_parts.distinct,
				&mut self.verified_partitions,
			)?;
			Some(post_parts.rows)
		} else {
			None
		};

		let mut applied: Vec<usize> = Vec::with_capacity(post.num_rows());
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(post.num_rows());
		for (row_idx, forward) in self.forwards(txn, pre_row_numbers)?.into_iter().enumerate() {
			let partition = post_partitions.as_ref().map(|partitions| partitions[row_idx]);
			touched.insert(partition);
			let Some(storage_rn) = forward else {
				continue;
			};
			keys.push(self.rb_key(storage_rn, partition));
			applied.push(row_idx);
		}
		let stored = txn.get(&keys)?;
		let mut created = created_at(source_post)?.to_vec();
		let mut sequences: Vec<u64> = Vec::with_capacity(applied.len());
		for (&row_idx, row) in applied.iter().zip(&stored) {
			let row = row.as_ref().map(EncodedRingBufferRow::view);
			if let (Some(stamp), Some(slot)) =
				(row.map(|row| row.created_at()).filter(|c| !c.is_epoch()), created.get_mut(row_idx))
			{
				*slot = stamp;
			}
			sequences.push(row.map_or(0, |row| row.sequence()));
		}
		let field_columns = shape_field_columns(source_post, &self.shape);
		let encoded = SourceRowEncoder::new(source_post, &self.shape, &field_columns)?
			.with_created_at(&created)
			.encode_all()?;
		let rows: Vec<EncodedBytes> = applied
			.iter()
			.zip(sequences)
			.map(|(&row_idx, sequence)| with_sequence(encoded[row_idx].clone(), sequence))
			.collect();
		if !keys.is_empty() {
			FlowRingWriter::new(&mut *txn).update(keys, rows)?;
		}
		if !applied.is_empty() {
			txn.emit(
				view.id(),
				Diff::update(
					JoinedColumnsBuilder::retain_rows(&coerced_pre, &applied)?,
					JoinedColumnsBuilder::retain_rows(&coerced_post, &applied)?,
				),
			)?;
		}
		Ok(())
	}

	fn partition_moves(
		&self,
		txn: &mut DeferredTransaction,
		view: &View,
		pre: &RecordBatch,
		post: &RecordBatch,
	) -> Result<Vec<usize>, ValueError> {
		if !self.is_partitioned() || post.num_rows() == 0 {
			return Ok(Vec::new());
		}
		let coerced_pre = coerce_columns(pre, view.columns(), &self.runtime_context)?;
		let coerced_post = coerce_columns(post, view.columns(), &self.runtime_context)?;
		let dict_pre = dictionary_lookup_partition_columns(txn, view, &self.partition_indices, &coerced_pre)?;
		let dict_post = dictionary_encode_view_columns(txn, view, &coerced_post)?;
		let pre_parts =
			partition_batch(view, &self.partition_indices, dict_pre.as_ref().unwrap_or(&coerced_pre))?;
		let post_parts =
			partition_batch(view, &self.partition_indices, dict_post.as_ref().unwrap_or(&coerced_post))?;
		Ok(pre_parts
			.rows
			.iter()
			.zip(&post_parts.rows)
			.enumerate()
			.filter(|(_, (pre_partition, post_partition))| pre_partition != post_partition)
			.map(|(row_idx, _)| row_idx)
			.collect())
	}

	#[inline]
	fn apply_ringbuffer_remove(
		&self,
		txn: &mut DeferredTransaction,
		view: &View,
		ring: &mut Ring,
		pre: &RecordBatch,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		if pre.num_rows() == 0 {
			return Ok(());
		}
		let coerced = coerce_columns(pre, view.columns(), &self.runtime_context)?;
		let dict_encoded = dictionary_lookup_view_columns(txn, view, &coerced)?;
		let source = dict_encoded.as_ref().unwrap_or(&coerced);
		let row_numbers = require_row_numbers(&coerced)?;
		let partitions: Option<Vec<Partition>> = if self.is_partitioned() {
			Some(partition_batch(view, &self.partition_indices, source)?.rows)
		} else {
			None
		};
		let forwards = self.forwards(txn, row_numbers)?;
		let mut seen: HashSet<RowNumber> = HashSet::with_capacity(row_numbers.len());
		let mut found: Vec<(usize, RowNumber, Option<Partition>)> = Vec::with_capacity(row_numbers.len());
		let mut removes: Vec<GroupStateKey> = Vec::with_capacity(row_numbers.len() * 2);
		for (row_idx, (&source_rn, forward)) in row_numbers.iter().zip(forwards).enumerate() {
			let Some(storage_rn) = forward else {
				continue;
			};
			if !seen.insert(source_rn) {
				continue;
			}
			let partition = partitions.as_ref().map(|partitions| partitions[row_idx]);
			touched.insert(partition);
			removes.push(self.forward_key(source_rn));
			removes.push(self.row_entry_key(partition, storage_rn));
			found.push((row_idx, storage_rn, partition));
		}

		let mut grouped: Vec<(Option<Partition>, Vec<(usize, RowNumber)>)> = Vec::new();
		for (row_idx, storage_rn, partition) in found {
			match grouped.iter_mut().find(|(group, _)| *group == partition) {
				Some((_, rows)) => rows.push((row_idx, storage_rn)),
				None => grouped.push((partition, vec![(row_idx, storage_rn)])),
			}
		}
		let requests: Vec<(Option<Partition>, Vec<RowNumber>)> = grouped
			.iter()
			.map(|(partition, rows)| (*partition, rows.iter().map(|(_, rn)| *rn).collect()))
			.collect();
		let released = RingMetadata::new(&mut *txn, self.storage).release(self, ring, &requests)?;
		let mut applied: Vec<usize> = Vec::with_capacity(row_numbers.len());
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_numbers.len());
		for ((partition, rows), removed) in grouped.into_iter().zip(released) {
			for ((row_idx, storage_rn), removed) in rows.into_iter().zip(removed) {
				if removed.is_none() {
					continue;
				}
				keys.push(self.rb_key(storage_rn, partition));
				applied.push(row_idx);
			}
		}
		if !keys.is_empty() {
			FlowRingWriter::new(&mut *txn).delete(keys)?;
		}
		applied.sort_unstable();
		self.state_remove(txn, &removes)?;
		if !applied.is_empty() {
			txn.emit(view.id(), Diff::remove(JoinedColumnsBuilder::retain_rows(&coerced, &applied)?))?;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
