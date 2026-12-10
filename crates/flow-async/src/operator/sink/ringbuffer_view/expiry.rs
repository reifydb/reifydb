// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem::take};

use indexmap::IndexSet;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, pod::EncodedPodRow, ringbuffer::EncodedRingBufferRow, view::Row},
};
use reifydb_core::{
	interface::catalog::{ringbuffer::EvictionVisibility, view::View},
	key::{operator::state::GroupStateKey, ringbuffer::RingBufferMetadataKey},
	ring::{Ring, oldest},
	state::timer::TimerKind,
};
use reifydb_flow::{
	operator::sink::partition::{partition_rows, resolve_partitions_flow},
	txn::FlowBatch,
	writer::ring::RingAdapter,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	error::FlowAsyncError,
	operator::sink::ringbuffer_view::{
		EXPIRY_WALK, SinkRingBufferViewOperator,
		codec::{decode_i64, encode_i64, sequence_ordered_runs},
	},
	timer::{Timer, extension::TimerExtension},
	transaction::{FlowTransaction, deferred::DeferredTransaction},
};

impl SinkRingBufferViewOperator {
	pub(crate) fn timer_key(&self, partition: Option<Partition>) -> EncodedKey {
		RingBufferMetadataKey::encoded_of(self.storage, partition)
	}

	pub(crate) fn timer_partition(&self, key: &EncodedKey) -> Result<Option<Partition>, ValueError> {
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

	pub(crate) fn sync_row_ttl_timer(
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

	pub(crate) fn evict_due(
		&mut self,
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

	pub(crate) fn partition_groups(
		&mut self,
		txn: &mut DeferredTransaction,
		source: &[Vec<Value>],
	) -> Result<Vec<(Option<Partition>, Vec<usize>)>, ValueError> {
		if !self.is_partitioned() {
			return Ok(vec![(None, (0..source.len()).collect())]);
		}
		let parts = partition_rows(&self.partition_indices, source);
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

	pub(crate) fn flush_inserts(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		ring: &mut Ring,
		layout: &RowLayout,
		inserts: &mut Vec<Vec<Row>>,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		for run in sequence_ordered_runs(layout, &take(inserts))? {
			self.apply_ringbuffer_insert(txn, view, ring, layout, &run, touched)?;
		}
		Ok(())
	}
}
