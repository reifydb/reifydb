// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem::take};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{
	interface::catalog::{ringbuffer::EvictionVisibility, view::View},
	ring::Ring,
};
use reifydb_flow::{
	operator::sink::{
		RowWrites,
		partition::{partition_rows, resolve_partitions_flow},
	},
	txn::FlowBatch,
	writer::ring::RingMetadata,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition},
};

use crate::{
	operator::sink::{
		announce::announce_removed,
		ringbuffer_view::{SinkRingBufferViewOperator, codec::sequence_ordered_runs},
		row_ttl::DueCut,
	},
	transaction::{FlowTransaction, deferred::DeferredTransaction},
};

impl SinkRingBufferViewOperator {
	pub(crate) fn cut_due(&mut self, txn: &mut DeferredTransaction, cut: DueCut) -> Result<bool, ValueError> {
		if cut.rows.is_empty() {
			return Ok(false);
		}
		let mut ring = Ring::new(self.capacity);
		let released = RingMetadata::new(&mut *txn, self.storage).release(
			&*self,
			&mut ring,
			&[(cut.partition.clone(), cut.rows.clone())],
		)?;
		let mut rows = Vec::with_capacity(cut.rows.len());
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(cut.rows.len());
		for ((row, key), removed) in cut.rows.into_iter().zip(cut.keys).zip(released.into_iter().flatten()) {
			if removed.is_some() {
				rows.push(row);
				keys.push(key);
			}
		}
		if keys.is_empty() {
			self.save_ring(txn, &ring)?;
			return Ok(false);
		}
		let released: Vec<_> = rows.iter().map(|&row| (cut.partition.clone(), row)).collect();
		let mut removes = Vec::with_capacity(released.len() * 2);
		self.release_rows(txn, &released, &mut removes)?;
		self.state_remove(txn, &removes)?;
		let eviction = self.row_ttl.as_ref().map_or(EvictionVisibility::Silent, |row_ttl| row_ttl.eviction());
		match eviction {
			EvictionVisibility::Visible => {
				announce_removed(txn, self.view.def().id(), &keys, &rows)?;
				txn.remove(keys)?;
			}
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
		let parts = partition_rows(&self.partition_indices, &self.partition_types, source)?;
		resolve_partitions_flow(txn, self.storage.into(), &parts.distinct, &mut self.verified_partitions)?;
		let mut groups: Vec<(Option<Partition>, Vec<usize>)> =
			parts.distinct.iter().map(|partition| (Some(partition.clone()), Vec::new())).collect();
		let index: HashMap<Partition, usize> = parts
			.distinct
			.iter()
			.enumerate()
			.map(|(group, partition)| (partition.clone(), group))
			.collect();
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
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		for run in sequence_ordered_runs(layout, &take(inserts))? {
			self.apply_ringbuffer_insert(txn, view, ring, layout, &run, writes)?;
		}
		Ok(())
	}
}
