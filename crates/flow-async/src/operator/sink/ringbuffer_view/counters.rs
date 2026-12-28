// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_flow::writer::ring::{RingCounters, RingMetadataWriter};
use reifydb_model::{interface::catalog::ringbuffer::RingBufferMetadata, key::operator::state::GroupStateKey};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	operator::sink::ringbuffer_view::SinkRingBufferViewOperator,
	transaction::{deferred::DeferredTransaction, state::StateExtension},
};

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
}

impl RingMetadataWriter<DeferredTransaction> for SinkRingBufferViewOperator {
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

impl SinkRingBufferViewOperator {
	pub(crate) fn state_get(
		&self,
		txn: &mut DeferredTransaction,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		txn.state_get(self.operator, keys)
	}

	pub(crate) fn state_set(
		&self,
		txn: &mut DeferredTransaction,
		rows: Vec<(GroupStateKey, EncodedPodRow)>,
	) -> Result<(), ValueError> {
		if rows.is_empty() {
			return Ok(());
		}
		txn.state_set(self.operator, rows)
	}

	pub(crate) fn state_remove(
		&self,
		txn: &mut DeferredTransaction,
		keys: &[GroupStateKey],
	) -> Result<(), ValueError> {
		if keys.is_empty() {
			return Ok(());
		}
		txn.state_remove(self.operator, keys)
	}
}
