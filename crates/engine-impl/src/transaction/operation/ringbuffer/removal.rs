// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, shape::RowFamily};
use reifydb_engine_api::lift::lifted_rows;
use reifydb_flow::writer::ring::RingWriter;
use reifydb_model::{
	common::CommitVersion,
	interface::{
		catalog::{object::ObjectId, ringbuffer::RingBuffer},
		change::{Diff, Diffs},
	},
	key::any::TaggedKey,
	row::row_shape_from_columns,
};
use reifydb_transaction_api::interceptor::ringbuffer_row::RingBufferRowInterceptor;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::transaction::operation::{
	ringbuffer::{ringbuffer_key, rows::track_ringbuffer_change},
	storage::DmlTransaction,
	table::TableDml,
};

pub(crate) struct RingRemoval<'a> {
	pub(crate) namespace: &'a str,
	pub(crate) ringbuffer: &'a RingBuffer,
	pub(crate) partitions: &'a [Partition],
	pub(crate) ids: &'a [RowNumber],
	pub(crate) displayed: &'a [EncodedBytes],
}

impl RingRemoval<'_> {
	pub(crate) fn remove<T>(&self, transaction: &mut T) -> Result<(), ValueError>
	where
		T: TableDml,
	{
		let keys = self.keys();
		let removed = transaction.get_committed_or(&keys, self.displayed)?;
		run_pre_delete(transaction, self.namespace, self.ringbuffer, self.ids)?;
		let removed = delete_rows(transaction, keys, removed)?;
		run_post_delete(transaction, self.namespace, self.ringbuffer, self.ids, &removed)?;
		self.track(transaction, &removed);
		Ok(())
	}

	fn keys(&self) -> Vec<TaggedKey> {
		self.ids.iter()
			.enumerate()
			.map(|(index, &id)| ringbuffer_key(self.ringbuffer, self.partitions.get(index).cloned(), id))
			.collect()
	}

	fn track<T>(&self, transaction: &mut T, removed: &[EncodedBytes])
	where
		T: TableDml,
	{
		let object = ObjectId::ringbuffer(self.ringbuffer.id);
		transaction.touch_flow_object(object);
		if transaction.wants_flow_diff(object) {
			self.track_diffs(transaction, removed);
		}
	}

	fn track_diffs<T>(&self, transaction: &mut T, removed: &[EncodedBytes])
	where
		T: TableDml,
	{
		let diffs = self.build_diffs(removed);
		track_ringbuffer_change(transaction, self.ringbuffer, diffs);
	}

	fn build_diffs(&self, removed: &[EncodedBytes]) -> Diffs {
		let shape = row_shape_from_columns(RowFamily::RingBuffer, &self.ringbuffer.columns);
		smallvec![Diff::remove(lifted_rows(&shape, self.ids, removed, CommitVersion(0), false))]
	}
}

pub(crate) fn run_pre_delete<T>(
	transaction: &mut T,
	namespace: &str,
	ringbuffer: &RingBuffer,
	ids: &[RowNumber],
) -> Result<(), ValueError>
where
	T: TableDml,
{
	let hooks = transaction.ringbuffer_row_pre_delete_interceptors();
	if hooks.is_empty() {
		return Ok(());
	}
	RingBufferRowInterceptor::pre_delete(transaction, namespace, ringbuffer, ids)
}

pub(crate) fn run_post_delete<T>(
	transaction: &mut T,
	namespace: &str,
	ringbuffer: &RingBuffer,
	ids: &[RowNumber],
	removed: &[EncodedBytes],
) -> Result<(), ValueError>
where
	T: TableDml,
{
	let hooks = transaction.ringbuffer_row_post_delete_interceptors();
	if hooks.is_empty() {
		return Ok(());
	}
	RingBufferRowInterceptor::post_delete(transaction, namespace, ringbuffer, ids, removed)
}

fn delete_rows<T>(
	transaction: &mut T,
	keys: Vec<TaggedKey>,
	removed: Vec<EncodedBytes>,
) -> Result<Vec<EncodedBytes>, ValueError>
where
	T: TableDml,
{
	let mut dml = DmlTransaction::over(transaction.transaction());
	Ok(RingWriter::new(&mut dml).delete(keys.into_iter().zip(removed).collect())?.replaced)
}
