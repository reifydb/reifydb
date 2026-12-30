// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	ringbuffer::EncodedRingBufferRow,
	shape::{RowFamily, RowShape},
};
use reifydb_engine_api::lift::lifted_rows;
use reifydb_flow::writer::ring::RingWriter;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	delta::SetPre,
	interface::{
		catalog::{object::ObjectId, ringbuffer::RingBuffer},
		change::{Change, ChangeOrigin, Diff, Diffs},
	},
	key::any::TaggedKey,
	partition::PartitionError,
	ring::Evicted,
	row::row_shape_from_columns,
};
use reifydb_transaction_api::{
	change::{EventTimeAdvance, RowChange},
	interceptor::ringbuffer_row::RingBufferRowInterceptor,
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::transaction::operation::{
	ringbuffer::{ringbuffer_key, stored_partitions},
	storage::DmlTransaction,
	table::TableDml,
};

struct RingWrite<'a> {
	namespace: &'a str,
	ringbuffer: &'a RingBuffer,
	shape: &'a RowShape,
	partitions: &'a [Partition],
	ids: &'a [RowNumber],
	evicted: &'a [Option<Evicted>],
}

impl RingWrite<'_> {
	fn write<T>(&self, transaction: &mut T, rows: &[EncodedBytes]) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		self.run_eviction_hooks(transaction)?;
		let written = self.run_pre_insert(transaction, rows)?;
		self.remove_victims(transaction)?;
		let written = self.store(transaction, written)?;
		self.run_post_insert(transaction, &written)?;
		self.track(transaction, &written);
		Ok(written)
	}

	fn run_eviction_hooks<T>(&self, transaction: &mut T) -> Result<(), ValueError>
	where
		T: TableDml,
	{
		let (ids, rows) = self.evicted_rows();
		if ids.is_empty() {
			return Ok(());
		}
		run_pre_delete(transaction, self.namespace, self.ringbuffer, &ids)?;
		run_post_delete(transaction, self.namespace, self.ringbuffer, &ids, &rows)
	}

	fn evicted_rows(&self) -> (Vec<RowNumber>, Vec<EncodedBytes>) {
		self.evicted.iter().flatten().map(|victim| (victim.row, victim.bytes.clone())).unzip()
	}

	fn run_pre_insert<T>(&self, transaction: &mut T, rows: &[EncodedBytes]) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let hooks = transaction.ringbuffer_row_pre_insert_interceptors();
		if hooks.is_empty() {
			return Ok(rows.to_vec());
		}
		let stored = stored_partitions(self.ringbuffer, self.shape, rows)?;
		let mut builders: Vec<_> =
			rows.iter().map(|bytes| EncodedRingBufferRow::from(bytes.clone()).thaw()).collect();
		RingBufferRowInterceptor::pre_insert(transaction, self.namespace, self.ringbuffer, &mut builders)?;
		let written: Vec<EncodedBytes> = builders.into_iter().map(|builder| builder.freeze_bytes()).collect();
		if stored_partitions(self.ringbuffer, self.shape, &written)? != stored {
			return Err(PartitionError::PartitionColumnChangedByHook {
				object: ObjectId::ringbuffer(self.ringbuffer.id),
			}
			.into());
		}
		Ok(written)
	}

	fn remove_victims<T>(&self, transaction: &mut T) -> Result<(), ValueError>
	where
		T: TableDml,
	{
		let victims: Vec<(TaggedKey, EncodedBytes)> = self
			.evicted
			.iter()
			.enumerate()
			.filter_map(|(index, victim)| {
				victim.as_ref().map(|victim| {
					let partition = self.partitions.get(index).cloned();
					(ringbuffer_key(self.ringbuffer, partition, victim.row), victim.bytes.clone())
				})
			})
			.collect();
		if victims.is_empty() {
			return Ok(());
		}
		RingWriter::new(&mut DmlTransaction::over(transaction.transaction())).delete(victims)?;
		Ok(())
	}

	fn store<T>(&self, transaction: &mut T, written: Vec<EncodedBytes>) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let entries =
			self.ids.iter()
				.zip(written)
				.enumerate()
				.map(|(index, (&row_number, row))| {
					let partition = self.partitions.get(index).cloned();
					(ringbuffer_key(self.ringbuffer, partition, row_number), row, SetPre::Absent)
				})
				.collect();
		let mut dml = DmlTransaction::over(transaction.transaction());
		Ok(RingWriter::new(&mut dml).insert(entries)?.written)
	}

	fn run_post_insert<T>(&self, transaction: &mut T, written: &[EncodedBytes]) -> Result<(), ValueError>
	where
		T: TableDml,
	{
		let hooks = transaction.ringbuffer_row_post_insert_interceptors();
		if hooks.is_empty() {
			return Ok(());
		}
		RingBufferRowInterceptor::post_insert(transaction, self.namespace, self.ringbuffer, self.ids, written)
	}

	fn track<T>(&self, transaction: &mut T, written: &[EncodedBytes])
	where
		T: TableDml,
	{
		let object = ObjectId::ringbuffer(self.ringbuffer.id);
		transaction.touch_flow_object(object);
		if transaction.wants_flow_diff(object) {
			self.track_diffs(transaction, written);
		}
	}

	fn track_diffs<T>(&self, transaction: &mut T, written: &[EncodedBytes])
	where
		T: TableDml,
	{
		let diffs = self.build_diffs(written);
		track_ringbuffer_change(transaction, self.ringbuffer, diffs);
	}

	fn build_diffs(&self, written: &[EncodedBytes]) -> Diffs {
		let (victim_ids, victim_rows) = self.evicted_rows();
		self.write_diffs(&victim_ids, &victim_rows, written)
	}

	fn write_diffs(
		&self,
		victim_ids: &[RowNumber],
		victim_rows: &[EncodedBytes],
		written: &[EncodedBytes],
	) -> Diffs {
		let mut diffs = Diffs::new();
		if !victim_ids.is_empty() {
			let victims = lifted_rows(self.shape, victim_ids, victim_rows, CommitVersion(0), false);
			diffs.push(Diff::remove(victims));
		}
		diffs.push(Diff::insert(lifted_rows(self.shape, self.ids, written, CommitVersion(0), false)));
		diffs
	}
}

struct RingUpdate<'a> {
	namespace: &'a str,
	ringbuffer: &'a RingBuffer,
	shape: &'a RowShape,
	partitions: &'a [Partition],
	ids: &'a [RowNumber],
	pres: &'a [EncodedBytes],
}

impl RingUpdate<'_> {
	fn update<T>(&self, transaction: &mut T, rows: &[EncodedBytes]) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let posts = self.run_pre_update(transaction, rows)?;
		let posts = self.store(transaction, posts)?;
		self.run_post_update(transaction, &posts)?;
		self.track(transaction, &posts);
		Ok(posts)
	}

	fn run_pre_update<T>(&self, transaction: &mut T, rows: &[EncodedBytes]) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let hooks = transaction.ringbuffer_row_pre_update_interceptors();
		if hooks.is_empty() {
			return Ok(rows.to_vec());
		}
		let stored = stored_partitions(self.ringbuffer, self.shape, rows)?;
		let mut builders: Vec<_> =
			rows.iter().map(|bytes| EncodedRingBufferRow::from(bytes.clone()).thaw()).collect();
		RingBufferRowInterceptor::pre_update(
			transaction,
			self.namespace,
			self.ringbuffer,
			self.ids,
			&mut builders,
		)?;
		let posts: Vec<EncodedBytes> = builders.into_iter().map(|builder| builder.freeze_bytes()).collect();
		if stored_partitions(self.ringbuffer, self.shape, &posts)? != stored {
			return Err(PartitionError::ImmutablePartitionColumn {
				object: ObjectId::ringbuffer(self.ringbuffer.id),
			}
			.into());
		}
		Ok(posts)
	}

	fn store<T>(&self, transaction: &mut T, posts: Vec<EncodedBytes>) -> Result<Vec<EncodedBytes>, ValueError>
	where
		T: TableDml,
	{
		let entries =
			self.ids.iter()
				.zip(posts)
				.zip(self.pres)
				.enumerate()
				.map(|(index, ((&row_number, row), pre))| {
					let partition = self.partitions.get(index).cloned();
					let key = ringbuffer_key(self.ringbuffer, partition, row_number);
					(key, row, SetPre::Present(pre.clone()))
				})
				.collect();
		let mut dml = DmlTransaction::over(transaction.transaction());
		Ok(RingWriter::new(&mut dml).update(entries)?.written)
	}

	fn run_post_update<T>(&self, transaction: &mut T, posts: &[EncodedBytes]) -> Result<(), ValueError>
	where
		T: TableDml,
	{
		let hooks = transaction.ringbuffer_row_post_update_interceptors();
		if hooks.is_empty() {
			return Ok(());
		}
		RingBufferRowInterceptor::post_update(
			transaction,
			self.namespace,
			self.ringbuffer,
			self.ids,
			posts,
			self.pres,
		)
	}

	fn track<T>(&self, transaction: &mut T, posts: &[EncodedBytes])
	where
		T: TableDml,
	{
		let object = ObjectId::ringbuffer(self.ringbuffer.id);
		transaction.touch_flow_object(object);
		if transaction.wants_flow_diff(object) {
			self.track_diffs(transaction, posts);
		}
	}

	fn track_diffs<T>(&self, transaction: &mut T, posts: &[EncodedBytes])
	where
		T: TableDml,
	{
		let diffs = self.build_diffs(posts);
		track_ringbuffer_change(transaction, self.ringbuffer, diffs);
	}

	fn build_diffs(&self, posts: &[EncodedBytes]) -> Diffs {
		smallvec![Diff::update(
			lifted_rows(self.shape, self.ids, self.pres, CommitVersion(0), false),
			lifted_rows(self.shape, self.ids, posts, CommitVersion(0), false)
		)]
	}
}

struct RingRemoval<'a> {
	namespace: &'a str,
	ringbuffer: &'a RingBuffer,
	partitions: &'a [Partition],
	ids: &'a [RowNumber],
	displayed: &'a [EncodedBytes],
}

impl RingRemoval<'_> {
	fn remove<T>(&self, transaction: &mut T) -> Result<(), ValueError>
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

pub(crate) fn write_rows<T: TableDml>(
	txn: &mut T,
	namespace: &str,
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

	let write = RingWrite {
		namespace,
		ringbuffer,
		shape,
		partitions,
		ids,
		evicted,
	};
	let written = write.write(txn, rows)?;
	track_event_time(txn, ringbuffer, shape, &written);
	Ok(written)
}

pub(crate) fn update_rows<T: TableDml>(
	txn: &mut T,
	namespace: &str,
	ringbuffer: &RingBuffer,
	partitions: &[Partition],
	ids: &[RowNumber],
	rows: &[EncodedBytes],
	pres: &[EncodedBytes],
) -> Result<Vec<EncodedBytes>, ValueError> {
	assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
	assert_eq!(ids.len(), pres.len(), "ids/pres length mismatch");
	let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer.columns);

	let update = RingUpdate {
		namespace,
		ringbuffer,
		shape: &shape,
		partitions,
		ids,
		pres,
	};
	let posts = update.update(txn, rows)?;
	track_event_time(txn, ringbuffer, &shape, &posts);
	Ok(posts)
}

fn track_event_time<T: TableDml>(txn: &mut T, ringbuffer: &RingBuffer, shape: &RowShape, rows: &[EncodedBytes]) {
	if let Some(advance) = EventTimeAdvance::of(ObjectId::ringbuffer(ringbuffer.id), &ringbuffer.time, shape, rows)
	{
		txn.track_row_change(&[RowChange::EventTime(advance)]);
	}
}

pub(crate) fn remove_rows<T: TableDml>(
	txn: &mut T,
	namespace: &str,
	ringbuffer: &RingBuffer,
	partitions: &[Partition],
	ids: &[RowNumber],
	displayed: &[EncodedBytes],
) -> Result<(), ValueError> {
	assert_eq!(ids.len(), displayed.len(), "ids/displayed length mismatch");
	if ids.is_empty() {
		return Ok(());
	}
	let removal = RingRemoval {
		namespace,
		ringbuffer,
		partitions,
		ids,
		displayed,
	};
	removal.remove(txn)
}

fn run_pre_delete<T>(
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

fn run_post_delete<T>(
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

fn track_ringbuffer_change<T>(transaction: &mut T, ringbuffer: &RingBuffer, diffs: Diffs)
where
	T: TableDml,
{
	let changed_at = transaction.transaction().context().statement.time;
	transaction.track_flow_change(Change {
		origin: ChangeOrigin::Object(ObjectId::ringbuffer(ringbuffer.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs,
		changed_at,
	});
}
