// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	ringbuffer::EncodedRingBufferRow,
	shape::{RowFamily, RowShape},
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	delta::SetPre,
	interface::{
		catalog::{object::ObjectId, ringbuffer::RingBuffer},
		change::{Change, ChangeOrigin, Diff},
	},
	key::any::TaggedKey,
	partition::PartitionError,
	ring::Evicted,
	row::row_shape_from_columns,
};
use reifydb_flow::writer::ring::RingWriter;
use reifydb_transaction::interceptor::ringbuffer_row::RingBufferRowInterceptor;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use smallvec::{SmallVec, smallvec};

use crate::{
	lift::lifted_rows,
	transaction::operation::{
		ringbuffer::{moved_partitions, ringbuffer_key},
		storage::DmlTransaction,
		table::TableDml,
	},
};

fn ringbuffer_change(ringbuffer: &RingBuffer, diffs: SmallVec<[Diff; 4]>, changed_at: DateTime) -> Change {
	Change {
		origin: ChangeOrigin::Object(ObjectId::ringbuffer(ringbuffer.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs,
		changed_at,
	}
}

fn build_ringbuffer_write_change(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	ids: &[RowNumber],
	rows: &[EncodedBytes],
	evicted: &[Option<Evicted>],
	changed_at: DateTime,
) -> Result<Change, ValueError> {
	let mut diffs: SmallVec<[Diff; 4]> = SmallVec::new();
	let (victim_ids, victim_rows): (Vec<RowNumber>, Vec<EncodedBytes>) =
		evicted.iter().flatten().map(|victim| (victim.row, victim.bytes.clone())).unzip();
	if !victim_ids.is_empty() {
		diffs.push(Diff::remove(lifted_rows(shape, &victim_ids, &victim_rows, CommitVersion(0), false)));
	}
	diffs.push(Diff::insert(lifted_rows(shape, ids, rows, CommitVersion(0), false)));
	Ok(ringbuffer_change(ringbuffer, diffs, changed_at))
}

fn build_ringbuffer_update_change(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	ids: &[RowNumber],
	pres: &[EncodedBytes],
	posts: &[EncodedBytes],
	changed_at: DateTime,
) -> Result<Change, ValueError> {
	Ok(ringbuffer_change(
		ringbuffer,
		smallvec![Diff::update(
			lifted_rows(shape, ids, pres, CommitVersion(0), false),
			lifted_rows(shape, ids, posts, CommitVersion(0), false)
		)],
		changed_at,
	))
}

fn build_ringbuffer_remove_change(
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	ids: &[RowNumber],
	rows: &[EncodedBytes],
	changed_at: DateTime,
) -> Result<Change, ValueError> {
	Ok(ringbuffer_change(
		ringbuffer,
		smallvec![Diff::remove(lifted_rows(shape, ids, rows, CommitVersion(0), false))],
		changed_at,
	))
}

pub(crate) fn write_rows<T: TableDml>(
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
		let changed_at = txn.transaction().context().statement.time;
		txn.track_flow_change(build_ringbuffer_write_change(
			ringbuffer, shape, ids, &written, evicted, changed_at,
		)?);
	}

	Ok(written)
}

pub(crate) fn update_rows<T: TableDml>(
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
		let changed_at = txn.transaction().context().statement.time;
		txn.track_flow_change(build_ringbuffer_update_change(
			ringbuffer, &shape, ids, pres, &posts, changed_at,
		)?);
	}

	Ok(posts)
}

pub(crate) fn remove_rows<T: TableDml>(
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
		let changed_at = txn.transaction().context().statement.time;
		txn.track_flow_change(build_ringbuffer_remove_change(ringbuffer, &shape, ids, &removed, changed_at)?);
	}

	Ok(())
}
