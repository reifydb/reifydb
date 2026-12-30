// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, Mutex};

use reifydb_codec::row::{
	bytes::RowBuilder,
	ringbuffer::EncodedRingBufferRow,
	shape::{RowFamily, id::RowShapeId, registered::RegisteredRowShape},
};
use reifydb_model::{
	common::TimeSource,
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::catalog::{
		id::{buffer::RingBufferId, object::NamespaceId},
		ringbuffer::{RingBufferMetadata, encode_ringbuffer_metadata},
	},
	key::ringbuffer::RingBufferMetadataKey,
	row::row_shape_from_columns,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::interceptor::{
	WithInterceptors,
	ringbuffer_row::{
		ringbuffer_row_post_delete, ringbuffer_row_post_insert, ringbuffer_row_post_update,
		ringbuffer_row_pre_delete, ringbuffer_row_pre_insert, ringbuffer_row_pre_update,
	},
};
use reifydb_transaction_impl::multi::transaction::write::api::MultiWriteStorage;

use super::*;

type Log = Arc<Mutex<Vec<String>>>;

fn ringbuffer() -> RingBuffer {
	RingBuffer {
		id: RingBufferId::persistent(1),
		namespace: NamespaceId(1),
		name: "r".to_string(),
		columns: vec![],
		row_shape: RowShapeId(1),
		capacity: 2,
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

fn row(sequence: u64) -> EncodedBytes {
	let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer().columns);
	let mut builder = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_ringbuffer();
	builder.set_sequence(sequence);
	builder.freeze_bytes()
}

fn sequence_of(row: &EncodedBytes) -> u64 {
	EncodedRingBufferRow::view(row).sequence()
}

fn hooked(txn: &mut AdminTransaction) -> Log {
	let log: Log = Arc::new(Mutex::new(Vec::new()));
	let entry = |log: &Log| log.clone();
	let at = entry(&log);
	txn.ringbuffer_row_pre_delete_interceptors().add(Arc::new(ringbuffer_row_pre_delete(move |ctx| {
		at.lock().unwrap().push(format!("pre_delete {:?}", ctx.ids));
		Ok(())
	})));
	let at = entry(&log);
	txn.ringbuffer_row_post_delete_interceptors().add(Arc::new(ringbuffer_row_post_delete(move |ctx| {
		let rows: Vec<u64> = ctx.deleted_rows.iter().map(sequence_of).collect();
		at.lock().unwrap().push(format!("post_delete {rows:?}"));
		Ok(())
	})));
	let at = entry(&log);
	txn.ringbuffer_row_pre_insert_interceptors().add(Arc::new(ringbuffer_row_pre_insert(move |_| {
		at.lock().unwrap().push("pre_insert".to_string());
		Ok(())
	})));
	let at = entry(&log);
	txn.ringbuffer_row_post_insert_interceptors().add(Arc::new(ringbuffer_row_post_insert(move |ctx| {
		let rows: Vec<u64> = ctx.rows.iter().map(sequence_of).collect();
		at.lock().unwrap().push(format!("post_insert {rows:?}"));
		Ok(())
	})));
	let at = entry(&log);
	txn.ringbuffer_row_pre_update_interceptors().add(Arc::new(ringbuffer_row_pre_update(move |_| {
		at.lock().unwrap().push("pre_update".to_string());
		Ok(())
	})));
	let at = entry(&log);
	txn.ringbuffer_row_post_update_interceptors().add(Arc::new(ringbuffer_row_post_update(move |ctx| {
		let posts: Vec<u64> = ctx.posts.iter().map(sequence_of).collect();
		let pres: Vec<u64> = ctx.pres.iter().map(sequence_of).collect();
		at.lock().unwrap().push(format!("post_update {posts:?} {pres:?}"));
		Ok(())
	})));
	log
}

fn pending(txn: &AdminTransaction, key: &TaggedKey) -> Delta {
	txn.cmd.as_ref().unwrap().pending_writes().get(key).unwrap().delta.clone()
}

#[test]
fn evicted_delete_hooks_fire_with_the_evicted_row_before_insert_hooks() {
	let mut txn = create_test_admin_transaction();
	let log = hooked(&mut txn);
	let ids = [RowNumber(2), RowNumber(3)];
	let victim = Evicted {
		row: RowNumber(1),
		bytes: row(3),
	};
	let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer().columns);
	let written = txn
		.write_ringbuffer("test", &ringbuffer(), &shape, &[], &ids, &[row(5), row(6)], &[Some(victim), None])
		.unwrap();
	assert_eq!(written, vec![row(5), row(6)]);
	assert_eq!(
		*log.lock().unwrap(),
		vec![
			"pre_delete [RowNumber(1)]".to_string(),
			"post_delete [3]".to_string(),
			"pre_insert".to_string(),
			"post_insert [5, 6]".to_string(),
		]
	);
	let key = ringbuffer_key(&ringbuffer(), None, RowNumber(1));
	assert!(matches!(
		pending(&txn, &key),
		Delta::Remove { announce: RemoveAnnounce::Announced { pre }, .. } if pre == row(3)
	));
}

#[test]
fn an_insert_without_evictions_fires_no_delete_hook() {
	let mut txn = create_test_admin_transaction();
	let log = hooked(&mut txn);
	let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer().columns);
	txn.write_ringbuffer("test", &ringbuffer(), &shape, &[], &[RowNumber(1)], &[row(5)], &[None]).unwrap();
	assert_eq!(*log.lock().unwrap(), vec!["pre_insert".to_string(), "post_insert [5]".to_string()]);
}

#[test]
fn an_insert_removes_the_evicted_row_with_its_pre_and_writes_fresh_rows_absent() {
	let mut txn = create_test_admin_transaction();
	let ids = [RowNumber(2), RowNumber(3)];
	let victim = Evicted {
		row: RowNumber(1),
		bytes: row(3),
	};
	let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer().columns);
	txn.write_ringbuffer("test", &ringbuffer(), &shape, &[], &ids, &[row(5), row(6)], &[Some(victim), None])
		.unwrap();
	let pres: Vec<SetPre> = ids
		.iter()
		.map(|&id| match pending(&txn, &ringbuffer_key(&ringbuffer(), None, id)) {
			Delta::Set {
				pre,
				..
			} => pre,
			other => panic!("expected a set, got {other:?}"),
		})
		.collect();
	assert_eq!(pres, vec![SetPre::Absent, SetPre::Absent], "a fresh row number never has a stored row");
	assert!(
		matches!(
			pending(&txn, &ringbuffer_key(&ringbuffer(), None, RowNumber(1))),
			Delta::Remove { announce: RemoveAnnounce::Announced { pre }, .. } if pre == row(3)
		),
		"the victim is removed under its own key with its bytes as pre"
	);
}

#[test]
fn an_update_hands_the_callers_pre_to_its_hook_and_to_the_store() {
	let mut txn = create_test_admin_transaction();
	let log = hooked(&mut txn);
	let stored = txn.update_ringbuffer("test", &ringbuffer(), &[], &[RowNumber(1)], &[row(7)], &[row(4)]).unwrap();
	assert_eq!(stored, vec![row(7)]);
	assert_eq!(*log.lock().unwrap(), vec!["pre_update".to_string(), "post_update [7] [4]".to_string()]);
	let key = ringbuffer_key(&ringbuffer(), None, RowNumber(1));
	assert!(matches!(
		pending(&txn, &key),
		Delta::Set { pre: SetPre::Present(pre), .. } if pre == row(4)
	));
}

#[test]
fn a_remove_hands_the_displayed_pre_to_the_store_and_the_post_delete_hook() {
	let mut txn = create_test_admin_transaction();
	let log = hooked(&mut txn);
	txn.remove_from_ringbuffer("test", &ringbuffer(), &[], &[RowNumber(1)], &[row(4)]).unwrap();
	assert_eq!(*log.lock().unwrap(), vec!["pre_delete [RowNumber(1)]".to_string(), "post_delete [4]".to_string()]);
	let key = ringbuffer_key(&ringbuffer(), None, RowNumber(1));
	assert!(matches!(
		pending(&txn, &key),
		Delta::Remove { announce: RemoveAnnounce::Announced { pre }, .. } if pre == row(4)
	));
}

use crate::vm::executor::Executor;

#[test]
fn released_row_numbers_are_never_handed_out_again_across_sessions() {
	let capacity = 4;
	let ringbuffer = RingBuffer {
		id: RingBufferId::persistent(1),
		namespace: NamespaceId(1),
		name: "r".to_string(),
		columns: vec![],
		row_shape: RowShapeId(1),
		capacity,
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	};
	let executor = Executor::testing();
	let catalog = &executor.catalog;
	let mut admin = create_test_admin_transaction();
	let mut txn = Transaction::Admin(&mut admin);
	let shape = row_shape_from_columns(RowFamily::RingBuffer, &ringbuffer.columns);
	let empty = encode_ringbuffer_metadata(&RingBufferMetadata::default());
	txn.set(vec![(RingBufferMetadataKey::new(ringbuffer.id).into(), empty.into_bytes())]).unwrap();

	let mut ring = Ring::new(capacity);
	let first = reserve_ring_rows(catalog, &mut txn, &ringbuffer, capacity as usize).unwrap();
	let fresh: Vec<RowNumber> = (first..first + capacity).map(RowNumber).collect();
	let placed = place_ring_rows(catalog, &mut txn, &ringbuffer, &mut ring, &[(None, fresh)]).unwrap().remove(0);
	for placement in &placed {
		let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_ringbuffer();
		row.set_sequence(placement.row.0);
		txn.set(vec![(ringbuffer_key(&ringbuffer, None, placement.row), row.freeze_bytes())]).unwrap();
	}
	save_ring(catalog, &mut txn, &ringbuffer, &ring).unwrap();
	let rows: Vec<RowNumber> = placed.iter().map(|placement| placement.row).collect();

	let mut ring = Ring::new(capacity);
	release_ring_rows(catalog, &mut txn, &ringbuffer, &mut ring, &[(None, rows[..2].to_vec())]).unwrap();
	save_ring(catalog, &mut txn, &ringbuffer, &ring).unwrap();

	let mut last = rows[rows.len() - 1];
	for _ in 0..2 {
		let mut ring = Ring::new(capacity);
		let first = reserve_ring_rows(catalog, &mut txn, &ringbuffer, 1).unwrap();
		let next =
			place_ring_rows(catalog, &mut txn, &ringbuffer, &mut ring, &[(None, vec![RowNumber(first)])])
				.unwrap()
				.remove(0);
		assert_eq!(next[0].row.0, last.0 + 1, "a released row number is never handed out again");
		assert_eq!(next[0].evicted, None);
		save_ring(catalog, &mut txn, &ringbuffer, &ring).unwrap();
		last = next[0].row;
	}
}
