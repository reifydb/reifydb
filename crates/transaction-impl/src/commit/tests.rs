// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, RemoveVisibility, SetPre},
	interface::catalog::{
		id::{
			buffer::QueueId,
			object::{TableId, ViewId},
		},
		object::ObjectId,
		storage::StorageId,
	},
	key::{
		any::TaggedKey,
		partition::PartitionKey,
		ringbuffer::RingBufferMetadataKey,
		row::{
			RowKey,
			partitioned::PartitionedRowKey,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{SeriesPartitionMetadataKey, SeriesRowKey, partitioned::PartitionedSeriesRowKey},
		sort_run::SortRun,
	},
};
use reifydb_transaction_api::interceptor::interceptors::Interceptors;
use reifydb_value::{
	util::cowvec::CowVec,
	value::{partition::Partition, row_number::RowNumber},
};

use super::DeferredFlowCommitImpl;
use crate::multi::transaction::MultiTransactionImpl;

fn batch() -> DeferredFlowCommitImpl {
	DeferredFlowCommitImpl::new(MultiTransactionImpl::testing(), Interceptors::new().post_commit, None)
		.expect("begin a deferred flow commit")
}

fn bytes() -> EncodedBytes {
	EncodedBytes(CowVec::new(vec![1]))
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "flow commit carries a key outside its views")]
fn a_flow_commit_carrying_a_table_row_key_is_refused() {
	let key = TaggedKey::from(RowKey {
		storage: StorageId::table(TableId::persistent(1)),
		row: RowNumber(1),
	});

	let mut commit = batch();
	commit.set(vec![(key, bytes())]).unwrap();
	commit.commit().unwrap();
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "flow commit carries a key outside its views")]
fn a_flow_commit_carrying_a_row_of_a_queue_it_does_not_own_is_refused() {
	let key = TaggedKey::from(RowKey {
		storage: StorageId::queue(2),
		row: RowNumber(1),
	});

	let mut commit = batch();
	commit.own_queues([QueueId(1)]);
	commit.set(vec![(key, bytes())]).unwrap();
	commit.commit().unwrap();
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "flow commit carries a key outside its views")]
fn a_flow_commit_carrying_ring_metadata_on_its_own_queue_is_refused() {
	let key = TaggedKey::from(RingBufferMetadataKey::new(StorageId::queue(1)));

	let mut commit = batch();
	commit.own_queues([QueueId(1)]);
	commit.set(vec![(key, bytes())]).unwrap();
	commit.commit().unwrap();
}

#[test]
fn a_flow_commit_of_view_keys_and_owned_queue_keys_commits() {
	let view = StorageId::view(ViewId(1));
	let keys: Vec<TaggedKey> = vec![
		RowKey {
			storage: view,
			row: RowNumber(1),
		}
		.into(),
		PartitionedRowKey::new(view, Partition::from_encoded(&[1]), RowNumber(1)).into(),
		SortedViewRowKey::new(view, SortRun::new([0x10u8]), RowNumber(1)).into(),
		PartitionedSortedViewRowKey::new(
			view,
			Partition::from_encoded(&[1]),
			SortRun::new([0x10u8]),
			RowNumber(1),
		)
		.into(),
		SeriesRowKey {
			storage: view,
			variant_tag: None,
			key: 0,
			sequence: 0,
		}
		.into(),
		PartitionedSeriesRowKey::new(view, Partition::from_encoded(&[1]), None, 0, 0).into(),
		PartitionKey::new(ObjectId::View(ViewId(1)), Partition::from_encoded(&[1])).into(),
		RingBufferMetadataKey::new(view).into(),
		SeriesPartitionMetadataKey::new(view, Partition::from_encoded(&[1])).into(),
		RowKey {
			storage: StorageId::queue(QueueId(1)),
			row: RowNumber(1),
		}
		.into(),
		PartitionKey::new(ObjectId::Queue(QueueId(1)), Partition::from_encoded(&[1])).into(),
	];

	let mut commit = batch();
	commit.own_queues([QueueId(1)]);
	commit.set(keys.into_iter().map(|key| (key, bytes())).collect()).unwrap();
	let committed = commit.commit().expect("a commit of view keys and owned queue keys must pass the guard");

	assert!(committed.version > CommitVersion(0), "the commit must take a version");
}

fn view_row(row: u64) -> TaggedKey {
	RowKey {
		storage: StorageId::view(ViewId(1)),
		row: RowNumber(row),
	}
	.into()
}

fn value(tag: u8) -> EncodedBytes {
	EncodedBytes(CowVec::new(vec![tag]))
}

fn stored(multi: &MultiTransactionImpl, key: TaggedKey, tag: u8) {
	let mut commit =
		DeferredFlowCommitImpl::new(multi.clone(), Interceptors::new().post_commit, None).expect("begin seed");
	commit.set(vec![(key, value(tag))]).unwrap();
	commit.commit().expect("commit seed");
}

fn resolved_pre(
	multi: &MultiTransactionImpl,
	write: impl FnOnce(&mut DeferredFlowCommitImpl),
	key: &TaggedKey,
) -> SetPre {
	let mut commit =
		DeferredFlowCommitImpl::new(multi.clone(), Interceptors::new().post_commit, None).expect("begin");
	write(&mut commit);
	let resolved = commit.resolve_writes().expect("resolve");
	resolved.deltas
		.into_iter()
		.find_map(|delta| match delta {
			Delta::Set {
				key: set,
				pre,
				..
			} if set == *key => Some(pre),
			_ => None,
		})
		.expect("the key must resolve to a set")
}

#[test]
fn a_plain_set_resolves_its_old_value_from_the_store() {
	// Without the read a plain set over a stored row would be reported as an insert.
	let multi = MultiTransactionImpl::testing();
	stored(&multi, view_row(1), 1);

	let pre = resolved_pre(&multi, |commit| commit.set(vec![(view_row(1), value(2))]).unwrap(), &view_row(1));

	assert_eq!(pre, SetPre::Present(value(1)));
}

#[test]
fn a_set_marked_absent_resolves_to_absent_on_the_callers_word() {
	// Without trusting the mark the commit would read the store for every row its writer just created.
	let multi = MultiTransactionImpl::testing();
	stored(&multi, view_row(1), 1);

	let pre =
		resolved_pre(&multi, |commit| commit.set_absent(vec![(view_row(1), value(2))]).unwrap(), &view_row(1));

	assert_eq!(pre, SetPre::Absent, "the mark is a promise by the writer; the commit does not check it");
}

#[test]
fn a_set_marked_absent_after_a_remove_of_the_same_key_resolves_to_the_removed_value() {
	// Without preferring the value the remove read, the commit would report a stored row as never there.
	let multi = MultiTransactionImpl::testing();
	stored(&multi, view_row(1), 1);

	let pre = resolved_pre(
		&multi,
		|commit| {
			commit.remove(vec![(view_row(1), RemoveVisibility::Announced)]).unwrap();
			commit.set_absent(vec![(view_row(1), value(2))]).unwrap();
		},
		&view_row(1),
	);

	assert_eq!(pre, SetPre::Present(value(1)));
}

#[test]
fn a_set_marked_absent_beside_a_plain_set_of_the_same_key_resolves_from_the_store() {
	// Without the plain set forcing the read, one unmarked write could be hidden by a marked one.
	let multi = MultiTransactionImpl::testing();
	stored(&multi, view_row(1), 1);

	let pre = resolved_pre(
		&multi,
		|commit| {
			commit.set_absent(vec![(view_row(1), value(2))]).unwrap();
			commit.set(vec![(view_row(1), value(3))]).unwrap();
		},
		&view_row(1),
	);

	assert_eq!(pre, SetPre::Present(value(1)));
}
