// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		id::{buffer::QueueId, object::ViewId},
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
use reifydb_value::{
	util::cowvec::CowVec,
	value::{partition::Partition, row_number::RowNumber},
};

use super::DeferredFlowCommit;
use crate::{interceptor::interceptors::Interceptors, multi::transaction::MultiTransaction};

fn batch() -> DeferredFlowCommit {
	DeferredFlowCommit::new(MultiTransaction::testing(), Interceptors::new().post_commit, None)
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
		storage: StorageId::table(1),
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
