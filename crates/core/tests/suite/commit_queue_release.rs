// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	commit::queue::CommitQueue,
	event::{EventListener, transaction::PostCommitEvent},
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	delta::{Delta, SetPre},
	interface::catalog::{id::buffer::RingBufferId, storage::StorageId},
	key::row::partitioned::PartitionedRowKey,
	metrics::collect::MetricsCollector,
};
use reifydb_runtime::context::clock::Clock;
use reifydb_value::{
	byte_size::ByteSize,
	util::cowvec::CowVec,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use reifydb_wal::lsn::Lsn;

const COMMITS: u64 = 1100;

fn v(version: u64) -> CommitVersion {
	CommitVersion(version)
}

fn commit(queue: &CommitQueue, version: u64) {
	let delta = Delta::Set {
		key: PartitionedRowKey::new(
			StorageId::RingBuffer(RingBufferId::persistent(7)),
			Partition::from_encoded(&[1]),
			RowNumber(version),
		)
		.into(),
		bytes: EncodedBytes(CowVec::new(vec![0])),
		pre: SetPre::Absent,
	};
	let at = ChangeVersion {
		commit: v(version),
		source: v(version).into(),
	};
	queue.on(&PostCommitEvent::new(
		CowVec::new(vec![delta]),
		at,
		Lsn::new(version),
		DateTime::default(),
		CowVec::new(Vec::new()),
	));
}

fn bytes(queue: &CommitQueue) -> u64 {
	let mut samples = Vec::new();
	queue.collect(&mut samples);
	samples.iter()
		.find(|sample| sample.scope == "commit_queue" && sample.metric == "bytes")
		.and_then(|sample| sample.reading.heap_bytes())
		.expect("the commit queue reports its held bytes")
}

#[test]
fn an_advance_past_1024_entries_drops_their_bytes_before_it_returns() {
	// Freed bytes must leave the count before advance returns, otherwise the next publish evicts on a stale total.
	let queue = CommitQueue::new(ByteSize::from_mib(256), true, v(0), 16, Clock::Real);
	let reader = queue.position("reader");
	for version in 1..=COMMITS {
		commit(&queue, version);
	}
	let held = bytes(&queue);
	assert!(held > 0, "the commits must pile up behind the reader, held {held} bytes");

	reader.advance(v(COMMITS));

	assert_eq!(bytes(&queue), 0, "a reader past every entry leaves no byte counted once advance returns");
}
