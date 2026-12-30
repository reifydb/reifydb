// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::common::CommitVersion;
use reifydb_runtime::context::clock::MockClock;
use reifydb_transaction_api::{multi::lease::VersionLeases, staged::StagedBatch};
use reifydb_value::value::{change_op::ChangeOp, row_number::RowNumber};
use tokio::runtime::Builder;

use super::*;

struct Fixture {
	leases: Arc<VersionLeases>,
	clock: MockClock,
	queue: ChangeQueue,
}

fn fixture(rows_max: usize) -> Fixture {
	let clock = MockClock::from_millis(1_000);
	let limits = QueueLimits {
		rows_max,
		wait_max: Duration::from_seconds(30).unwrap(),
	};
	Fixture {
		leases: VersionLeases::new(),
		queue: ChangeQueue::new(limits, Clock::Mock(clock.clone())),
		clock,
	}
}

impl Fixture {
	fn commit(&self, version: u64) -> StagedCommit {
		self.rows(version, ChangeOp::Insert, &[version])
	}

	fn rows(&self, version: u64, op: ChangeOp, numbers: &[u64]) -> StagedCommit {
		let lease = self.leases.try_acquire(CommitVersion(version), CommitVersion(0)).unwrap();
		vec![StagedBatch {
			op,
			layout: Arc::new(RowLayout::default()),
			rows: numbers.iter().map(|_| Row::new(Default::default(), Default::default())).collect(),
			numbers: Some(numbers.iter().copied().map(RowNumber).collect()),
			lease: Some(lease),
		}]
	}

	fn next_rows(&self) -> Vec<(ChangeOp, Vec<u64>)> {
		match self.next() {
			Queued::Commit(commit) => commit
				.into_iter()
				.map(|batch| (batch.op, batch.numbers.unwrap().iter().map(|number| number.0).collect()))
				.collect(),
			Queued::End(end) => panic!("expected a commit, got {end:?}"),
		}
	}

	fn next(&self) -> Queued {
		Builder::new_current_thread().build().unwrap().block_on(self.queue.next())
	}

	fn next_version(&self) -> u64 {
		match self.next() {
			Queued::Commit(commit) => commit[0].lease.as_ref().unwrap().version().0,
			Queued::End(end) => panic!("expected a commit, got {end:?}"),
		}
	}

	fn next_end(&self) -> SubscriptionEnd {
		match self.next() {
			Queued::End(end) => end,
			Queued::Commit(_) => panic!("expected the end"),
		}
	}
}

#[test]
fn a_commit_in_work_goes_first_and_the_ones_behind_it_leave_as_one() {
	// Joined to the commit in work, a change is lost because its message is already on the way.
	let f = fixture(10);
	assert!(f.queue.push(vec![f.commit(5)]));
	assert_eq!(f.next_version(), 5);
	assert!(f.queue.push(vec![f.commit(6)]));
	assert!(f.queue.push(vec![f.commit(7)]));
	assert_eq!(f.next_version(), 7);
	assert!(f.queue.take().is_none(), "commit 6 must not come again");
}

#[test]
fn a_waiting_commit_holds_its_version_until_it_is_dropped() {
	// Let go in the queue, the nested reads of the commit fail with a version nobody can read.
	let f = fixture(10);
	f.queue.push(vec![f.commit(5)]);
	let in_work = f.next();
	f.queue.push(vec![f.commit(6)]);
	f.queue.push(vec![f.commit(7)]);
	assert_eq!(f.leases.active_min(), Some(CommitVersion(5)));
	drop(in_work);
	assert_eq!(f.leases.active_min(), Some(CommitVersion(7)), "only the newest waiting version is held");
	drop(f.next());
	assert_eq!(f.leases.active_min(), None);
}

#[test]
fn an_end_lets_go_of_every_version_and_comes_next() {
	// Held on after the end, old versions pile up for the whole database.
	let f = fixture(10);
	f.queue.push(vec![f.commit(5), f.commit(6)]);
	f.queue.end(SubscriptionEnd::Closed);
	assert_eq!(f.leases.active_min(), None);
	assert_eq!(f.next_end(), SubscriptionEnd::Closed);
}

#[test]
fn only_the_first_end_counts() {
	// Overwritten by the cleanup that follows, the client never learns the real reason.
	let f = fixture(10);
	f.queue.end(SubscriptionEnd::TooSlow);
	f.queue.end(SubscriptionEnd::Closed);
	assert_eq!(f.next_end(), SubscriptionEnd::TooSlow);
}

#[test]
fn the_last_row_that_fits_is_taken_and_the_next_one_ends_the_subscription() {
	// Dropping only the commit that is too much leaves a hole the client cannot see.
	let f = fixture(2);
	assert!(f.queue.push(vec![f.commit(5), f.commit(6)]));
	assert!(!f.queue.push(vec![f.commit(7)]));
	assert_eq!(f.leases.active_min(), None);
	assert_eq!(f.next_end(), SubscriptionEnd::TooSlow);
	assert!(!f.queue.push(vec![f.commit(8)]), "an ended queue takes nothing more");
	assert_eq!(f.leases.active_min(), None);
}

#[test]
fn a_commit_that_waits_longer_than_the_limit_makes_the_queue_overdue() {
	let f = fixture(10);
	assert!(!f.queue.is_overdue());
	f.queue.push(vec![f.commit(5)]);
	f.clock.advance_millis(30_000);
	assert!(!f.queue.is_overdue(), "exactly the limit is still allowed");
	f.clock.advance_millis(1);
	assert!(f.queue.is_overdue());
}

#[test]
fn a_commit_that_is_being_sent_still_counts_as_waiting() {
	// A socket that takes nothing blocks the one commit in work, with an empty queue behind it.
	let f = fixture(10);
	f.queue.push(vec![f.commit(5)]);
	let in_work = f.next();
	f.clock.advance_millis(30_001);
	assert!(f.queue.is_overdue());
	f.queue.sent();
	drop(in_work);
	assert!(!f.queue.is_overdue());
}

#[test]
fn an_idle_queue_is_never_overdue() {
	let f = fixture(10);
	f.queue.push(vec![f.commit(5)]);
	drop(f.next());
	f.queue.sent();
	f.clock.advance_millis(1_000_000);
	assert!(!f.queue.is_overdue());
}

#[test]
fn changes_of_one_row_count_once_however_many_commits_wait() {
	// Counted per commit, a busy single row ends every slow client although almost nothing waits.
	let f = fixture(2);
	assert!(f.queue.push(vec![f.rows(1, ChangeOp::Insert, &[1])]));
	for version in 2..=100 {
		assert!(f.queue.push(vec![f.rows(version, ChangeOp::Update, &[1])]), "version {version}");
	}
	assert_eq!(f.next_rows(), [(ChangeOp::Insert, vec![1])]);
}

#[test]
fn one_commit_above_the_limit_is_taken_when_nothing_else_waits() {
	// Refused, a client that keeps up is ended because somebody changed many rows at once.
	let f = fixture(2);
	assert!(f.queue.push(vec![f.rows(5, ChangeOp::Insert, &[1, 2, 3])]));
	assert_eq!(f.next_rows(), [(ChangeOp::Insert, vec![1, 2, 3])]);
	assert!(f.queue.push(vec![f.rows(6, ChangeOp::Insert, &[4, 5, 6])]), "the commit in work does not count");
	assert!(!f.queue.push(vec![f.rows(7, ChangeOp::Update, &[4])]), "a second commit falls under the limit again");
	assert_eq!(f.next_end(), SubscriptionEnd::TooSlow);
}

#[test]
fn waiting_commits_that_cancel_out_leave_nothing_behind() {
	// An empty commit sends an empty message, and its old start time ends a client that owes nothing.
	let f = fixture(10);
	f.queue.push(vec![f.rows(5, ChangeOp::Insert, &[1])]);
	f.queue.push(vec![f.rows(6, ChangeOp::Remove, &[1])]);
	assert!(f.queue.take().is_none());
	assert_eq!(f.leases.active_min(), None);
	f.clock.advance_millis(30_001);
	assert!(!f.queue.is_overdue());
	f.queue.push(vec![f.commit(7)]);
	assert!(!f.queue.is_overdue(), "the wait starts again with the next change");
}

#[test]
fn a_merged_commit_waits_since_its_oldest_change() {
	// Counted from the newest, a client that never reads is never ended while changes keep coming.
	let f = fixture(10);
	f.queue.push(vec![f.commit(5)]);
	f.clock.advance_millis(20_000);
	f.queue.push(vec![f.commit(6)]);
	f.clock.advance_millis(10_001);
	assert!(f.queue.is_overdue());
}
