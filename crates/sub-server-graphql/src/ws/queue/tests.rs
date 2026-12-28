// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::common::CommitVersion;
use reifydb_runtime::context::clock::MockClock;
use reifydb_transaction::{multi::lease::VersionLeases, staged::StagedBatch};
use reifydb_value::value::change_op::ChangeOp;
use tokio::runtime::Builder;

use super::*;

struct Fixture {
	leases: Arc<VersionLeases>,
	clock: MockClock,
	queue: ChangeQueue,
}

fn fixture(commits_max: usize) -> Fixture {
	let clock = MockClock::from_millis(1_000);
	let limits = QueueLimits {
		commits_max,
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
		let lease = self.leases.try_acquire(CommitVersion(version), CommitVersion(0)).unwrap();
		vec![StagedBatch {
			op: ChangeOp::Insert,
			layout: Arc::new(RowLayout::default()),
			rows: Vec::new(),
			lease: Some(lease),
		}]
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
fn commits_leave_in_the_order_they_came() {
	let f = fixture(10);
	assert!(f.queue.push(vec![f.commit(5), f.commit(6)]));
	assert!(f.queue.push(vec![f.commit(7)]));
	assert_eq!([f.next_version(), f.next_version(), f.next_version()], [5, 6, 7]);
}

#[test]
fn a_waiting_commit_holds_its_version_until_it_is_dropped() {
	// Let go in the queue, the nested reads of the commit fail with a version nobody can read.
	let f = fixture(10);
	f.queue.push(vec![f.commit(5), f.commit(6)]);
	assert_eq!(f.leases.active_min(), Some(CommitVersion(5)));
	drop(f.next());
	assert_eq!(f.leases.active_min(), Some(CommitVersion(6)));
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
fn the_last_commit_that_fits_is_taken_and_the_next_one_ends_the_subscription() {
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
