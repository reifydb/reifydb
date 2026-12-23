// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroU64, thread::spawn};

use super::*;

#[test]
fn a_write_landing_while_a_flush_persists_survives_the_settle() {
	// Settle must drop only what it froze, and a remove of an in-flight row must stay a delete, never erase the
	// frozen copy.
	let reached = Arc::new(Barrier::new(2));
	let resume = Arc::new(Barrier::new(2));
	let hooks = FlushProbe::Testing(Arc::new(WriteDuringApply {
		reached: Arc::clone(&reached),
		resume: Arc::clone(&resume),
	}));
	let (store, _guard) = buffered_disk(BufferLimits::default(), hooks, OperatorPersistentConfig::opened);
	write(&store, &[insert(OP, 1, "one"), insert(OP, 2, "two")]);

	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	write(&store, &[replace(1, "newer"), remove(OP, 2), insert(OP, 3, "three")]);
	resume.wait();
	flusher.join().expect("the first flush completes");

	assert_eq!(buffered(&store, 1), BufferedState::Row(row("newer")), "settle wiped a write it never froze");
	assert_eq!(buffered(&store, 2), BufferedState::Tombstone, "a remove of an in-flight row must stay a delete");
	assert_eq!(buffered(&store, 3), BufferedState::Row(row("three")));
	assert_eq!(on_disk(&store, 2), Some(row("two")), "the frozen copy must land as it was frozen");

	let after = store.state_get(OP, &[state(1), state(2), state(3)]).unwrap();
	assert_eq!(after, vec![Some(row("newer")), None, Some(row("three"))]);

	let second = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	resume.wait();
	second.join().expect("the second flush completes");

	assert_eq!(on_disk(&store, 1), Some(row("newer")));
	assert_eq!(on_disk(&store, 2), None, "the remove written during the first flush never reached sqlite");
	assert_eq!(on_disk(&store, 3), Some(row("three")));
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO);
}

#[test]
fn the_dirty_and_buffer_counters_hold_exactly_the_write_that_raced_the_flush() {
	// The freeze must move the frozen bytes out of the counters, otherwise the flusher keeps firing or never fires.
	let reached = Arc::new(Barrier::new(2));
	let resume = Arc::new(Barrier::new(2));
	let hooks = FlushProbe::Testing(Arc::new(WriteDuringApply {
		reached: Arc::clone(&reached),
		resume: Arc::clone(&resume),
	}));
	let (store, _guard) = buffered_disk(BufferLimits::default(), hooks, OperatorPersistentConfig::opened);
	write(&store, &[insert(OP, 1, "one"), insert(OP, 2, "two")]);
	let raced = ByteSize::from_bytes((key(3).len() + "three".len()) as u64);

	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	write(&store, &[insert(OP, 3, "three")]);
	resume.wait();
	flusher.join().expect("the first flush completes");

	assert_eq!(store.buffer.dirty(), (raced, 1), "only the raced write may stay dirty after the flush");
	assert_eq!(store.buffer.bytes(), raced, "settle must release exactly the frozen bytes");

	let second = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	resume.wait();
	second.join().expect("the second flush completes");

	assert_eq!(store.buffer.dirty(), (ByteSize::ZERO, 0));
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO);
	assert_eq!(on_disk(&store, 3), Some(row("three")));
}

struct ParkAtFreezeAndApply {
	reached: Arc<Barrier>,
	resume: Arc<Barrier>,
}

impl ParkAtFreezeAndApply {
	fn park(&self) -> Continue {
		self.reached.wait();
		self.resume.wait();
		Continue::Yes
	}
}

impl FlushHooks for ParkAtFreezeAndApply {
	fn on_freeze(&self) -> Continue {
		self.park()
	}

	fn on_apply(&self, _through: Option<Lsn>) -> Continue {
		self.park()
	}
}

fn reads(held: [Option<&str>; 3]) -> (Vec<Option<EncodedPodRow>>, Vec<bool>, Vec<EncodedPodRow>) {
	let got: Vec<Option<EncodedPodRow>> = held.iter().map(|body| body.map(row)).collect();
	(got.clone(), got.iter().map(Option::is_some).collect(), got.into_iter().flatten().collect())
}

fn every_read(store: &BufferedDiskOperatorStore) -> (Vec<Option<EncodedPodRow>>, Vec<bool>, Vec<EncodedPodRow>) {
	let range = || keyspace_range(OP, GroupId::hashed(Hash128(3)), KEYSPACE);
	let got = store.state_get(OP, &[state(1), state(2), state(3)]).expect("the point read answers");
	let probes = [(OP, state(1)), (OP, state(2)), (OP, state(3))];
	let exists = store.state_exists(&probes).expect("the probe answers");
	let paged: Vec<EncodedPodRow> = store
		.pages(range(), RowLimit::new(NonZeroU64::new(16).expect("a non-zero page")))
		.expect("the page answers")
		.items
		.into_iter()
		.map(|(_, row)| row)
		.collect();
	let mut backward: Vec<EncodedPodRow> =
		store.state_last_iter(range()).map(|item| item.expect("the backward read answers").1).collect();
	backward.reverse();
	assert_eq!(backward, paged, "the backward read must be the reverse of the forward page");
	(got, exists, paged)
}

#[test]
fn every_read_answers_the_newest_write_once_while_a_flush_is_frozen_applied_and_settled() {
	// Without the frozen rows staying readable until settle, a read in the window misses a row or serves an old.
	let reached = Arc::new(Barrier::new(2));
	let resume = Arc::new(Barrier::new(2));
	let hooks = FlushProbe::Testing(Arc::new(ParkAtFreezeAndApply {
		reached: Arc::clone(&reached),
		resume: Arc::clone(&resume),
	}));
	let (store, _guard) = buffered_disk(BufferLimits::default(), hooks, OperatorPersistentConfig::opened);
	let flush = |inside: &dyn Fn(usize)| {
		let flusher = {
			let store = store.clone();
			spawn(move || store.flush_once())
		};
		for stage in 0..2 {
			reached.wait();
			inside(stage);
			resume.wait();
		}
		flusher.join().expect("the flush completes");
	};
	write(&store, &[insert(OP, 1, "old"), insert(OP, 2, "two")]);
	flush(&|_| {});
	write(&store, &[replace(1, "new"), remove(OP, 2), insert(OP, 3, "three")]);
	let frozen = reads([Some("new"), None, Some("three")]);
	let raced = reads([Some("new"), Some("back"), None]);

	flush(&|stage| match stage {
		0 => {
			assert_eq!(on_disk(&store, 1), Some(row("old")), "the freeze stage runs before the apply");
			assert_eq!(every_read(&store), frozen, "frozen rows must answer over the older sqlite rows");
			write(&store, &[insert(OP, 2, "back"), remove(OP, 3)]);
			assert_eq!(every_read(&store), raced, "a write during the freeze must answer over frozen rows");
		}
		_ => {
			assert_eq!(on_disk(&store, 3), Some(row("three")), "the apply stage runs after the apply");
			assert_eq!(every_read(&store), raced, "an applied row must be served once and stay removed");
		}
	});

	assert_eq!(buffered(&store, 1), BufferedState::Absent, "the settle must release the frozen row");
	assert_eq!(every_read(&store), raced, "the settle must leave the raced writes over the applied rows");
	flush(&|_| {});
	assert_eq!((on_disk(&store, 2), on_disk(&store, 3)), (Some(row("back")), None));
	assert_eq!(every_read(&store), raced, "the second flush must leave the same rows readable from sqlite");
}
