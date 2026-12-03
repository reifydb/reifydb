// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::multi::done_until::waiters::Waiters;

#[test]
fn duplicate_begin_refcounts_one_slot_instead_of_admitting_twice() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);

	assert_eq!(state.refcount(1), 2, "both begins must be refcounted onto one slot");
	assert_eq!(state.live_range(), Some((1, 1)), "a repeated version must not widen the window");

	state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(done_until.load(Ordering::SeqCst), 0, "one of two holders finishing must not advance");

	state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(done_until.load(Ordering::SeqCst), 1, "the last holder finishing advances the done-until mark");
	assert_eq!(state.live_range(), None, "the consumed version must leave the window");
}

#[test]
fn a_version_never_registered_here_does_not_wedge_the_done_until() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_begin(2, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_begin(4, &done_until, &mut out, AdvanceBudget::Unlimited);

	state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_done(2, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(done_until.load(Ordering::SeqCst), 2, "the done-until mark stops below the live version 4");

	state.process_done(4, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(
		done_until.load(Ordering::SeqCst),
		4,
		"the gap at version 3 must be skipped, not block the done-until mark"
	);
}

#[test]
fn a_snapshot_at_the_done_until_pins_it_until_the_reader_finishes() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(done_until.load(Ordering::SeqCst), 1);

	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_begin(2, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_done(2, &done_until, &mut out, AdvanceBudget::Unlimited);

	assert_eq!(
		done_until.load(Ordering::SeqCst),
		1,
		"version 2 finishing must not advance past the reader still holding version 1"
	);

	state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(done_until.load(Ordering::SeqCst), 2, "releasing the reader lets the done-until mark catch up");
}

#[test]
fn a_window_wider_than_the_ring_grows_instead_of_aliasing() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	let span = INITIAL_SLOTS as u64 + 64;
	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	for version in 2..=span {
		state.process_begin(version, &done_until, &mut out, AdvanceBudget::Unlimited);
		state.process_done(version, &done_until, &mut out, AdvanceBudget::Unlimited);
	}

	assert_eq!(done_until.load(Ordering::SeqCst), 0, "version 1 is still held, so nothing may advance");
	assert_eq!(state.refcount(1), 1, "the held version must survive the regrow intact");
	assert_eq!(state.live_range(), Some((1, span)), "the window must span the whole live range");

	state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(done_until.load(Ordering::SeqCst), span, "releasing version 1 drains the whole window");
	assert_eq!(state.live_range(), None);
}

#[test]
fn a_done_arriving_before_its_begin_cancels_that_begin() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_done(2, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_begin(2, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);

	assert_eq!(
		done_until.load(Ordering::SeqCst),
		2,
		"the early done must satisfy version 2 rather than leave it pending"
	);
}

#[test]
fn capped_advance_stops_at_budget_and_reports_more_work() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	for version in 1..=10 {
		state.process_begin(version, &done_until, &mut out, AdvanceBudget::Unlimited);
	}
	for version in 2..=10 {
		let outcome = state.process_done(version, &done_until, &mut out, AdvanceBudget::Unlimited);
		assert_eq!(outcome, AdvanceOutcome::Complete, "a blocked done-until mark pops nothing");
	}

	let outcome = state.process_done(1, &done_until, &mut out, AdvanceBudget::Capped(4));
	assert_eq!(outcome, AdvanceOutcome::MoreWork, "hitting the pop budget must request deferral");
	assert_eq!(done_until.load(Ordering::SeqCst), 4, "exactly the budgeted pops must have advanced");

	let outcome = state.advance_chunk(&done_until, &mut out, 4);
	assert_eq!(outcome, AdvanceOutcome::MoreWork, "a chunk that fills its budget requests another");
	assert_eq!(done_until.load(Ordering::SeqCst), 8);

	state.drain_remaining(&done_until, &mut out);
	assert_eq!(done_until.load(Ordering::SeqCst), 10, "drain_remaining must reach the true done-until mark");

	let outcome = state.advance_chunk(&done_until, &mut out, 4);
	assert_eq!(outcome, AdvanceOutcome::Complete, "a caught-up chunk must not request another kick");
}

#[test]
fn capped_advance_reports_more_work_when_waiter_cleanup_threshold_exceeded() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	state.process_begin(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	state.process_begin(2, &done_until, &mut out, AdvanceBudget::Unlimited);

	for version in 0..(Waiters::MAX.count() as u64 + 1) {
		state.register_waiter(1_000_000 + version, Arc::new(WaiterHandle::new()), &done_until, &mut out);
	}

	let outcome = state.process_done(2, &done_until, &mut out, AdvanceBudget::Capped(4));
	assert_eq!(
		outcome,
		AdvanceOutcome::MoreWork,
		"an over-threshold waiter map must request the advancer even though no pop happened"
	);

	let outcome = state.process_done(2, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(
		outcome,
		AdvanceOutcome::Complete,
		"Unlimited mode runs cleanup inline and must not ask for deferral"
	);
}

#[test]
fn unlimited_advance_never_reports_more_work() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	for version in 1..=1_000 {
		state.process_begin(version, &done_until, &mut out, AdvanceBudget::Unlimited);
	}
	for version in (2..=1_000).rev() {
		let outcome = state.process_done(version, &done_until, &mut out, AdvanceBudget::Unlimited);
		assert_eq!(outcome, AdvanceOutcome::Complete);
	}
	let outcome = state.process_done(1, &done_until, &mut out, AdvanceBudget::Unlimited);
	assert_eq!(outcome, AdvanceOutcome::Complete, "a thousand-pop burst still completes inline");
	assert_eq!(done_until.load(Ordering::SeqCst), 1_000);
}

#[test]
fn done_until_moved_by_another_path_still_releases_a_passed_over_waiter() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(0);
	let mut out = Vec::new();

	state.register_waiter(5, Arc::new(WaiterHandle::new()), &done_until, &mut out);
	assert!(out.is_empty(), "a waiter ahead of the done-until mark must be enqueued, not released");

	done_until.store(10, Ordering::SeqCst);
	state.advance_chunk(&done_until, &mut out, 4);

	assert_eq!(out.len(), 1, "a waiter the done-until mark passed must be released by the sweep");
	assert!(state.waiters.is_empty(), "the released waiter must leave the map");
}

#[test]
fn repeated_sweeps_at_an_unchanged_done_until_do_not_drop_a_live_waiter() {
	let mut state = DoneUntilState::new();
	let done_until = AtomicU64::new(7);
	let mut out = Vec::new();

	state.register_waiter(9, Arc::new(WaiterHandle::new()), &done_until, &mut out);
	for _ in 0..3 {
		state.advance_chunk(&done_until, &mut out, 4);
	}

	assert!(out.is_empty(), "a waiter above the done-until mark must not be released");
	assert_eq!(state.waiters.len(), 1, "it must still be enqueued");

	done_until.store(9, Ordering::SeqCst);
	state.advance_chunk(&done_until, &mut out, 4);
	assert_eq!(out.len(), 1, "reaching its version releases it");
}

impl DoneUntilState {
	fn refcount(&self, version: u64) -> i32 {
		self.ring[(version & self.mask()) as usize].refcount
	}

	fn live_range(&self) -> Option<(u64, u64)> {
		if self.empty() {
			None
		} else {
			Some((self.tail, self.head))
		}
	}
}
