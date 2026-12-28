// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::TableId;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};

use super::*;

const ALICE: u8 = 1;
const BOB: u8 = 2;

fn user(number: u8) -> IdentityId {
	IdentityId::generate(&Clock::Mock(MockClock::from_millis(number as u64)), &Rng::seeded(number as u64))
}

fn orders() -> ObjectId {
	ObjectId::Table(TableId::persistent(1))
}

fn items() -> ObjectId {
	ObjectId::Table(TableId::persistent(2))
}

fn hits(resets: &Resets, read_at: u64) -> [bool; 2] {
	[
		resets.happened_after(CommitVersion(read_at), user(ALICE), &[orders()]),
		resets.happened_after(CommitVersion(read_at), user(BOB), &[items()]),
	]
}

#[test]
fn without_a_reset_nothing_has_happened() {
	assert_eq!(hits(&Resets::default(), 0), [false, false]);
}

#[test]
fn a_reset_of_everyone_hits_only_those_that_read_before_it() {
	// Counted for a newer read too, every subscribe after a change would fail for good.
	let resets = Resets::default();
	resets.record(CommitVersion(10), &ResetScope::Everyone);
	assert_eq!(hits(&resets, 9), [true, true]);
	assert_eq!(hits(&resets, 10), [false, false]);
}

#[test]
fn a_reset_of_a_user_or_a_view_leaves_the_others_alone() {
	let resets = Resets::default();
	resets.record(CommitVersion(10), &ResetScope::Identities(vec![user(ALICE)]));
	assert_eq!(hits(&resets, 9), [true, false]);
	resets.record(CommitVersion(12), &ResetScope::Readers(items()));
	assert_eq!(hits(&resets, 11), [false, true]);
}

#[test]
fn an_older_reset_never_hides_a_newer_one() {
	// Two commits can report in the wrong order.
	let resets = Resets::default();
	resets.record(CommitVersion(12), &ResetScope::Everyone);
	resets.record(CommitVersion(10), &ResetScope::Everyone);
	assert_eq!(hits(&resets, 11), [true, true]);
}

#[test]
fn forgetting_old_resets_keeps_the_newer_ones() {
	// Never forgotten, one entry per changed user stays until the server restarts.
	let resets = Resets::default();
	resets.record(CommitVersion(10), &ResetScope::Identities(vec![user(ALICE)]));
	resets.record(CommitVersion(20), &ResetScope::Identities(vec![user(BOB)]));
	resets.forget_until(CommitVersion(15));
	assert_eq!(hits(&resets, 5), [false, true]);
}

#[test]
fn a_user_owns_their_subscriptions_until_they_are_gone() {
	let resets = Resets::default();
	let (first, second, other) =
		(EphemeralSubscriptionId(1), EphemeralSubscriptionId(2), EphemeralSubscriptionId(3));
	resets.own(first, user(ALICE));
	resets.own(second, user(ALICE));
	resets.own(other, user(BOB));
	resets.disown(&second);
	assert_eq!(resets.owned_by(&[user(ALICE)]), [first]);
	let mut both = resets.owned_by(&[user(ALICE), user(BOB)]);
	both.sort();
	assert_eq!(both, [first, other]);
}
