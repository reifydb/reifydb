// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::History;
use crate::change::entry::{Change, OperationType};

#[derive(Debug, PartialEq)]
struct Item {
	revision: u8,
	name: &'static str,
}

fn created(revision: u8, name: &'static str) -> Change<Item> {
	Change {
		pre: None,
		post: Some(Item {
			revision,
			name,
		}),
		op: OperationType::Create,
	}
}

fn renamed(revision: u8, from: &'static str, to: &'static str) -> Change<Item> {
	Change {
		pre: Some(Item {
			revision,
			name: from,
		}),
		post: Some(Item {
			revision,
			name: to,
		}),
		op: OperationType::Update,
	}
}

fn dropped(revision: u8, name: &'static str) -> Change<Item> {
	Change {
		pre: Some(Item {
			revision,
			name,
		}),
		post: None,
		op: OperationType::Delete,
	}
}

fn find_a(changes: &[Change<Item>]) -> Option<u8> {
	changes.find_latest(|item| item.name, "a").map(|item| item.revision)
}

#[test]
fn a_key_no_change_mentions_is_neither_found_nor_gone() {
	// Gone would hide the committed object, so an unmentioned key must leave the answer to the cache.
	for changes in [vec![], vec![created(1, "b")], vec![dropped(1, "b")]] {
		assert_eq!(find_a(&changes), None, "{changes:?}");
		assert!(!changes.is_gone(|item| item.name, "a"), "{changes:?}");
	}
}

#[test]
fn a_created_or_updated_key_is_found() {
	for changes in [vec![created(1, "a")], vec![renamed(1, "a", "a")], vec![renamed(1, "b", "a")]] {
		assert_eq!(find_a(&changes), Some(1), "{changes:?}");
		assert!(!changes.is_gone(|item| item.name, "a"), "{changes:?}");
	}
}

#[test]
fn a_dropped_key_is_gone_even_when_this_transaction_created_it() {
	for changes in [vec![dropped(1, "a")], vec![created(1, "a"), dropped(1, "a")]] {
		assert_eq!(find_a(&changes), None, "{changes:?}");
		assert!(changes.is_gone(|item| item.name, "a"), "{changes:?}");
	}
}

#[test]
fn a_renamed_key_is_gone_even_when_this_transaction_created_it() {
	// Without the old name ending the search, an older record would answer for a name nobody holds.
	for changes in [vec![renamed(1, "a", "b")], vec![created(1, "a"), renamed(1, "a", "b")]] {
		assert_eq!(find_a(&changes), None, "{changes:?}");
		assert!(changes.is_gone(|item| item.name, "a"), "{changes:?}");
	}
}

#[test]
fn a_key_taken_again_returns_the_new_holder() {
	for departure in [dropped(1, "a"), renamed(1, "a", "b")] {
		let changes = [created(1, "a"), departure, created(2, "a")];
		assert_eq!(find_a(&changes), Some(2), "{changes:?}");
		assert!(!changes.is_gone(|item| item.name, "a"), "{changes:?}");
	}
}

#[test]
fn a_later_change_to_another_key_does_not_hide_this_one() {
	let changes = [created(1, "a"), created(2, "b"), dropped(2, "b")];
	assert_eq!(find_a(&changes), Some(1));
	assert!(!changes.is_gone(|item| item.name, "a"));
}

#[test]
fn the_newest_state_of_a_key_wins() {
	let changes = [created(1, "a"), renamed(1, "a", "b")];
	assert_eq!(changes.find_latest(|item| item.revision, 1).map(|item| item.name), Some("b"));
}

fn find_all_a(changes: &[Change<Item>]) -> Vec<u8> {
	changes.find_all_latest(|item| item.name, "a", |item| item.revision).iter().map(|item| item.revision).collect()
}

#[test]
fn a_list_holds_every_member_of_the_key_and_no_other() {
	let changes = [created(1, "a"), created(2, "b"), created(3, "a")];
	assert_eq!(find_all_a(&changes), [3, 1]);
}

#[test]
fn a_dropped_member_leaves_the_list_and_keeps_the_others() {
	// Without the drop ending its member, a revoked role would stay active until commit.
	let changes = [created(1, "a"), created(2, "a"), dropped(1, "a")];
	assert_eq!(find_all_a(&changes), [2]);
}

#[test]
fn a_member_created_again_is_listed_exactly_once() {
	let changes = [created(1, "a"), dropped(1, "a"), created(1, "a")];
	assert_eq!(find_all_a(&changes), [1]);
}

#[test]
fn a_member_shared_with_a_newer_key_stays_in_the_list() {
	// Without the key deciding first, granting one role to two users would hide the older grant.
	for newer in [created(1, "b"), dropped(1, "b")] {
		let changes = [created(1, "a"), newer];
		assert_eq!(find_all_a(&changes), [1], "{changes:?}");
	}
}
