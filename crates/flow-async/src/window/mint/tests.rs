// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::util::hash::Hash128;

use super::*;
use crate::operator::state::tests::MockStore;

fn group() -> GroupId {
	GroupId::hashed(Hash128(42))
}

fn other() -> GroupId {
	GroupId::hashed(Hash128(43))
}

fn meta() -> WindowMeta {
	WindowMeta::new()
}

#[test]
fn a_row_records_every_window_it_joined_and_never_the_same_one_twice() {
	let mut meta = meta();
	let mut mint = Mint::new(&mut meta);
	let mut store = MockStore::default();

	mint.record_membership(&mut store, group(), RowNumber(7), 100).unwrap();
	mint.record_membership(&mut store, group(), RowNumber(7), 200).unwrap();
	mint.record_membership(&mut store, group(), RowNumber(7), 100).unwrap();

	assert_eq!(mint.membership(&mut store, group(), RowNumber(7)).unwrap(), vec![100, 200]);
}

#[test]
fn a_row_that_joined_no_window_reports_an_empty_membership() {
	let mut meta = meta();
	let mut mint = Mint::new(&mut meta);
	let mut store = MockStore::default();

	assert!(mint.membership(&mut store, group(), RowNumber(7)).unwrap().is_empty());
}

#[test]
fn membership_is_scoped_to_its_group() {
	let mut meta = meta();
	let mut mint = Mint::new(&mut meta);
	let mut store = MockStore::default();

	mint.record_membership(&mut store, group(), RowNumber(7), 100).unwrap();

	assert!(mint.membership(&mut store, other(), RowNumber(7)).unwrap().is_empty());
}
