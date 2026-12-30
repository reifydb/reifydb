// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_model::{
	key::operator::state::{KeyspaceId, group::GroupId, mask::KeyspaceMask, range::ranges_of},
	metrics::scan::StoredRowsRead,
};
use reifydb_store_api::operator::types::{Scan, StagedWrite};

use super::{OP, flush, group, left, open, right, row, sorted, walk};
use crate::persistent::sqlite::SqlitePersistent;

const ASKED: u128 = 150;
const WRITTEN: u128 = 160;

fn spread() -> (SqlitePersistent, Vec<EncodedKeyRange>, Vec<EncodedKey>) {
	let store = open();
	let mut writes = Vec::new();
	let mut expected = Vec::new();
	for g in 1..=WRITTEN {
		writes.push((OP, left(group(g), 1), StagedWrite::Set(row("masked out"))));
		for n in 0..(g % 4) as u64 {
			let key = right(group(g), n);
			if g <= ASKED {
				expected.push(key.as_encoded().clone());
			}
			writes.push((OP, key, StagedWrite::Set(row("asked"))));
		}
	}
	flush(&store, writes);
	let asked: Vec<GroupId> = (1..=ASKED).map(group).collect();
	let ranges = ranges_of(&asked, KeyspaceMask::of([KeyspaceId::JOIN_RIGHT]));
	assert_eq!(ranges.len(), ASKED as usize, "one range per asked group, more than one joined statement holds");
	(store, ranges, sorted(expected))
}

fn first_page(store: &SqlitePersistent, ranges: &[EncodedKeyRange], limit: u64) -> (Vec<EncodedKey>, bool) {
	let batch = store.ranges_batch(OP, ranges, None, limit, Scan::Forward).unwrap();
	(batch.items.into_iter().map(|(key, _)| key.into_encoded()).collect(), batch.has_more)
}

#[test]
fn a_first_page_over_more_groups_than_one_statement_holds_is_the_first_rows_in_key_order_at_any_limit() {
	// Without the limit carried across statements, a page cut inside a later statement skips or repeats a group.
	let (store, ranges, expected) = spread();
	assert_eq!(expected.len(), 225, "150 asked groups hold 0 to 3 asked rows each");

	for limit in 1..=expected.len() as u64 + 1 {
		let cut = (limit as usize).min(expected.len());
		let (served, more) = first_page(&store, &ranges, limit);
		assert_eq!(served, expected[..cut], "a first page of {limit} must be the first {cut} rows by key");
		assert_eq!(more, expected.len() > cut, "a first page of {limit} must say whether rows remain");
	}
}

#[test]
fn ranges_handed_in_backwards_serve_the_same_first_page_as_sorted_ones() {
	// Without sorting the ranges first, the rows of every range after the first come back out of key order.
	let (store, mut ranges, expected) = spread();
	ranges.reverse();

	for limit in [1u64, 64, 65, 200, 225, 1_000] {
		let cut = (limit as usize).min(expected.len());
		assert_eq!(first_page(&store, &ranges, limit), (expected[..cut].to_vec(), expected.len() > cut));
	}
}

#[test]
fn paging_past_a_joined_first_page_never_skips_or_repeats_a_row_in_either_direction() {
	// Without a cursor the later pages honour, the row after a joined first page is skipped or served twice.
	let (store, ranges, expected) = spread();
	let mut reversed = expected.clone();
	reversed.reverse();

	for page in [1u64, 2, 63, 64, 65, 100, 224, 225, 226] {
		assert_eq!(walk(&store, &ranges, page, Scan::Forward), expected, "forward page {page}");
		assert_eq!(walk(&store, &ranges, page, Scan::Backward), reversed, "backward page {page}");
	}
}

#[test]
fn a_joined_first_page_reads_one_row_past_its_limit_and_no_more() {
	// Without the limit in each joined statement, a small page reads every stored row of every asked group.
	let (store, ranges, expected) = spread();

	for limit in [1u64, 5, 64, 100, 150, 224, 225, 1_000] {
		let before = StoredRowsRead::sample();
		let (served, _) = first_page(&store, &ranges, limit);
		let wanted = (limit as usize + 1).min(expected.len());
		assert_eq!(served.len(), wanted.min(limit as usize));
		assert_eq!(before.since(), wanted as u64, "a first page of {limit} must fetch exactly {wanted} rows");
	}
}
