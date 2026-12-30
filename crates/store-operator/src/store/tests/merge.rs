// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, num::NonZeroU64, ops::Bound};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::{RowLimit, WalkStep};
use reifydb_model::key::operator::state::{GroupStateKey, KeyspaceId, group_key::GroupStateRange, mask::KeyspaceMask};
use reifydb_store_api::operator::{
	api::{StateRead, StateWrite},
	types::OperatorWrite,
};
use reifydb_testing_core::keyspace::suffix_bytes;

use super::{
	KEYSPACE, OP, all, body, encoded_order, flush, group, insert, per_group_pages, remove, row, seed_groups,
	store_fixture, sweep_group, sweep_insert, sweep_key,
};
use crate::store::{buffered_disk::BufferedDiskOperatorStore, tests::next_lsn};

fn step(entries: u64) -> WalkStep {
	WalkStep::new(NonZeroU64::new(entries).unwrap())
}

fn limit(rows: u64) -> RowLimit {
	RowLimit::new(NonZeroU64::new(rows).unwrap())
}

fn suffix_of(key: &GroupStateKey) -> u8 {
	key.as_slice()[key.as_slice().len() - 1]
}

fn forward(store: &BufferedDiskOperatorStore, entries: u64) -> Vec<(u8, String)> {
	store.walk(all(), step(entries))
		.map(|item| item.unwrap())
		.map(|(key, row)| (suffix_of(&key), body(&row)))
		.collect()
}

fn backward(store: &BufferedDiskOperatorStore) -> Vec<(u8, String)> {
	store.state_last_iter(all()).map(|item| item.unwrap()).map(|(key, row)| (suffix_of(&key), body(&row))).collect()
}

fn paged(store: &BufferedDiskOperatorStore, rows: u64) -> (Vec<(u8, String)>, bool) {
	let page = store.pages(all(), limit(rows)).unwrap();
	(page.items.into_iter().map(|(key, row)| (suffix_of(&key), body(&row))).collect(), page.has_more)
}

fn replace(suffix: u8, value: &str) -> OperatorWrite {
	match insert(suffix, value) {
		OperatorWrite::Insert {
			operator,
			key,
			post,
		} => OperatorWrite::Replace {
			operator,
			key,
			post,
		},
		_ => unreachable!(),
	}
}

fn write(store: &BufferedDiskOperatorStore, writes: Vec<OperatorWrite>) {
	store.apply_batch_with_checkpoints(&writes, &[], &[], &[], Some(next_lsn())).unwrap();
}

fn interleaved(store: &BufferedDiskOperatorStore) -> Vec<(u8, String)> {
	// Stored 0..=180, every third key rewritten and every fifth removed in memory, 181..=250 only in memory.
	write(store, (0..=180).map(|suffix| insert(suffix, "stored")).collect());
	flush(store);
	write(store, (0..=180).filter(|suffix| suffix % 3 == 0).map(|suffix| replace(suffix, "buffered")).collect());
	write(store, (0..=180).filter(|suffix| suffix % 5 == 0).map(remove).collect());
	write(store, (181..=250).map(|suffix| insert(suffix, "fresh")).collect());
	let mut model: BTreeMap<u8, String> = BTreeMap::new();
	for suffix in 0..=250u8 {
		let value = match suffix {
			181.. => "fresh",
			_ if suffix % 5 == 0 => continue,
			_ if suffix % 3 == 0 => "buffered",
			_ => "stored",
		};
		model.insert(suffix, value.to_string());
	}
	model.into_iter().collect()
}

#[test]
fn a_merge_answers_the_buffer_value_on_an_equal_key_and_hides_a_buffered_remove() {
	// A merge that prefers sqlite on a tie serves a superseded row; one that drops the remove brings back a deleted
	// one.
	let (store, _guard) = store_fixture();
	let model = interleaved(&store);

	assert_eq!(forward(&store, 1024), model, "the walk must answer the buffer over sqlite");
	assert_eq!(paged(&store, 4096), (model.clone(), false), "a page must answer the buffer over sqlite");
	let mut reversed = model;
	reversed.reverse();
	assert_eq!(backward(&store), reversed, "the backward read must answer the buffer over sqlite");
}

#[test]
fn a_page_boundary_on_a_key_in_both_layers_hands_it_out_once_with_the_buffer_value() {
	// A cursor that is inclusive repeats the boundary key; one that skips the loser's copy hands out the stored
	// row.
	let (store, _guard) = store_fixture();
	write(&store, (0..=199).map(|suffix| insert(suffix, "stored")).collect());
	flush(&store);
	write(&store, (0..=199).filter(|suffix| suffix % 2 == 0).map(|suffix| replace(suffix, "buffered")).collect());
	let model: Vec<(u8, String)> = (0..=199u8)
		.map(|suffix| {
			(
				suffix,
				if suffix % 2 == 0 {
					"buffered"
				} else {
					"stored"
				}
				.to_string(),
			)
		})
		.collect();

	for entries in [1, 2, 3, 64] {
		assert_eq!(forward(&store, entries), model, "a walk step of {entries} must hand out each key once");
	}
	for rows in [1, 2, 3, 63, 64, 65, 199, 200] {
		let cut = (rows as usize).min(model.len());
		assert_eq!(paged(&store, rows), (model[..cut].to_vec(), rows < 200), "a page of {rows}");
	}
	let mut reversed = model;
	reversed.reverse();
	assert_eq!(backward(&store), reversed, "the backward read must hand out each key once");
}

#[test]
fn a_backward_merge_is_the_exact_reverse_of_the_forward_one() {
	// A backward cursor shifted by one drops or repeats the row at every refill and no forward one notices.
	let (store, _guard) = store_fixture();
	interleaved(&store);
	let mut reversed = backward(&store);
	reversed.reverse();

	for entries in [1, 2, 3, 7, 64, 1024] {
		assert_eq!(forward(&store, entries), reversed, "a walk step of {entries} against the backward read");
	}
}

#[test]
fn a_group_page_answers_in_encoded_group_order_and_keeps_to_its_mask() {
	// Group bytes are inverted on encode, so a page that sorts by raw group bytes ascending reads groups backwards.
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	let keyspaces =
		[KeyspaceId::JOIN_LEFT, KeyspaceId::JOIN_RIGHT, KeyspaceId::JOIN_PIN, KeyspaceId::GUEST_ACCUMULATOR];
	let mask = KeyspaceMask::of([KeyspaceId::JOIN_LEFT, KeyspaceId::JOIN_PIN, KeyspaceId::GUEST_ACCUMULATOR]);
	let writes = |suffixes: [u64; 2]| -> Vec<OperatorWrite> {
		let mut writes = Vec::new();
		for group in groups {
			for keyspace in keyspaces {
				for suffix in suffixes {
					writes.push(sweep_insert(group, keyspace, suffix, "row"));
				}
			}
		}
		writes
	};
	write(&store, writes([1, 3]));
	flush(&store);
	write(&store, writes([2, 4]));
	let order = encoded_order(&groups);
	assert!(order[0].as_bytes() > order[2].as_bytes(), "encoded group order must be descending raw group bytes");
	let expected: Vec<EncodedKey> = order
		.iter()
		.flat_map(|group| {
			let mut keys: Vec<EncodedKey> = keyspaces
				.iter()
				.filter(|keyspace| mask.holds(**keyspace))
				.flat_map(|keyspace| (1..=4).map(|suffix| sweep_key(*group, *keyspace, suffix)))
				.collect();
			keys.sort();
			keys
		})
		.collect();
	assert_eq!(expected.len(), 36, "three groups, three masked keyspaces, four rows each");

	for rows in [1u64, 2, 5, 8, 35, 36, 37] {
		let page = store.group_pages(OP, &groups, limit(rows), mask).unwrap();
		let got: Vec<EncodedKey> = page.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
		let cut = (rows as usize).min(expected.len());
		assert_eq!(
			got,
			expected[..cut],
			"a group page of {rows} must be the first {cut} rows in encoded order"
		);
		assert_eq!(page.has_more, rows < 36, "a group page of {rows} must say whether rows remain");
	}
}

#[test]
fn a_dropped_operator_reads_empty_from_every_merge_read() {
	// A read that asks sqlite for a dropped operator brings back every row the drop has not yet deleted.
	let (store, _guard) = store_fixture();
	write(&store, (1..=80).map(|suffix| insert(suffix, "stored")).collect());
	flush(&store);
	store.drop_operator(OP).unwrap();

	for entries in [1, 2, 1024] {
		assert_eq!(forward(&store, entries), Vec::new(), "a walk step of {entries} must read empty");
	}
	assert_eq!(paged(&store, 8), (Vec::new(), false), "a page must read empty");
	assert_eq!(backward(&store), Vec::new(), "the backward read must read empty");
	let groups = store.group_pages(OP, &[group()], limit(8), KeyspaceMask::all()).unwrap();
	assert!(groups.items.is_empty() && !groups.has_more, "a group page must read empty");
	flush(&store);
	assert_eq!(forward(&store, 2), Vec::new(), "the drained drop must leave nothing behind in sqlite");
	assert_eq!(backward(&store), Vec::new(), "the drained drop must leave nothing behind for the backward read");
}

fn bounded(start: Bound<u64>, end: Bound<u64>) -> GroupStateRange {
	GroupStateRange::Keyspace {
		group: group(),
		keyspace: KEYSPACE,
		start: start.map(|seed| suffix_bytes(KEYSPACE, seed)),
		end: end.map(|seed| suffix_bytes(KEYSPACE, seed)),
	}
}

#[test]
fn an_inverted_or_closed_range_reads_empty_and_an_inclusive_end_keeps_its_key_in_both_directions() {
	// A cursor clamped onto an inclusive end builds a range a BTreeMap refuses, and an inverted one must not read
	// all.
	let (store, _guard) = store_fixture();
	write(&store, (1..=4).map(|suffix| insert(suffix, "stored")).collect());
	flush(&store);
	write(&store, (5..=8).map(|suffix| insert(suffix, "fresh")).collect());
	let read = |range: GroupStateRange, entries: u64| -> (Vec<u8>, Vec<u8>) {
		let ahead = store.walk(range.clone().for_operator(OP), step(entries));
		let back = store.state_last_iter(range.for_operator(OP));
		(
			ahead.map(|item| suffix_of(&item.unwrap().0)).collect(),
			back.map(|item| suffix_of(&item.unwrap().0)).collect(),
		)
	};

	for entries in [1, 2, 1024] {
		let inverted = read(bounded(Bound::Included(6), Bound::Excluded(3)), entries);
		assert_eq!(inverted, (vec![], vec![]), "an inverted range at step {entries} must read empty");
		let closed = read(bounded(Bound::Excluded(4), Bound::Excluded(4)), entries);
		assert_eq!(closed, (vec![], vec![]), "a range closed on one key at step {entries} must read empty");
		let inclusive = read(bounded(Bound::Included(3), Bound::Included(6)), entries);
		assert_eq!(inclusive, (vec![3, 4, 5, 6], vec![6, 5, 4, 3]), "an inclusive end at step {entries}");
	}
}

#[test]
fn a_group_page_over_more_groups_than_one_stored_statement_holds_answers_the_buffer_over_sqlite_at_any_limit() {
	// Without the buffer merged over every joined statement, a removed row returns or a late group is lost.
	let (store, _guard) = store_fixture();
	let groups: Vec<_> = (1..=100u128).map(sweep_group).collect();
	seed_groups(&store, &groups);
	flush(&store);
	let mut buffered = Vec::new();
	for (at, group) in groups.iter().enumerate() {
		let state = |keyspace, suffix| GroupStateKey::bound_unchecked(sweep_key(*group, keyspace, suffix));
		if at % 3 == 0 {
			buffered.push(OperatorWrite::Remove {
				operator: OP,
				key: state(KeyspaceId::JOIN_LEFT, 1),
			});
		}
		if at % 5 == 0 {
			buffered.push(OperatorWrite::Replace {
				operator: OP,
				key: state(KeyspaceId::JOIN_RIGHT, 2),
				post: row("buffered"),
			});
		}
		if at % 7 == 0 {
			buffered.push(sweep_insert(*group, KeyspaceId::JOIN_LEFT, 3, "fresh"));
		}
	}
	write(&store, buffered);
	let expected = per_group_pages(&store, &groups);
	let count = |value: &str| expected.iter().filter(|(_, body)| body == value).count();
	assert_eq!((expected.len(), count("buffered"), count("fresh")), (381, 20, 15), "400 less 34 plus 15");

	for rows in [1u64, 2, 63, 64, 65, 255, 256, 257, 380, 381, 382] {
		let page = store.group_pages(OP, &groups, limit(rows), KeyspaceMask::all()).unwrap();
		let got: Vec<(GroupStateKey, String)> =
			page.items.into_iter().map(|(key, value)| (key, body(&value))).collect();
		let cut = (rows as usize).min(expected.len());
		assert_eq!(got, expected[..cut], "a group page of {rows} must be the first {cut} merged rows");
		assert_eq!(page.has_more, rows < 381, "a group page of {rows} must say whether rows remain");
	}
}
