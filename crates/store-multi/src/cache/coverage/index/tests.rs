// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::key::typed::{Edge, OpaqueKey};

use super::CoverageIndex;
use crate::cache::coverage::interval::Interval;

fn k(bytes: &str) -> EncodedKey {
	EncodedKey::new(bytes)
}

fn e(bytes: &str) -> Edge<OpaqueKey> {
	Edge::of(bytes)
}

fn index() -> CoverageIndex<u8, OpaqueKey> {
	CoverageIndex::new()
}

fn intervals(index: &CoverageIndex<u8, OpaqueKey>, dimension: u8) -> Vec<Interval<OpaqueKey>> {
	index.set(dimension).map(|set| set.iter().collect()).unwrap_or_default()
}

#[test]
fn a_fresh_index_claims_nothing_for_any_dimension() {
	let index = index();
	assert!(index.set(1).is_none());
	assert!(!index.contains(1, &k("c")));
	assert_eq!(index.intervals(), 0);
}

#[test]
fn a_claim_is_confined_to_the_dimension_that_made_it() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));

	assert!(index.contains(1, &k("d")));
	assert!(!index.contains(2, &k("d")));
	assert!(index.set(2).is_none());
}

#[test]
fn extending_the_same_dimension_coalesces_into_one_interval() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));
	index.extend(1, e("f"), Edge::of("j"));

	assert_eq!(intervals(&index, 1), vec![Interval::new(e("c"), Edge::of("j"))]);
	assert_eq!(index.intervals(), 1);
}

#[test]
fn shrinking_one_key_out_of_a_wider_claim_keeps_the_rest() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));

	index.shrink_key(1, &k("d"));

	assert!(index.contains(1, &k("c")));
	assert!(!index.contains(1, &k("d")));
	assert!(index.contains(1, &k("e")));
}

#[test]
fn a_dimension_shrunk_to_nothing_leaves_the_map() {
	let mut index = index();
	index.extend(1, e("c"), Edge::just_past(&k("c")));

	index.shrink_key(1, &k("c"));

	assert!(index.set(1).is_none());
	assert_eq!(index.intervals(), 0);
}

#[test]
fn a_range_shrink_that_empties_a_dimension_leaves_the_map() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));

	index.shrink_range(1, &e("a"), &Edge::of("z"));

	assert!(index.set(1).is_none());
}

#[test]
fn a_range_shrink_that_leaves_a_claim_standing_keeps_the_dimension() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));

	index.shrink_range(1, &e("e"), &Edge::of("z"));

	assert_eq!(intervals(&index, 1), vec![Interval::new(e("c"), Edge::of("e"))]);
}

#[test]
fn shrinking_a_dimension_that_never_claimed_is_inert() {
	let mut index = index();

	index.shrink_key(1, &k("c"));
	index.shrink_range(2, &e("a"), &Edge::Top);

	assert!(index.set(1).is_none());
	assert!(index.set(2).is_none());
}

#[test]
fn removing_a_dimension_drops_every_claim_it_held() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));
	index.extend(1, e("m"), Edge::Top);
	index.extend(2, e("c"), Edge::of("f"));

	index.remove(1);

	assert!(index.set(1).is_none());
	assert!(index.contains(2, &k("d")));
}

#[test]
fn clear_drops_every_dimension() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));
	index.extend(2, e("c"), Edge::of("f"));

	index.clear();

	assert_eq!(index.intervals(), 0);
	assert_eq!(index.iter().count(), 0);
}

#[test]
fn intervals_totals_every_dimension() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));
	index.extend(1, e("m"), Edge::of("p"));
	index.extend(2, e("c"), Edge::of("f"));

	assert_eq!(index.intervals(), 3);
}

#[test]
fn iter_yields_each_dimension_with_its_own_set() {
	let mut index = index();
	index.extend(1, e("c"), Edge::of("f"));
	index.extend(2, e("m"), Edge::of("p"));

	let mut seen: Vec<(u8, Vec<Interval<OpaqueKey>>)> =
		index.iter().map(|(dimension, set)| (dimension, set.iter().collect())).collect();
	seen.sort_by_key(|(dimension, _)| *dimension);

	assert_eq!(
		seen,
		vec![(1, vec![Interval::new(e("c"), Edge::of("f"))]), (2, vec![Interval::new(e("m"), Edge::of("p"))]),]
	);
}
