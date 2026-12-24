// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::key::typed::{DenseKey, Edge, OpaqueKey};

use super::{CoverageSet, Interval};

fn k(bytes: &str) -> EncodedKey {
	EncodedKey::new(bytes)
}

fn e(bytes: &str) -> Edge<OpaqueKey> {
	Edge::of(bytes)
}

fn successor_of(key: &EncodedKey) -> EncodedKey {
	key.successor().expect("a byte string has no greatest element, so it always has a successor")
}

fn iv(start: &str, end: &str) -> Interval<OpaqueKey> {
	Interval::new(Edge::of(start), Edge::of(end))
}

fn open(start: &str) -> Interval<OpaqueKey> {
	Interval::new(Edge::of(start), Edge::Top)
}

fn snapshot(set: &CoverageSet<OpaqueKey>) -> Vec<Interval<OpaqueKey>> {
	set.iter().collect()
}

#[test]
fn interval_contains_start_but_not_end() {
	let interval = iv("c", "f");
	assert!(interval.contains(&k("c")));
	assert!(interval.contains(&k("e")));
	assert!(!interval.contains(&k("f")));
	assert!(!interval.contains(&k("b")));
}

#[test]
fn interval_with_top_end_contains_every_key_at_or_above_start() {
	let interval = open("c");
	assert!(interval.contains(&k("c")));
	assert!(interval.contains(&k("zzzz")));
	assert!(!interval.contains(&k("b")));
}

#[test]
fn interval_is_empty_when_end_equals_start() {
	assert!(iv("c", "c").is_empty());
	assert!(iv("f", "c").is_empty());
	assert!(!iv("c", "f").is_empty());
	assert!(!open("c").is_empty());
}

#[test]
fn extend_ignores_an_empty_span() {
	let mut set = CoverageSet::new();
	set.extend(e("c"), Edge::of("c"));
	set.extend(e("f"), Edge::of("c"));
	assert_eq!(snapshot(&set), vec![]);
}

#[test]
fn extend_merges_two_touching_intervals() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("c"));
	set.extend(e("c"), Edge::of("f"));
	assert_eq!(snapshot(&set), vec![iv("a", "f")]);
}

#[test]
fn extend_keeps_intervals_one_key_apart_separate() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("b"));
	set.extend(Edge::Key(successor_of(&k("b"))), Edge::of("c"));
	assert_eq!(snapshot(&set), vec![iv("a", "b"), Interval::new(Edge::Key(successor_of(&k("b"))), Edge::of("c"))]);
}

#[test]
fn extend_swallows_every_spanned_interval() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("c"));
	set.extend(e("d"), Edge::of("e"));
	set.extend(e("f"), Edge::of("g"));
	set.extend(e("a"), Edge::of("h"));
	assert_eq!(snapshot(&set), vec![iv("a", "h")]);
}

#[test]
fn extend_inside_an_existing_interval_changes_nothing() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("z"));
	set.extend(e("c"), Edge::of("f"));
	assert_eq!(snapshot(&set), vec![iv("a", "z")]);
}

#[test]
fn extend_to_top_swallows_everything_above() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("c"));
	set.extend(e("f"), Edge::of("g"));
	set.extend(e("a"), Edge::Top);
	assert_eq!(snapshot(&set), vec![open("a")]);
}

#[test]
fn shrink_key_in_the_middle_splits_the_interval() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("z"));
	set.shrink_key(&k("m"));
	assert_eq!(snapshot(&set), vec![iv("a", "m"), Interval::new(Edge::Key(successor_of(&k("m"))), Edge::of("z"))]);
}

#[test]
fn shrink_key_at_interval_start_leaves_the_tail() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("z"));
	set.shrink_key(&k("a"));
	assert_eq!(snapshot(&set), vec![Interval::new(Edge::Key(successor_of(&k("a"))), Edge::of("z"))]);
}

#[test]
fn shrink_key_removes_a_single_key_interval_entirely() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::Key(successor_of(&k("b"))));
	set.shrink_key(&k("b"));
	assert_eq!(snapshot(&set), vec![]);
}

#[test]
fn drop_overlapping_never_splits_an_interval() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("z"));
	set.drop_overlapping(&e("d"), &Edge::of("m"));
	assert_eq!(snapshot(&set), vec![]);
}

#[test]
fn drop_overlapping_removes_every_interval_the_span_touches() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("c"));
	set.extend(e("e"), Edge::of("g"));
	set.extend(e("h"), Edge::of("j"));
	set.extend(e("m"), Edge::of("p"));
	set.drop_overlapping(&e("b"), &Edge::of("i"));
	assert_eq!(snapshot(&set), vec![iv("m", "p")]);
}

#[test]
fn drop_overlapping_leaves_untouched_intervals_alone() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("c"));
	set.extend(e("m"), Edge::of("p"));
	set.drop_overlapping(&e("f"), &Edge::of("m"));
	assert_eq!(snapshot(&set), vec![iv("a", "c"), iv("m", "p")]);
}

#[test]
fn repeated_evict_and_claim_cycles_do_not_grow_the_interval_count() {
	let mut set = CoverageSet::new();
	for _ in 0..64 {
		set.extend(e("a"), Edge::of("z"));
		set.drop_overlapping(&e("d"), &Edge::of("m"));
	}
	assert!(set.len() <= 1, "coverage grew to {} intervals across 64 evict/claim cycles", set.len());
}

#[test]
fn shrink_range_splits_one_interval_into_two() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("z"));
	set.shrink_range(&e("d"), &Edge::of("m"));
	assert_eq!(snapshot(&set), vec![iv("a", "d"), iv("m", "z")]);
}

#[test]
fn shrink_range_removes_whole_intervals_and_clips_the_ends() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("c"));
	set.extend(e("d"), Edge::of("f"));
	set.extend(e("g"), Edge::of("z"));
	set.shrink_range(&e("b"), &Edge::of("h"));
	assert_eq!(snapshot(&set), vec![iv("a", "b"), iv("h", "z")]);
}

#[test]
fn shrink_range_ignores_an_empty_span() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("z"));
	set.shrink_range(&e("c"), &Edge::of("c"));
	assert_eq!(snapshot(&set), vec![iv("a", "z")]);
}

#[test]
fn covering_returns_the_holding_interval() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("c"));
	set.extend(e("e"), Edge::of("g"));
	assert_eq!(set.covering(&k("f")), Some(iv("e", "g")));
	assert_eq!(set.covering(&k("d")), None);
}

#[test]
fn contains_is_false_at_the_exclusive_end() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("c"));
	assert!(set.contains(&k("a")));
	assert!(set.contains(&k("b")));
	assert!(!set.contains(&k("c")));
}

#[test]
fn overlapping_clips_the_low_end() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("z"));
	assert_eq!(set.overlapping(&e("c"), &Edge::of("f")), vec![iv("c", "f")]);
}

#[test]
fn overlapping_clips_the_high_end() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("z"));
	assert_eq!(set.overlapping(&e("a"), &Edge::of("f")), vec![iv("b", "f")]);
}

#[test]
fn overlapping_with_top_hi_returns_every_interval_above_lo() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("c"));
	set.extend(e("f"), Edge::Top);
	assert_eq!(set.overlapping(&e("a"), &Edge::Top), vec![iv("b", "c"), open("f")]);
}

#[test]
fn count_overlapping_matches_overlapping_for_every_query() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("d"));
	set.extend(e("f"), Edge::of("h"));
	set.extend(e("j"), Edge::Top);
	let mut edges: Vec<Edge<OpaqueKey>> =
		["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"].into_iter().map(e).collect();
	edges.push(Edge::Top);
	for lo in &edges {
		for hi in &edges {
			assert_eq!(set.count_overlapping(lo, hi), set.overlapping(lo, hi).len(), "lo={lo:?} hi={hi:?}");
		}
	}
}

#[test]
fn count_overlapping_excludes_intervals_touching_only_at_the_bounds() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("d"));
	set.extend(e("f"), Edge::of("h"));
	assert_eq!(set.count_overlapping(&e("d"), &Edge::of("f")), 0);
	assert_eq!(set.count_overlapping(&e("c"), &Edge::of("g")), 2);
}

#[test]
fn count_overlapping_is_zero_on_an_empty_set_or_an_inverted_query() {
	let empty = CoverageSet::<OpaqueKey>::new();
	assert_eq!(empty.count_overlapping(&e("a"), &Edge::Top), 0);
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("z"));
	assert_eq!(set.count_overlapping(&e("m"), &Edge::of("c")), 0);
	assert_eq!(set.count_overlapping(&e("c"), &Edge::of("c")), 0);
}

#[test]
fn gaps_on_an_empty_set_is_the_whole_query_range() {
	let set = CoverageSet::new();
	assert_eq!(set.gaps(&e("a"), &Edge::of("z")), vec![iv("a", "z")]);
}

#[test]
fn gaps_returns_empty_when_lo_is_not_below_hi() {
	let set = CoverageSet::new();
	assert_eq!(set.gaps(&e("m"), &Edge::of("c")), vec![]);
	assert_eq!(set.gaps(&e("c"), &Edge::of("c")), vec![]);
}

#[test]
fn gaps_and_overlapping_partition_the_query_range() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("d"));
	set.extend(e("f"), Edge::of("h"));
	assert_eq!(set.overlapping(&e("a"), &Edge::of("z")), vec![iv("b", "d"), iv("f", "h")]);
	assert_eq!(set.gaps(&e("a"), &Edge::of("z")), vec![iv("a", "b"), iv("d", "f"), iv("h", "z")]);
}

#[test]
fn gaps_emits_no_zero_width_gap_when_coverage_starts_at_lo() {
	let mut set = CoverageSet::new();
	set.extend(e("a"), Edge::of("d"));
	assert_eq!(set.gaps(&e("a"), &Edge::of("z")), vec![iv("d", "z")]);
}

#[test]
fn gaps_with_top_hi_keeps_the_open_tail() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::of("d"));
	assert_eq!(set.gaps(&e("a"), &Edge::Top), vec![iv("a", "b"), open("d")]);
}

#[test]
fn gaps_with_top_hi_ends_when_coverage_reaches_top() {
	let mut set = CoverageSet::new();
	set.extend(e("b"), Edge::Top);
	assert_eq!(set.gaps(&e("a"), &Edge::Top), vec![iv("a", "b")]);
}
