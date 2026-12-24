// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		id::{index::IndexId, object::TableId},
		object::ObjectId,
	},
	key::catalog::index::IndexEntryKey,
	value::index::encoded::EncodedIndexKey,
};

use super::{ranges_before_escalation::RangesBeforeEscalation, *};

fn create_key(s: &str) -> TaggedKey {
	IndexEntryKey::new(
		ObjectId::Table(TableId::persistent(1)),
		IndexId::primary(1u64),
		EncodedIndexKey::new(s.as_bytes()),
	)
	.into()
}

fn create_bound(s: &str) -> TaggedKeyBound {
	TaggedKeyBound::Key(create_key(s))
}

fn create_range(start: &str, end: Bound<&str>) -> TaggedKeyBoundRange {
	let end = match end {
		Bound::Included(e) => Bound::Included(create_bound(e)),
		Bound::Excluded(e) => Bound::Excluded(create_bound(e)),
		Bound::Unbounded => Bound::Unbounded,
	};
	TaggedKeyBoundRange {
		start: Bound::Included(create_bound(start)),
		end,
	}
}

#[test]
fn test_range_merging_overlapping() {
	let mut cm = ConflictManager::new();

	cm.mark_range(create_range("a", Bound::Excluded("c")));
	cm.mark_range(create_range("b", Bound::Excluded("d")));

	assert_eq!(cm.read_ranges.len(), 1);

	let mut cm2 = ConflictManager::new();
	cm2.mark_write(&create_key("a"));
	assert!(cm.has_conflict(&cm2));

	let mut cm3 = ConflictManager::new();
	cm3.mark_write(&create_key("c"));
	assert!(cm.has_conflict(&cm3));
}

#[test]
fn test_range_merging_adjacent() {
	let mut cm = ConflictManager::new();

	cm.mark_range(create_range("a", Bound::Included("b")));
	cm.mark_range(create_range("b", Bound::Included("c")));

	assert_eq!(cm.read_ranges.len(), 1);
}

#[test]
fn test_range_merging_non_overlapping() {
	let mut cm = ConflictManager::new();

	cm.mark_range(create_range("a", Bound::Excluded("b")));
	cm.mark_range(create_range("c", Bound::Excluded("d")));

	assert_eq!(cm.read_ranges.len(), 2);
}

#[test]
fn test_range_merging_multiple() {
	let mut cm = ConflictManager::new();

	cm.mark_range(create_range("a", Bound::Excluded("c")));
	cm.mark_range(create_range("e", Bound::Excluded("g")));
	cm.mark_range(create_range("b", Bound::Excluded("f")));

	assert_eq!(cm.read_ranges.len(), 1);
}

#[test]
fn test_escalation_to_read_all() {
	let mut cm = ConflictManager::new();

	for i in 0..=RangesBeforeEscalation::MAX.ranges() {
		let start = format!("{:04}", i * 2);
		let end = format!("{:04}", i * 2 + 1);
		let range = create_range(&start, Bound::Excluded(&end));
		cm.mark_range(range);
	}

	assert!(cm.read_all);
	assert!(cm.read_ranges.is_empty());
}

#[test]
fn test_read_all_skips_further_ranges() {
	let mut cm = ConflictManager::new();

	cm.mark_iter();
	assert!(cm.read_all);

	cm.mark_range(create_range("a", Bound::Excluded("z")));
	assert!(cm.read_ranges.is_empty());
}

#[test]
fn test_ranges_sorted_after_insertion() {
	let mut cm = ConflictManager::new();

	cm.mark_range(create_range("m", Bound::Excluded("n")));
	cm.mark_range(create_range("a", Bound::Excluded("b")));
	cm.mark_range(create_range("z", Bound::Excluded("zz")));

	assert_eq!(cm.read_ranges.len(), 3);

	if let (Bound::Included(start), _) = &cm.read_ranges.ranges[0] {
		assert_eq!(start, &create_bound("a"));
	} else {
		panic!("Expected Included bound");
	}
}

#[test]
fn rollback_clears_the_range_set() {
	let mut cm = ConflictManager::new();
	cm.mark_range(create_range("a", Bound::Excluded("c")));
	assert!(cm.has_range_operations());

	cm.rollback();

	assert!(!cm.has_range_operations());
	assert!(cm.read_ranges.is_empty());
}

#[test]
fn one_write_inside_a_range_among_many_outside_still_conflicts() {
	let mut cm = ConflictManager::new();
	cm.mark_range(create_range("0100", Bound::Excluded("0200")));
	cm.mark_range(create_range("0300", Bound::Excluded("0400")));

	let mut hits = ConflictManager::new();
	for i in 0..40 {
		hits.mark_write(&create_key(&format!("{:04}", 9000 + i)));
	}
	hits.mark_write(&create_key("0150"));
	assert!(cm.has_conflict(&hits), "the one write inside a range must conflict");

	let mut misses = ConflictManager::new();
	for i in 0..40 {
		misses.mark_write(&create_key(&format!("{:04}", 9000 + i)));
	}
	assert!(!cm.has_conflict(&misses), "writes outside every range must not conflict");
}
