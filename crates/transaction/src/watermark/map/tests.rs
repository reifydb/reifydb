// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::object::ViewId, object::ObjectId};

use super::*;
use crate::watermark::tests::Stamp;

const OBJECT: ObjectId = ObjectId::View(ViewId(42));

#[test]
fn an_object_that_never_advanced_reads_as_absent_not_as_the_epoch() {
	// Collapsing absent into zero lets a floor of zero cut every row of an object nobody has written to.
	let map = WatermarkMap::<Stamp>::default();

	assert_eq!(map.get(OBJECT), None);

	map.advance(OBJECT, Stamp(0));

	assert_eq!(map.get(OBJECT), Some(Watermark::Settled(Stamp(0))));
}

#[test]
fn a_merge_that_changes_nothing_leaves_nothing_to_persist() {
	// A rejected advance must not count as unpersisted, otherwise an idle object rewrites every entry each sweep.
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(5));
	let (generation, _, _) = map.unpersisted().expect("a first advance must be unpersisted");
	map.mark_persisted(generation, &[]);

	map.advance(OBJECT, Stamp(3));
	assert!(map.unpersisted().is_none(), "a lower advance changed nothing, so there is nothing to write");

	map.advance(OBJECT, Stamp(6));
	assert_eq!(map.unpersisted().map(|(_, entries, _)| entries), Some(vec![(OBJECT, Stamp(6))]));
}

#[test]
fn reading_the_unpersisted_entries_does_not_count_as_persisting_them() {
	// A sweep whose write fails must find the same entries again, or the advance is lost until the next one.
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(9));

	let (generation, entries, _) = map.unpersisted().expect("a fresh advance must be unpersisted");
	assert_eq!(entries, vec![(OBJECT, Stamp(9))]);
	assert!(map.unpersisted().is_some(), "reading the entries must not mark them persisted");

	map.mark_persisted(generation, &[]);
	assert!(map.unpersisted().is_none());
}

#[test]
fn a_provisional_hydrate_is_replaced_by_the_first_live_advance_even_when_lower() {
	// The rows that justified a saved provisional value may be gone, so the first live value must win exactly once.
	let map = WatermarkMap::<Stamp>::default();
	map.hydrate(vec![(OBJECT, Stamp(9))], HydrateRule::Provisional);

	assert_eq!(map.get(OBJECT), Some(Watermark::Provisional(Stamp(9))));

	map.advance(OBJECT, Stamp(3));
	assert_eq!(map.get(OBJECT), Some(Watermark::Settled(Stamp(3))));

	map.advance(OBJECT, Stamp(1));
	assert_eq!(map.get(OBJECT), Some(Watermark::Settled(Stamp(3))), "after the replace, max must win again");
}

#[test]
fn a_floor_hydrate_is_settled_at_once_and_never_lowered_by_a_late_advance() {
	// A ttl floor restored on restart must hold before any write, or rows the floor had passed come back to life.
	let map = WatermarkMap::<Stamp>::default();
	map.hydrate(vec![(OBJECT, Stamp(9))], HydrateRule::Floor);

	assert_eq!(map.get(OBJECT), Some(Watermark::Settled(Stamp(9))));

	map.advance(OBJECT, Stamp(3));
	assert_eq!(map.get(OBJECT), Some(Watermark::Settled(Stamp(9))));
}

#[test]
fn a_hydrated_entry_is_readable_but_never_needs_persisting() {
	// Hydrated rows are already in the store, so counting them as unpersisted rewrites them on every restart.
	let map = WatermarkMap::<Stamp>::default();
	map.hydrate(vec![(OBJECT, Stamp(5))], HydrateRule::Floor);

	assert_eq!(map.entries(), vec![(OBJECT, Stamp(5))]);
	assert!(map.unpersisted().is_none());
}

#[test]
fn a_hydrate_never_lowers_a_value_already_held() {
	// A live advance that landed before the hydrate is newer than anything saved, so the saved value must not undo
	// it.
	let map = WatermarkMap::<Stamp>::default();
	map.advance(OBJECT, Stamp(9));

	map.hydrate(vec![(OBJECT, Stamp(5))], HydrateRule::Provisional);

	assert_eq!(map.get(OBJECT), Some(Watermark::Settled(Stamp(9))));
}
