// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::CommitVersion, interface::catalog::id::buffer::QueueId, key::queue::QueueDeduplicationKey,
};
use reifydb_value::util::cowvec::CowVec;

use super::*;

fn make_key(s: &str) -> TaggedKey {
	QueueDeduplicationKey::new(QueueId(1), s.as_bytes().iter().map(|b| !b).collect::<Vec<u8>>()).into()
}

fn make_bytes(s: &str) -> EncodedBytes {
	EncodedBytes(CowVec::new(s.as_bytes().to_vec()))
}

#[test]
fn the_distinct_key_fast_path_agrees_with_the_collision_path() {
	let distinct = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("a"),
			pre: SetPre::Unknown,
		},
		Delta::Set {
			key: make_key("key_b"),
			bytes: make_bytes("b"),
			pre: SetPre::Unknown,
		},
		Delta::remove_announced(make_key("key_c"), make_bytes("c")),
	];

	let fast = optimize_deltas(distinct.clone(), &BTreeMap::new());
	let collided = optimize_collided(distinct.clone(), &BTreeMap::new());

	assert_eq!(fast.len(), distinct.len(), "a run of distinct keys must keep every delta");
	assert_eq!(
		fast.iter().map(|delta| delta.key().clone()).collect::<Vec<_>>(),
		collided.iter().map(|delta| delta.key().clone()).collect::<Vec<_>>(),
		"both paths must emit the same keys in the same order"
	);
}

#[test]
fn a_repeated_key_still_reaches_the_collision_path() {
	let repeated = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("first"),
			pre: SetPre::Unknown,
		},
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("second"),
			pre: SetPre::Unknown,
		},
	];

	let optimized = optimize_deltas(repeated, &BTreeMap::new());

	assert_eq!(optimized.len(), 1, "a repeated key must collapse to a single delta");
	match &optimized[0] {
		Delta::Set {
			bytes,
			..
		} => assert_eq!(&bytes.0[..], b"second", "the later write must win"),
		other => panic!("expected a set, got {other:?}"),
	}
}

#[test]
fn delta_log_sourcing_cancels_an_insert_delete_pair() {
	let from_delta_log = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value1"),
			pre: SetPre::Unknown,
		},
		Delta::remove_announced(make_key("key_a"), make_bytes("value1")),
	];

	let optimized = optimize_deltas(from_delta_log, &BTreeMap::new());

	assert!(optimized.is_empty(), "the delta-log path sees both writes and cancels them");
}

#[test]
fn pending_writes_sourcing_emits_a_tombstone_for_the_same_transaction() {
	let from_pending_writes = vec![Delta::remove_announced(make_key("key_a"), make_bytes("value1"))];

	let optimized = optimize_deltas(from_pending_writes, &BTreeMap::new());

	assert_eq!(
		optimized.len(),
		1,
		"the pending-writes path only keeps the latest write per key, so the Set is gone before \
		 optimize_deltas runs and the Remove survives as a tombstone"
	);
	assert!(matches!(optimized[0], Delta::Remove { .. }));
}

#[test]
fn test_insert_delete_cancellation() {
	let deltas = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value1"),
			pre: SetPre::Unknown,
		},
		Delta::remove_announced(make_key("key_a"), make_bytes("value1")),
	];

	let optimized = optimize_deltas(deltas, &BTreeMap::new());

	assert_eq!(optimized.len(), 0);
}

#[test]
fn test_update_delete_keeps_tombstone() {
	let deltas = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value1"),
			pre: SetPre::Present(make_bytes("value1")),
		},
		Delta::remove_announced(make_key("key_a"), make_bytes("value1")),
	];

	let optimized = optimize_deltas(deltas, &BTreeMap::new());

	assert_eq!(optimized.len(), 1);
	match &optimized[0] {
		Delta::Remove {
			key,
			announce: RemoveAnnounce::Announced {
				pre,
			},
		} => {
			assert_eq!(key, &make_key("key_a"));
			assert_eq!(
				pre.0.as_slice(),
				b"value1",
				"coalescing must carry the pre-image through, or commit log announces a delete with no before-image"
			);
		}
		other => panic!("Expected an announced Delta::Remove, got {other:?}"),
	}
}

#[test]
fn test_update_silent_remove_keeps_tombstone_and_stays_silent() {
	let deltas = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value1"),
			pre: SetPre::Present(make_bytes("value1")),
		},
		Delta::remove_silent(make_key("key_a")),
	];

	let optimized = optimize_deltas(deltas, &BTreeMap::new());

	assert_eq!(optimized.len(), 1);
	match &optimized[0] {
		Delta::Remove {
			key,
			announce,
		} => {
			assert_eq!(key, &make_key("key_a"));
			assert_eq!(
				*announce,
				RemoveAnnounce::Silent,
				"coalescing must not promote a silent removal into an announced one"
			);
		}
		other => panic!("Expected Delta::Remove, got {other:?}"),
	}
}

#[test]
fn test_update_coalescing() {
	let deltas = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value1"),
			pre: SetPre::Unknown,
		},
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value2"),
			pre: SetPre::Unknown,
		},
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value3"),
			pre: SetPre::Unknown,
		},
	];

	let optimized = optimize_deltas(deltas, &BTreeMap::new());

	assert_eq!(optimized.len(), 1);
	match &optimized[0] {
		Delta::Set {
			key,
			bytes,
			..
		} => {
			assert_eq!(key, &make_key("key_a"));
			assert_eq!(bytes.0.as_slice(), b"value3");
		}
		_ => panic!("Expected Set delta"),
	}
}

#[test]
fn test_insert_update_delete() {
	let deltas = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value1"),
			pre: SetPre::Unknown,
		},
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value2"),
			pre: SetPre::Unknown,
		},
		Delta::remove_announced(make_key("key_a"), make_bytes("value2")),
	];

	let optimized = optimize_deltas(deltas, &BTreeMap::new());

	assert_eq!(optimized.len(), 0);
}

#[test]
fn test_multiple_keys() {
	let deltas = vec![
		Delta::Set {
			key: make_key("key_a"),
			bytes: make_bytes("value1"),
			pre: SetPre::Unknown,
		},
		Delta::Set {
			key: make_key("key_b"),
			bytes: make_bytes("value2"),
			pre: SetPre::Unknown,
		},
		Delta::remove_announced(make_key("key_a"), make_bytes("value1")),
		Delta::Set {
			key: make_key("key_c"),
			bytes: make_bytes("value3"),
			pre: SetPre::Unknown,
		},
	];

	let optimized = optimize_deltas(deltas, &BTreeMap::new());

	assert_eq!(optimized.len(), 2);
}

fn set(key: &str, bytes: &str, pre: SetPre) -> Delta {
	Delta::Set {
		key: make_key(key),
		bytes: make_bytes(bytes),
		pre,
	}
}

fn committed(entries: &[(&str, &str)]) -> BTreeMap<TaggedKey, EncodedBytes> {
	entries.iter().map(|(key, bytes)| (make_key(key), make_bytes(bytes))).collect()
}

#[test]
fn an_unmarked_committed_key_set_then_removed_is_removed_with_the_committed_pre_image() {
	let deltas = vec![
		set("key_a", "overwrite_a", SetPre::Unknown),
		Delta::remove_announced(make_key("key_a"), make_bytes("overwrite_a")),
		set("key_b", "overwrite_b", SetPre::Unknown),
		Delta::remove_unobserved(make_key("key_b"), make_bytes("overwrite_b")),
		set("key_c", "overwrite_c", SetPre::Unknown),
		Delta::remove_silent(make_key("key_c")),
		set("key_d", "fresh_d", SetPre::Unknown),
		Delta::remove_announced(make_key("key_d"), make_bytes("fresh_d")),
	];

	let optimized = optimize_deltas(
		deltas,
		&committed(&[("key_a", "committed_a"), ("key_b", "committed_b"), ("key_c", "committed_c")]),
	);

	assert_eq!(
		optimized,
		vec![
			Delta::remove_announced(make_key("key_a"), make_bytes("committed_a")),
			Delta::remove_unobserved(make_key("key_b"), make_bytes("committed_b")),
			Delta::remove_silent(make_key("key_c")),
		]
	);
}

#[test]
fn a_known_present_tag_wins_over_the_committed_read() {
	let deltas = vec![
		set("key_a", "overwrite_a", SetPre::Present(make_bytes("overwrite_a"))),
		Delta::remove_announced(make_key("key_a"), make_bytes("overwrite_a")),
	];

	let optimized = optimize_deltas(deltas, &committed(&[("key_a", "committed_a")]));

	assert_eq!(optimized, vec![Delta::remove_announced(make_key("key_a"), make_bytes("overwrite_a"))]);
}

#[test]
fn a_known_pre_image_on_the_first_set_decides_a_set_then_remove_without_the_committed_read() {
	let deltas = vec![
		set("key_a", "new_a", SetPre::Absent),
		Delta::remove_announced(make_key("key_a"), make_bytes("new_a")),
		set("key_b", "new_b", SetPre::Present(make_bytes("tagged_b"))),
		Delta::remove_announced(make_key("key_b"), make_bytes("new_b")),
	];

	let optimized = optimize_deltas(deltas, &committed(&[("key_a", "committed_a"), ("key_b", "committed_b")]));

	assert_eq!(optimized, vec![Delta::remove_announced(make_key("key_b"), make_bytes("tagged_b"))]);
}

#[test]
fn three_delta_folds_keep_the_knowledge_of_the_first_delta() {
	let present = || SetPre::Present(make_bytes("tagged"));
	let deltas = vec![
		set("key_a", "a1", SetPre::Absent),
		Delta::remove_announced(make_key("key_a"), make_bytes("a1")),
		set("key_a", "a2", SetPre::Unknown),
		set("key_b", "b1", present()),
		set("key_b", "b2", SetPre::Unknown),
		Delta::remove_announced(make_key("key_b"), make_bytes("b2")),
		Delta::remove_announced(make_key("key_c"), make_bytes("committed_c")),
		set("key_c", "c1", SetPre::Unknown),
		Delta::remove_announced(make_key("key_c"), make_bytes("c1")),
		set("key_d", "d1", present()),
		set("key_d", "d2", SetPre::Unknown),
		Delta::remove_announced(make_key("key_e"), make_bytes("committed_e")),
		set("key_e", "e1", SetPre::Unknown),
		set("key_f", "f1", SetPre::Unknown),
		Delta::remove_announced(make_key("key_f"), make_bytes("f1")),
		set("key_f", "f2", SetPre::Unknown),
	];

	let optimized = optimize_deltas(deltas, &committed(&[("key_c", "committed_c"), ("key_f", "committed_f")]));

	assert_eq!(
		optimized,
		vec![
			set("key_a", "a2", SetPre::Absent),
			Delta::remove_announced(make_key("key_b"), make_bytes("tagged")),
			Delta::remove_announced(make_key("key_c"), make_bytes("committed_c")),
			set("key_d", "d2", present()),
			set("key_e", "e1", SetPre::Unknown),
			set("key_f", "f2", SetPre::Unknown),
		]
	);
}

#[test]
fn a_set_after_a_set_then_remove_publishes_an_unknown_pre_image() {
	let deltas = vec![
		set("key_a", "a1", SetPre::Present(make_bytes("tagged_a"))),
		Delta::remove_announced(make_key("key_a"), make_bytes("a1")),
		set("key_a", "a2", SetPre::Unknown),
	];

	let optimized = optimize_deltas(deltas, &BTreeMap::new());

	assert_eq!(optimized, vec![set("key_a", "a2", SetPre::Unknown)]);
}
fn entry(delta: Delta) -> DeltaEntry {
	DeltaEntry {
		delta,
		version: CommitVersion(1),
	}
}

fn unknown(key: &str, bytes: &str) -> Delta {
	Delta::Set {
		key: make_key(key),
		bytes: make_bytes(bytes),
		pre: SetPre::Unknown,
	}
}

fn sources(layers: &[CommitLayer]) -> Vec<u64> {
	layers.iter().map(|layer| layer.source.0).collect()
}

#[test]
fn raw_layers_split_the_log_at_each_mark_and_keep_the_last_write_of_a_key_per_layer() {
	let log = vec![
		entry(unknown("k", "v1")),
		entry(unknown("a", "a1")),
		entry(unknown("k", "v1b")),
		entry(unknown("k", "v2")),
		entry(unknown("b", "b3")),
	];
	let marks = [(SourceVersion(10), 0), (SourceVersion(20), 3), (SourceVersion(30), 4)];

	let layers = raw_layers(&log, &marks, &BTreeSet::new());

	assert_eq!(sources(&layers), vec![10, 20, 30]);
	assert_eq!(layers[0].deltas, vec![unknown("k", "v1b"), unknown("a", "a1")]);
	assert_eq!(layers[1].deltas, vec![unknown("k", "v2")]);
	assert_eq!(layers[2].deltas, vec![unknown("b", "b3")]);
}

#[test]
fn raw_layers_are_empty_for_one_layer_and_skip_rebased_keys() {
	let log = vec![entry(unknown("k", "v1")), entry(unknown("meta", "m1")), entry(unknown("k", "v2"))];

	assert!(raw_layers(&log, &[(SourceVersion(10), 0)], &BTreeSet::new()).is_empty());
	let skipped = BTreeSet::from([make_key("meta")]);
	let layers = raw_layers(&log, &[(SourceVersion(10), 0), (SourceVersion(20), 2)], &skipped);
	assert_eq!(layers[0].deltas, vec![unknown("k", "v1")], "the rebased key must stay out of every layer");
}

#[test]
fn raw_layers_merge_neighbouring_marks_of_one_source() {
	let log = vec![entry(unknown("a", "a1")), entry(unknown("b", "b1")), entry(unknown("c", "c2"))];
	let one_source = [(SourceVersion(10), 0), (SourceVersion(10), 1)];
	let two_sources = [(SourceVersion(10), 0), (SourceVersion(10), 1), (SourceVersion(20), 2)];

	assert!(raw_layers(&log, &one_source, &BTreeSet::new()).is_empty(), "one source is a plain commit");
	let layers = raw_layers(&log, &two_sources, &BTreeSet::new());
	assert_eq!(sources(&layers), vec![10, 20]);
	assert_eq!(layers[0].deltas, vec![unknown("a", "a1"), unknown("b", "b1")]);
}

#[test]
fn finalize_layers_chain_each_pre_to_the_value_the_layer_before_left() {
	let raw = vec![
		CommitLayer {
			source: SourceVersion(10),
			deltas: vec![unknown("k", "v1"), unknown("n", "n1")],
		},
		CommitLayer {
			source: SourceVersion(20),
			deltas: vec![unknown("k", "v2"), Delta::remove_announced(make_key("n"), make_bytes("stale"))],
		},
	];
	let resolved = vec![
		Delta::Set {
			key: make_key("k"),
			bytes: make_bytes("v2"),
			pre: SetPre::Present(make_bytes("v0")),
		},
		Delta::Set {
			key: make_key("n"),
			bytes: make_bytes("n1"),
			pre: SetPre::Absent,
		},
	];

	let layers = finalize_layers(&raw, &resolved);

	assert_eq!(
		layers[0].deltas,
		vec![
			Delta::Set {
				key: make_key("k"),
				bytes: make_bytes("v1"),
				pre: SetPre::Present(make_bytes("v0")),
			},
			Delta::Set {
				key: make_key("n"),
				bytes: make_bytes("n1"),
				pre: SetPre::Absent,
			},
		]
	);
	assert_eq!(
		layers[1].deltas,
		vec![
			Delta::Set {
				key: make_key("k"),
				bytes: make_bytes("v2"),
				pre: SetPre::Present(make_bytes("v1")),
			},
			Delta::remove_announced(make_key("n"), make_bytes("n1")),
		]
	);
}

#[test]
fn finalize_layers_drop_a_remove_of_a_key_no_earlier_layer_or_commit_held() {
	let raw = vec![
		CommitLayer {
			source: SourceVersion(10),
			deltas: vec![unknown("k", "v1")],
		},
		CommitLayer {
			source: SourceVersion(20),
			deltas: vec![Delta::remove_announced(make_key("ghost"), make_bytes("x"))],
		},
	];
	let resolved = vec![Delta::Set {
		key: make_key("k"),
		bytes: make_bytes("v1"),
		pre: SetPre::Absent,
	}];

	let layers = finalize_layers(&raw, &resolved);

	assert!(layers[1].deltas.is_empty(), "a remove of an absent key has nothing to retract");
}
