// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, vec};

use reifydb_value::util::{cowvec::CowVec, hash::Hash128};

use super::*;

fn make_key(s: &str) -> EncodedKey {
	EncodedKey::new(s.as_bytes())
}

fn make_value(s: &str) -> EncodedBytes {
	EncodedBytes(CowVec::new(s.as_bytes().to_vec()))
}

fn set_value<'a>(pending: &'a Pending, key: &EncodedKey) -> Option<&'a EncodedBytes> {
	match pending.write_at(key) {
		Some(PendingWrite::Set(value)) => Some(value),
		_ => None,
	}
}

fn removed(pending: &Pending, key: &EncodedKey) -> bool {
	matches!(pending.write_at(key), Some(PendingWrite::Remove { .. }))
}

fn back_page(pending: &Pending, limit: usize) -> Vec<(EncodedKey, PendingWrite)> {
	let mut out = BTreeMap::new();
	pending.collect_range_back(.., limit, &mut out);
	out.into_iter().collect()
}

#[test]
fn a_back_page_returns_the_greatest_keys_of_the_range() {
	let mut pending = Pending::new();
	for n in 1..=5 {
		pending.insert(vec![make_key(&format!("k{n:02}"))], vec![make_value("v")]);
	}

	let keys: Vec<EncodedKey> = back_page(&pending, 2).into_iter().map(|(key, _)| key).collect();

	assert_eq!(keys, vec![make_key("k04"), make_key("k05")]);
}

#[test]
fn a_back_page_wider_than_the_range_returns_every_key() {
	let mut pending = Pending::new();
	for n in 1..=3 {
		pending.insert(vec![make_key(&format!("k{n:02}"))], vec![make_value("v")]);
	}

	let keys: Vec<EncodedKey> = back_page(&pending, 99).into_iter().map(|(key, _)| key).collect();

	assert_eq!(keys, vec![make_key("k01"), make_key("k02"), make_key("k03")]);
}

#[test]
fn test_insert_single_write() {
	let mut pending = Pending::new();
	let key = make_key("key1");
	let value = make_value("value1");

	pending.insert(vec![key.clone()], vec![value.clone()]);

	assert_eq!(set_value(&pending, &key), Some(&value));
	assert!(!removed(&pending, &key));
	assert!(pending.contains_key(&key));
}

#[test]
fn test_insert_multiple_writes() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("key1")], vec![make_value("value1")]);
	pending.insert(vec![make_key("key2")], vec![make_value("value2")]);
	pending.insert(vec![make_key("key3")], vec![make_value("value3")]);

	assert_eq!(set_value(&pending, &make_key("key1")), Some(&make_value("value1")));
	assert_eq!(set_value(&pending, &make_key("key2")), Some(&make_value("value2")));
	assert_eq!(set_value(&pending, &make_key("key3")), Some(&make_value("value3")));
}

#[test]
fn test_insert_overwrites_existing_key() {
	let mut pending = Pending::new();
	let key = make_key("key1");

	pending.insert(vec![key.clone()], vec![make_value("value1")]);
	pending.insert(vec![key.clone()], vec![make_value("value2")]);

	assert_eq!(set_value(&pending, &key), Some(&make_value("value2")));
}

#[test]
fn test_remove_operation() {
	let mut pending = Pending::new();
	let key = make_key("key1");

	pending.remove(vec![key.clone()]);

	assert!(removed(&pending, &key));
	assert!(pending.contains_key(&key));
	assert_eq!(set_value(&pending, &key), None);
}

#[test]
fn test_write_then_remove() {
	let mut pending = Pending::new();
	let key = make_key("key1");

	pending.insert(vec![key.clone()], vec![make_value("value1")]);
	assert_eq!(set_value(&pending, &key), Some(&make_value("value1")));

	pending.remove(vec![key.clone()]);
	assert!(removed(&pending, &key));
	assert_eq!(set_value(&pending, &key), None);
}

#[test]
fn merging_layers_drops_an_absent_mark_on_a_key_an_earlier_layer_already_wrote() {
	// Without dropping it, a row removed in one layer and inserted in the next would commit as never stored.
	let key = make_key("key1");
	let mut earlier = Pending::new();
	earlier.remove(vec![key.clone()]);
	let mut later = Pending::new();
	later.classify(key.clone(), false);
	later.insert(vec![key.clone()], vec![make_value("value1")]);

	let merged = Pending::merged(vec![earlier, later]);

	assert_eq!(merged.pre_at(&key), None);
	assert_eq!(set_value(&merged, &key), Some(&make_value("value1")));
}

#[test]
fn merging_layers_keeps_an_absent_mark_on_a_key_first_written_by_its_own_layer() {
	// Without keeping it, every new row of a merged slice would pay the old-value read again.
	let (first, second) = (make_key("key1"), make_key("key2"));
	let mut earlier = Pending::new();
	earlier.classify(first.clone(), false);
	earlier.insert(vec![first.clone()], vec![make_value("value1")]);
	let mut later = Pending::new();
	later.insert(vec![first.clone()], vec![make_value("value2")]);
	later.classify(second.clone(), false);
	later.insert(vec![second.clone()], vec![make_value("value3")]);

	let merged = Pending::merged(vec![earlier, later]);

	assert_eq!(merged.pre_at(&first), Some(false), "an update in a later layer does not make the row stored");
	assert_eq!(merged.pre_at(&second), Some(false));
}

#[test]
fn test_remove_then_write() {
	let mut pending = Pending::new();
	let key = make_key("key1");

	pending.remove(vec![key.clone()]);
	assert!(removed(&pending, &key));

	pending.insert(vec![key.clone()], vec![make_value("value1")]);
	assert!(!removed(&pending, &key));
	assert_eq!(set_value(&pending, &key), Some(&make_value("value1")));
}

#[test]
fn test_iter_sorted_order() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("zebra")], vec![make_value("z")]);
	pending.insert(vec![make_key("apple")], vec![make_value("a")]);
	pending.insert(vec![make_key("mango")], vec![make_value("m")]);

	let keys: Vec<_> = pending.iter_sorted().map(|(k, _)| k.clone()).collect();

	assert_eq!(keys, vec![make_key("apple"), make_key("mango"), make_key("zebra")]);
}

#[test]
fn test_range_query() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("a")], vec![make_value("1")]);
	pending.insert(vec![make_key("b")], vec![make_value("2")]);
	pending.insert(vec![make_key("c")], vec![make_value("3")]);
	pending.insert(vec![make_key("d")], vec![make_value("4")]);

	let range_keys: Vec<_> = pending.range(make_key("b")..make_key("d")).map(|(k, _)| k.clone()).collect();

	assert_eq!(range_keys, vec![make_key("b"), make_key("c")]);
}

#[test]
fn test_range_query_inclusive() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("a")], vec![make_value("1")]);
	pending.insert(vec![make_key("b")], vec![make_value("2")]);
	pending.insert(vec![make_key("c")], vec![make_value("3")]);

	let range_keys: Vec<_> = pending.range(make_key("a")..=make_key("c")).map(|(k, _)| k.clone()).collect();

	assert_eq!(range_keys, vec![make_key("a"), make_key("b"), make_key("c")]);
}

#[test]
fn test_range_query_empty() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("a")], vec![make_value("1")]);
	pending.insert(vec![make_key("z")], vec![make_value("2")]);

	let range_keys: Vec<_> = pending.range(make_key("m")..make_key("n")).map(|(k, _)| k.clone()).collect();

	assert!(range_keys.is_empty());
}

#[test]
fn test_contains_key() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("key1")], vec![make_value("value1")]);
	pending.remove(vec![make_key("key2")]);

	assert!(pending.contains_key(&make_key("key1")));
	assert!(pending.contains_key(&make_key("key2")));
	assert!(!pending.contains_key(&make_key("key3")));
}

#[test]
fn test_mixed_writes_and_removes() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("write1")], vec![make_value("v1")]);
	pending.remove(vec![make_key("remove1")]);
	pending.insert(vec![make_key("write2")], vec![make_value("v2")]);
	pending.remove(vec![make_key("remove2")]);

	assert_eq!(set_value(&pending, &make_key("write1")), Some(&make_value("v1")));
	assert_eq!(set_value(&pending, &make_key("write2")), Some(&make_value("v2")));
	assert!(removed(&pending, &make_key("remove1")));
	assert!(removed(&pending, &make_key("remove2")));
	assert_eq!(set_value(&pending, &make_key("remove1")), None);
	assert_eq!(set_value(&pending, &make_key("remove2")), None);
}

#[test]
fn test_is_empty() {
	let mut pending = Pending::new();
	assert!(pending.is_empty());

	pending.insert(vec![make_key("key1")], vec![make_value("value1")]);
	assert!(!pending.is_empty());

	let mut tombstones = Pending::new();
	tombstones.remove(vec![make_key("key1")]);
	assert!(!tombstones.is_empty());
}

#[test]
fn test_queue_items_survive_taking_the_pending_and_keep_their_order() {
	let item = |row: u64| PendingQueueItem {
		queue: QueueId(1),
		partition: Partition::from_encoded(&[0]),
		key_hash: None,
		row_number: RowNumber(row),
		encoded: make_value("item"),
	};
	let mut pending = Pending::new();
	pending.admit_queue_items([item(1), item(2)]);
	pending.admit_queue_items([item(3)]);
	let taken = take(&mut pending);
	let rows: Vec<u64> = taken.queue_items().iter().map(|item| item.row_number.0).collect();
	assert_eq!(rows, vec![1, 2, 3]);
	assert!(pending.queue_items().is_empty());
}

#[test]
fn test_iter_sorted_includes_removes() {
	let mut pending = Pending::new();

	pending.insert(vec![make_key("b")], vec![make_value("2")]);
	pending.remove(vec![make_key("a")]);
	pending.insert(vec![make_key("c")], vec![make_value("3")]);

	let items: Vec<_> = pending.iter_sorted().collect();
	assert_eq!(items.len(), 3);

	assert_eq!(items[0].0, &make_key("a"));
	assert!(matches!(items[0].1, PendingWrite::Remove { .. }));

	assert_eq!(items[1].0, &make_key("b"));
	assert!(matches!(items[1].1, PendingWrite::Set(_)));

	assert_eq!(items[2].0, &make_key("c"));
	assert!(matches!(items[2].1, PendingWrite::Set(_)));
}

fn range_of(pending: &Pending) -> Vec<(EncodedKey, Option<EncodedBytes>)> {
	let mut out = BTreeMap::new();
	pending.collect_range(.., &mut out);
	out.into_iter()
		.map(|(key, write)| match write {
			PendingWrite::Set(value) => (key, Some(value)),
			PendingWrite::Remove {
				..
			} => (key, None),
		})
		.collect()
}

#[test]
fn a_read_sees_every_layer_and_the_newest_layer_wins() {
	let mut pending = Pending::new();
	pending.insert(vec![make_key("a"), make_key("b")], vec![make_value("a1"), make_value("b1")]);
	pending.push_layer();
	pending.insert(vec![make_key("a")], vec![make_value("a2")]);
	pending.remove(vec![make_key("b")]);
	pending.push_layer();
	pending.insert(vec![make_key("c")], vec![make_value("c3")]);

	assert_eq!(set_value(&pending, &make_key("a")), Some(&make_value("a2")));
	assert!(removed(&pending, &make_key("b")), "a remove in a newer layer must hide the older set");
	assert_eq!(set_value(&pending, &make_key("c")), Some(&make_value("c3")));
	assert!(pending.contains_key(&make_key("a")));
	assert!(!pending.is_empty());
	assert_eq!(
		range_of(&pending),
		vec![
			(make_key("a"), Some(make_value("a2"))),
			(make_key("b"), None),
			(make_key("c"), Some(make_value("c3"))),
		]
	);
}

#[test]
fn a_back_page_across_layers_returns_the_greatest_keys_once() {
	let writes: Vec<Vec<(&str, Option<&str>)>> = vec![
		vec![("k01", Some("1")), ("k05", Some("1")), ("k09", Some("1"))],
		vec![("k02", Some("2")), ("k09", None), ("k07", Some("2"))],
		vec![("k08", Some("3")), ("k05", Some("3"))],
	];
	let mut layered = Pending::new();
	let mut flat = Pending::new();
	for (index, layer) in writes.iter().enumerate() {
		if index > 0 {
			layered.push_layer();
		}
		for (key, value) in layer {
			for pending in [&mut layered, &mut flat] {
				match value {
					Some(value) => pending.insert(vec![make_key(key)], vec![make_value(value)]),
					None => pending.remove(vec![make_key(key)]),
				}
			}
		}
	}

	for limit in [1, 2, 3, 4, 99] {
		let layered_page: Vec<(EncodedKey, bool)> = back_page(&layered, limit)
			.into_iter()
			.map(|(key, write)| (key, matches!(write, PendingWrite::Set(_))))
			.collect();
		let flat_page: Vec<(EncodedKey, bool)> = back_page(&flat, limit)
			.into_iter()
			.map(|(key, write)| (key, matches!(write, PendingWrite::Set(_))))
			.collect();
		assert_eq!(layered_page, flat_page, "limit {limit}");
	}
	let top: Vec<(EncodedKey, PendingWrite)> = back_page(&layered, 3);
	assert_eq!(
		top.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
		vec![make_key("k07"), make_key("k08"), make_key("k09")]
	);
	assert!(matches!(top[2].1, PendingWrite::Remove { .. }), "k09 was removed in layer 2");
}

#[test]
fn merged_keeps_the_last_write_of_each_key_and_the_first_pre() {
	let first = {
		let mut layer = Pending::new();
		layer.insert(vec![make_key("k"), make_key("a")], vec![make_value("v1"), make_value("a1")]);
		layer.classify(make_key("k"), false);
		layer
	};
	let second = {
		let mut layer = Pending::new();
		layer.insert(vec![make_key("k")], vec![make_value("v2")]);
		layer.classify(make_key("k"), true);
		layer
	};

	let merged = Pending::merged(vec![first, second]);

	let rows: Vec<(EncodedKey, Option<EncodedBytes>)> = merged
		.rows_ordered()
		.map(|(key, write)| {
			let value = match write {
				PendingWrite::Set(value) => Some(value.clone()),
				PendingWrite::Remove {
					..
				} => None,
			};
			(key.clone(), value)
		})
		.collect();
	assert_eq!(
		rows,
		vec![(make_key("k"), Some(make_value("v2"))), (make_key("a"), Some(make_value("a1")))],
		"the last layer's value must win and the first write keeps its place"
	);
	assert_eq!(merged.pre_at(&make_key("k")), Some(false), "the first layer saw the committed pre");
}

#[test]
fn into_layers_gives_each_layer_only_its_own_writes() {
	let mut pending = Pending::new();
	pending.insert(vec![make_key("k")], vec![make_value("v1")]);
	pending.push_layer();
	pending.insert(vec![make_key("other")], vec![make_value("o2")]);
	pending.push_layer();
	pending.insert(vec![make_key("k")], vec![make_value("v3")]);

	let layers = pending.into_layers();

	assert_eq!(layers.len(), 3);
	assert_eq!(range_of(&layers[0]), vec![(make_key("k"), Some(make_value("v1")))]);
	assert_eq!(range_of(&layers[1]), vec![(make_key("other"), Some(make_value("o2")))]);
	assert_eq!(range_of(&layers[2]), vec![(make_key("k"), Some(make_value("v3")))]);
}

fn layered_key(n: usize) -> EncodedKey {
	if n % 3 == 0 {
		let mut bytes = vec![encode_u8(KeyTag::OperatorState as u8)];
		bytes.extend(format!("s{n:02}").into_bytes());
		EncodedKey::new(bytes)
	} else {
		make_key(&format!("r{n:02}"))
	}
}

fn many_layers() -> (Pending, Vec<Vec<(EncodedKey, PendingWrite)>>) {
	let mut pending = Pending::new();
	let mut replay = Vec::new();
	for layer in 0..9usize {
		if layer > 0 {
			pending.push_layer();
		}
		let mut writes = Vec::new();
		for n in (layer % 4..12).step_by(layer % 3 + 1) {
			let key = layered_key(n);
			if (n + layer) % 5 == 0 {
				pending.remove(vec![key.clone()]);
				writes.push((
					key,
					PendingWrite::Remove {
						announce: RemoveVisibility::Announced,
					},
				));
			} else {
				let value = make_value(&format!("v{layer}-{n}"));
				pending.insert(vec![key.clone()], vec![value.clone()]);
				writes.push((key, PendingWrite::Set(value)));
			}
		}
		replay.push(writes);
	}
	(pending, replay)
}

fn shape(write: &PendingWrite) -> Option<Vec<u8>> {
	match write {
		PendingWrite::Set(value) => Some(value.as_slice().to_vec()),
		PendingWrite::Remove {
			..
		} => None,
	}
}

fn newest(replay: &[Vec<(EncodedKey, PendingWrite)>]) -> BTreeMap<EncodedKey, Option<Vec<u8>>> {
	let mut out = BTreeMap::new();
	for writes in replay {
		for (key, write) in writes {
			out.insert(key.clone(), shape(write));
		}
	}
	out
}

#[test]
fn reads_across_many_layers_see_the_newest_write_of_each_key() {
	let (pending, replay) = many_layers();
	let expected = newest(&replay);

	for n in 0..14 {
		let key = layered_key(n);
		assert_eq!(pending.write_at(&key).map(shape), expected.get(&key).cloned(), "point read of key {n}");
	}

	let mut all = BTreeMap::new();
	pending.collect_range(.., &mut all);
	let got: BTreeMap<EncodedKey, Option<Vec<u8>>> = all.iter().map(|(k, w)| (k.clone(), shape(w))).collect();
	assert_eq!(got, expected, "a full range must hold the newest write of every key from every layer");

	let (low, high) = (make_key("r03"), make_key("r09"));
	let mut part = BTreeMap::new();
	pending.collect_range((Bound::Included(&low), Bound::Excluded(&high)), &mut part);
	let want: BTreeMap<_, _> =
		expected.range(low.clone()..high.clone()).map(|(k, v)| (k.clone(), v.clone())).collect();
	let got: BTreeMap<_, _> = part.iter().map(|(k, w)| (k.clone(), shape(w))).collect();
	assert_eq!(got, want, "a bounded range must not pull keys from outside its bounds out of a lower layer");

	for limit in [1, 2, 5, 50] {
		let got: Vec<(EncodedKey, Option<Vec<u8>>)> =
			back_page(&pending, limit).into_iter().map(|(k, w)| (k, shape(&w))).collect();
		let want: Vec<(EncodedKey, Option<Vec<u8>>)> = {
			let mut tail: Vec<_> =
				expected.iter().rev().take(limit).map(|(k, v)| (k.clone(), v.clone())).collect();
			tail.reverse();
			tail
		};
		assert_eq!(got, want, "a back page of {limit} must be the greatest keys with their newest writes");
	}
}

fn forgotten(seed: u128) -> GroupId {
	GroupId::hashed(Hash128(seed))
}

#[test]
fn forget_at_flush_names_each_group_under_the_operator_that_asked() {
	// A group named under the wrong operator would drop a live group of a sibling that shares the id.
	let mut pending = Pending::new();

	pending.forget_at_flush(OperatorId(3), &[forgotten(1), forgotten(2)]);
	pending.forget_at_flush(OperatorId(4), &[forgotten(1)]);

	assert_eq!(
		pending.forgets(),
		&[(OperatorId(3), forgotten(1)), (OperatorId(3), forgotten(2)), (OperatorId(4), forgotten(1))]
	);
}

#[test]
fn merged_keeps_the_forgets_of_every_layer() {
	// A forget dropped here never reaches the commit log, so the closed window keeps its rows for ever.
	let mut pending = Pending::new();
	pending.forget_at_flush(OperatorId(3), &[forgotten(1)]);
	pending.push_layer();
	pending.insert(vec![make_key("k")], vec![make_value("v")]);
	pending.push_layer();
	pending.forget_at_flush(OperatorId(4), &[forgotten(2)]);
	let other = {
		let mut layer = Pending::new();
		layer.forget_at_flush(OperatorId(5), &[forgotten(3)]);
		layer
	};

	let merged = Pending::merged(vec![pending, other]);

	assert_eq!(
		merged.forgets(),
		&[(OperatorId(3), forgotten(1)), (OperatorId(4), forgotten(2)), (OperatorId(5), forgotten(3))],
		"every layer's forgets must survive the merge, in layer order"
	);
}

#[test]
fn into_layers_keeps_each_layers_own_forgets() {
	// A layer split must not move a forget to another layer or lose it with the layer above.
	let mut pending = Pending::new();
	pending.forget_at_flush(OperatorId(3), &[forgotten(1)]);
	pending.push_layer();
	pending.forget_at_flush(OperatorId(3), &[forgotten(2)]);

	let layers = pending.into_layers();

	assert_eq!(layers.len(), 2);
	assert_eq!(layers[0].forgets(), &[(OperatorId(3), forgotten(1))]);
	assert_eq!(layers[1].forgets(), &[(OperatorId(3), forgotten(2))]);
}

#[test]
fn a_pending_holding_only_forgets_is_not_empty() {
	// An empty-looking layer is filtered out before the merge, which would drop the forgets it carries.
	let mut pending = Pending::new();

	pending.forget_at_flush(OperatorId(3), &[forgotten(1)]);

	assert!(!pending.is_empty());
}

#[test]
fn is_empty_except_ignores_only_the_ignored_keys() {
	// A watermark-only pending must count as empty for the skip, while any other write or forget must not.
	let watermark = make_key("wm");
	let ignored = |key: &EncodedKey| *key == watermark;
	let mut pending = Pending::new();
	assert!(pending.is_empty_except(ignored), "an empty pending is empty under any filter");

	pending.insert(vec![make_key("wm")], vec![make_value("1")]);
	assert!(pending.is_empty_except(ignored), "a pending holding only ignored keys must count as empty");
	assert!(!pending.is_empty(), "the ignored write is still there for the commit that carries it");

	pending.push_layer();
	pending.insert(vec![make_key("row")], vec![make_value("2")]);
	assert!(!pending.is_empty_except(ignored), "a real write in an upper layer must force a commit");

	let mut forgetting = Pending::new();
	forgetting.insert(vec![make_key("wm")], vec![make_value("1")]);
	forgetting.forget_at_flush(OperatorId(3), &[forgotten(1)]);
	assert!(!forgetting.is_empty_except(ignored), "a forget must force a commit even beside ignored keys");
}

#[test]
fn a_stored_row_is_unknown_until_it_is_remembered_and_the_first_one_wins() {
	// Unknown and missing must stay apart, otherwise an unread row is logged as an insert.
	let mut pending = Pending::new();
	assert_eq!(pending.stored_at(&make_key("k")), None, "nobody read the key");
	pending.remember(make_key("k"), Some(make_value("committed")));
	pending.remember(make_key("k"), Some(make_value("later")));
	pending.remember(make_key("gone"), None);
	assert_eq!(pending.stored_at(&make_key("k")), Some(Some(&make_value("committed"))));
	assert_eq!(pending.stored_at(&make_key("gone")), Some(None), "the key was read and holds no row");
}

#[test]
fn remembering_a_stored_row_is_not_a_write() {
	// A slice that only read rows must stay empty, otherwise it commits for nothing.
	let mut pending = Pending::new();
	pending.remember(make_key("k"), Some(make_value("committed")));
	assert!(pending.is_empty());
	assert_eq!(pending.len(), 0);
	assert!(!pending.contains_key(&make_key("k")));
}

#[test]
fn merged_keeps_the_stored_row_of_the_first_layer() {
	// Only the first layer read the committed row, so a later one must never replace it.
	let mut pending = Pending::new();
	pending.remember(make_key("k"), Some(make_value("committed")));
	pending.push_layer();
	pending.remember(make_key("k"), Some(make_value("later")));
	pending.remember(make_key("other"), None);

	let merged = Pending::merged(vec![pending]);

	assert_eq!(merged.stored_at(&make_key("k")), Some(Some(&make_value("committed"))));
	assert_eq!(merged.stored_at(&make_key("other")), Some(None));
}

#[test]
fn put_absent_writes_every_row_in_order_and_marks_it_new() {
	// Without the mark the commit reads an old value for every new view row.
	let keys = vec![make_key("b"), make_key("a"), make_key("c")];
	let mut pending = Pending::new();
	pending.put_absent(keys.clone(), vec![make_value("1"), make_value("2"), make_value("3")]);

	assert_eq!(pending.rows_ordered().map(|(key, _)| key.clone()).collect::<Vec<_>>(), keys);
	assert_eq!(set_value(&pending, &keys[1]), Some(&make_value("2")));
	assert!(keys.iter().all(|key| pending.pre_at(key) == Some(false)));
	assert_eq!(pending.bytes(), 6);
}

#[test]
fn put_absent_of_a_repeated_key_keeps_one_new_row_with_the_last_value() {
	// A second entry for one key would commit the row twice and count its bytes twice.
	let key = make_key("k");
	let mut pending = Pending::new();
	pending.put_absent(vec![key.clone(), key.clone()], vec![make_value("first"), make_value("last!!")]);

	assert_eq!(pending.len(), 1);
	assert_eq!(set_value(&pending, &key), Some(&make_value("last!!")));
	assert_eq!(pending.pre_at(&key), Some(false));
	assert_eq!(pending.bytes(), 7);
}

#[test]
fn put_absent_never_marks_a_key_that_was_already_written() {
	// A removed row that comes back is still in the store, so a mark here would hide its old value.
	let (own, below) = (make_key("own"), make_key("below"));
	let mut pending = Pending::new();
	pending.remove(vec![below.clone()]);
	pending.push_layer();
	pending.remove(vec![own.clone()]);
	pending.put_absent(vec![own.clone(), below.clone()], vec![make_value("1"), make_value("2")]);

	assert_eq!(pending.pre_at(&own), None);
	assert_eq!(pending.pre_at(&below), None);
	assert_eq!(set_value(&pending, &own), Some(&make_value("1")));
	assert_eq!(set_value(&pending, &below), Some(&make_value("2")));
}

#[test]
fn a_new_row_stays_new_when_it_is_changed_or_removed_later() {
	// The store never held the row, whatever the same transaction does to it afterwards.
	let (changed, removed) = (make_key("changed"), make_key("removed"));
	let mut pending = Pending::new();
	pending.put_absent(vec![changed.clone(), removed.clone()], vec![make_value("1"), make_value("2")]);
	pending.insert(vec![changed.clone()], vec![make_value("3")]);
	pending.remove(vec![removed.clone()]);

	assert_eq!(pending.pre_at(&changed), Some(false));
	assert_eq!(pending.pre_at(&removed), Some(false));
}

#[test]
fn merged_keeps_a_new_row_mark_only_from_the_first_layer_that_wrote_the_key() {
	// A lost mark costs a read per row; a mark over an earlier write hides a stored old value.
	let (new, returned) = (make_key("new"), make_key("returned"));
	let mut first = Pending::new();
	first.remove(vec![returned.clone()]);
	first.put_absent(vec![new.clone()], vec![make_value("1")]);
	let mut second = Pending::new();
	second.put_absent(vec![returned.clone()], vec![make_value("2")]);
	second.insert(vec![new.clone()], vec![make_value("3")]);

	let merged = Pending::merged(vec![first, second]);

	assert_eq!(merged.pre_at(&new), Some(false));
	assert_eq!(merged.pre_at(&returned), None);
	assert_eq!(set_value(&merged, &new), Some(&make_value("3")));
}

#[test]
fn put_absent_of_a_state_key_keeps_it_with_the_state_and_marks_it_new() {
	// State and rows commit through different paths, so a state key among the rows is never written.
	let key = layered_key(0);
	let mut pending = Pending::new();
	pending.put_absent(vec![key.clone()], vec![make_value("1")]);

	assert_eq!(pending.state_sorted().map(|(key, _)| key.clone()).collect::<Vec<_>>(), vec![key.clone()]);
	assert_eq!(pending.rows_ordered().count(), 0);
	assert_eq!(pending.pre_at(&key), Some(false));
}
