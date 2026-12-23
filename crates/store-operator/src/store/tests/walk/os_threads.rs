// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::store::tests::FlushAfterFirstPage;

#[test]
fn a_walk_keeps_every_row_when_a_flush_lands_between_its_refills() {
	// Rows kept from before a flush can bring back a row the flush deleted, or skip one it moved.
	let hook = FlushAfterFirstPage::new();
	let (store, _guard) = hooked_store(hook.clone());
	let stored: Vec<OperatorWrite> = (1..=8).map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	let hidden: Vec<OperatorWrite> = [1, 2].into_iter().map(|suffix| remove(suffix)).collect();
	store.apply_batch_with_checkpoints(&hidden, &[], &[], &[], Some(next_lsn())).unwrap();
	hook.arm(&store);

	let rows = walked(&store, 2);

	assert!(!hook.settled_inside_the_read(), "a flush settled while a walk refill was mid-merge");
	assert_eq!(rows, keys(3..=8), "the walk must return each surviving row once, in order");
}

#[test]
fn a_page_keeps_every_row_when_a_flush_lands_between_its_stored_fetches() {
	// A flush that deletes a stored row mid page must not let the page count that row or lose its neighbour.
	let hook = FlushAfterFirstPage::new();
	let (store, _guard) = hooked_store(hook.clone());
	let stored: Vec<OperatorWrite> = (1..=8).map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	let hidden: Vec<OperatorWrite> = [1, 2].into_iter().map(|suffix| remove(suffix)).collect();
	store.apply_batch_with_checkpoints(&hidden, &[], &[], &[], Some(next_lsn())).unwrap();
	hook.arm(&store);

	let page = store.pages(all(), limit(2)).unwrap();

	assert!(!hook.settled_inside_the_read(), "a flush settled while a page was mid-merge");
	let got: Vec<EncodedKey> = page.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
	assert_eq!(got, keys(3..=4), "the page must hold the first two surviving rows");
	assert!(page.has_more, "four more rows survive behind the page");
}
