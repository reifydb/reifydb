// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::{index::IndexId, object::TableId},
		object::ObjectId,
	},
	key::catalog::index::IndexEntryKey,
	lifecycle::floor::QueryFloor,
	value::index::encoded::EncodedIndexKey,
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::util::cowvec::CowVec;

#[test]
fn effective_gc_cutoff_is_lowered_by_a_held_lease_and_nothing_else() {
	let t = TestEngine::new();

	let lagging = CommitVersion(t.query_done_until().0 + 4);
	let lease = t.multi().acquire_version_lease(lagging).expect("leasing at the current head must succeed");

	while t.query_done_until().0 < lagging.0 + 4 {
		let mut bump = t.multi().begin_command(t.multi().generate_transaction_id()).unwrap();
		let key = IndexEntryKey::new(
			ObjectId::Table(TableId::persistent(1)),
			IndexId::primary(1u64),
			EncodedIndexKey::new([1u8]),
		);
		bump.set(vec![(key.into(), EncodedBytes(CowVec::new(vec![1])))]).unwrap();
		bump.commit().unwrap();
	}

	assert_eq!(
		t.effective_gc_cutoff(),
		lagging,
		"a held lease must lower the historical-GC cutoff to the leased version"
	);

	drop(lease);
	assert!(
		t.effective_gc_cutoff().0 >= lagging.0 + 4,
		"with no lease held, nothing may pin the cutoff below the query done until"
	);
}
