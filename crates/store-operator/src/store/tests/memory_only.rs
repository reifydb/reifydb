// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::flow::OperatorId;
use reifydb_value::byte_size::ByteSize;
use reifydb_wal::lsn::Lsn;

use crate::{
	api::{Flush, StateRead, StateWrite},
	config::MemoryOnlyConfig,
	store::{
		memory_only::MemoryOnlyOperatorStore,
		tests::buffered_disk::{insert, key, remove, row, state},
	},
	types::BufferedState,
};

const OP: OperatorId = OperatorId(21);

fn store() -> MemoryOnlyOperatorStore {
	MemoryOnlyOperatorStore::new(MemoryOnlyConfig {})
}

#[test]
fn a_memory_only_remove_erases_the_row_and_leaves_no_tombstone() {
	// With no sqlite below, a kept tombstone shadows nothing and grows memory with every removed key.
	let store = store();
	store.apply_batch_with_checkpoints(&[insert(OP, 1, "one")], &[], &[], &[], None).unwrap();
	store.apply_batch_with_checkpoints(&[remove(OP, 1)], &[], &[], &[], None).unwrap();

	assert_eq!(store.buffer.lookup(OP, &[&key(1)]), vec![BufferedState::Absent], "the remove left a tombstone");
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO, "the erased row is still counted");
	assert_eq!(store.state_get(OP, &[state(1)]).unwrap(), vec![None]);
}

#[test]
fn a_remove_of_a_key_never_written_leaves_nothing_behind() {
	// Operators remove keys without checking they exist, so a tombstone here would leak on every such remove.
	let store = store();
	store.apply_batch_with_checkpoints(&[remove(OP, 9)], &[], &[], &[], None).unwrap();

	assert_eq!(store.buffer.lookup(OP, &[&key(9)]), vec![BufferedState::Absent]);
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO);
}

#[test]
fn a_memory_only_store_never_flushes_its_rows_away() {
	// Memory is the only copy, so a flush must never drop a row and must never report a saved lsn.
	let store = store();
	store.apply_batch_with_checkpoints(&[insert(OP, 1, "one")], &[], &[], &[], Some(Lsn::new(4))).unwrap();

	store.flush_all();

	assert!(store.begin_flush_pending().wait(), "a memory only store has nothing to wait on at shutdown");
	assert_eq!(store.saved_lsn().unwrap(), None, "a memory only store has no durable copy to claim an lsn for");
	assert_eq!(store.buffer.lookup(OP, &[&key(1)]), vec![BufferedState::Row(row("one"))]);
	assert_eq!(
		store.state_get(OP, &[state(1)]).unwrap(),
		vec![Some(row("one"))],
		"the flush dropped the only copy"
	);
}
