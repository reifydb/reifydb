// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::event::{EventListener, transaction::PostCommitEvent};
use reifydb_model::{
	delta::{Delta, SetPre},
	interface::catalog::id::buffer::QueueId,
	internal_error,
	key::{bound::TaggedKeyBoundRange, queue::QueueDeduplicationKey},
};
use reifydb_runtime::{context::RuntimeContext, sync::mutex::Mutex};
use reifydb_value::util::cowvec::CowVec;

use super::*;
use crate::multi::transaction::MultiTransactionImpl;

fn ctx() -> TransactionContext {
	TransactionContext::system(RuntimeContext::testing(0, 0))
}

fn key(name: &str) -> TaggedKey {
	QueueDeduplicationKey::new(QueueId(1), name.as_bytes().iter().map(|b| !b).collect::<Vec<u8>>()).into()
}

fn bytes(text: &str) -> EncodedBytes {
	EncodedBytes(CowVec::new(text.as_bytes().to_vec()))
}

fn appending(tag: &'static str) -> Merge {
	Arc::new(move |row: Option<&EncodedBytes>| {
		let mut out = row.map(|row| row.to_vec()).unwrap_or_default();
		out.extend_from_slice(tag.as_bytes());
		Ok(Merged::Set(EncodedBytes(CowVec::new(out))))
	})
}

fn begin(engine: &MultiTransactionImpl) -> MultiWriteTransactionImpl {
	engine.begin_command(engine.generate_transaction_id()).unwrap()
}

fn seeded(value: &str) -> MultiTransactionImpl {
	let engine = MultiTransactionImpl::testing();
	set(&engine, "meta", value);
	engine
}

fn set(engine: &MultiTransactionImpl, name: &str, value: &str) {
	let mut txn = begin(engine);
	txn.set(vec![(key(name), bytes(value))]).unwrap();
	txn.commit().unwrap();
}

fn merge(engine: &MultiTransactionImpl, tag: &'static str) {
	let mut txn = begin(engine);
	txn.merge(&ctx(), vec![(key("meta"), appending(tag))]).unwrap();
	txn.commit().unwrap();
}

fn stored(engine: &MultiTransactionImpl, name: &str) -> Option<EncodedBytes> {
	begin(engine).get(&ctx(), &[key(name)]).unwrap().pop().flatten().map(|row| row.bytes().clone())
}

fn refused(txn: &mut MultiWriteTransactionImpl) -> String {
	txn.commit().expect_err("the commit is refused").0.code.clone()
}

#[test]
fn racing_merges_of_one_row_all_count_in_commit_order() {
	// Applying a change to the snapshot instead of the newest row would lose the merge that committed first.
	let engine = seeded("v");
	let mut first = begin(&engine);
	let mut second = begin(&engine);
	first.merge(&ctx(), vec![(key("meta"), appending("+first"))]).unwrap();
	second.merge(&ctx(), vec![(key("meta"), appending("+second"))]).unwrap();

	second.commit().expect("a merge never conflicts with a merge");
	first.commit().expect("a merge never conflicts with a merge");

	assert_eq!(stored(&engine, "meta"), Some(bytes("v+second+first")));
}

#[test]
fn a_merge_never_commits_over_a_plain_write_it_did_not_see() {
	// A plain write replaces the row, so a change built for the old row must be refused.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();
	set(&engine, "meta", "replaced");

	assert_eq!(refused(&mut txn), "TXN_001");
	assert_eq!(stored(&engine, "meta"), Some(bytes("replaced")));
}

#[test]
fn a_plain_write_never_commits_over_a_merge_it_did_not_see() {
	// Without the merge in the conflict check the plain write would silently undo it.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.set(vec![(key("meta"), bytes("replaced"))]).unwrap();
	merge(&engine, "+m");

	assert_eq!(refused(&mut txn), "TXN_001");
	assert_eq!(stored(&engine, "meta"), Some(bytes("v+m")));
}

#[test]
fn a_plain_write_conflicts_with_a_merge_of_a_row_nobody_wrote_plainly() {
	// A plain write of the row in the same window would hide a filter that never looks at merged rows.
	let engine = MultiTransactionImpl::testing();
	let mut txn = begin(&engine);
	txn.set(vec![(key("meta"), bytes("replaced"))]).unwrap();
	merge(&engine, "+m");

	assert_eq!(refused(&mut txn), "TXN_001");
	assert_eq!(stored(&engine, "meta"), Some(bytes("+m")));
}

#[test]
fn a_reader_of_a_row_conflicts_with_a_later_merge_of_it() {
	// A decision taken from the old row must never commit after the row changed.
	let engine = seeded("v");
	let mut point = begin(&engine);
	point.get(&ctx(), &[key("meta")]).unwrap();
	point.set(vec![(key("point"), bytes("decided"))]).unwrap();
	let mut range = begin(&engine);
	range.mark_range(TaggedKeyBoundRange::all());
	range.set(vec![(key("range"), bytes("decided"))]).unwrap();
	merge(&engine, "+m");

	assert_eq!(refused(&mut point), "TXN_001");
	assert_eq!(refused(&mut range), "TXN_001");
}

#[test]
fn a_transaction_that_read_the_row_before_merging_it_still_conflicts() {
	// The merge must not wipe the read, otherwise a key generated from the old row is handed out twice.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.get(&ctx(), &[key("meta")]).unwrap();
	txn.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();
	merge(&engine, "+other");

	assert_eq!(refused(&mut txn), "TXN_001");
}

#[test]
fn a_merge_never_hides_a_conflict_on_another_row() {
	// The change is only true while the rows it stands for are, so their conflict must still refuse the commit.
	let engine = seeded("v");
	set(&engine, "row", "r1");
	let mut txn = begin(&engine);
	txn.set(vec![(key("row"), bytes("mine"))]).unwrap();
	txn.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();
	set(&engine, "row", "theirs");

	assert_eq!(refused(&mut txn), "TXN_001");
	assert_eq!(stored(&engine, "meta"), Some(bytes("v")));
}

#[test]
fn two_merges_in_one_transaction_both_count_once() {
	// Keeping only the last change would lose the first statement of a transaction.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.merge(&ctx(), vec![(key("meta"), appending("+a"))]).unwrap();
	txn.merge(&ctx(), vec![(key("meta"), appending("+b")), (key("meta"), appending("+c"))]).unwrap();
	merge(&engine, "+other");
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(bytes("v+other+a+b+c")));
}

#[test]
fn a_transaction_reads_its_own_merge() {
	// A later statement must never decide from the row as it was before the transaction changed it.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();

	let seen = txn.get(&ctx(), &[key("meta")]).unwrap().pop().flatten().map(|row| row.bytes().clone());

	assert_eq!(seen, Some(bytes("v+m")));
}

#[test]
fn a_merge_on_a_row_the_transaction_wrote_stays_a_plain_write() {
	// A row created here must never be merged into a row another transaction created under the same key.
	let engine = MultiTransactionImpl::testing();
	let mut txn = begin(&engine);
	txn.set(vec![(key("meta"), bytes("new"))]).unwrap();
	txn.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();
	let mut rival = begin(&engine);
	rival.merge(&ctx(), vec![(key("meta"), appending("rival"))]).unwrap();
	txn.commit().unwrap();

	assert_eq!(refused(&mut rival), "TXN_001");
	assert_eq!(stored(&engine, "meta"), Some(bytes("new+m")));
}

#[test]
fn a_plain_write_after_a_merge_replaces_it() {
	// Running the change again on top of the plain write would store a value nobody wrote.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();
	txn.set(vec![(key("meta"), bytes("plain"))]).unwrap();
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(bytes("plain")));
}

#[test]
fn a_merge_rolled_back_to_a_savepoint_never_reaches_the_commit() {
	// A refused statement must leave neither its change nor its conflicts behind.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.merge(&ctx(), vec![(key("meta"), appending("+kept"))]).unwrap();
	let savepoint = txn.savepoint();
	txn.merge(&ctx(), vec![(key("meta"), appending("+dropped"))]).unwrap();
	txn.restore_savepoint(savepoint);
	merge(&engine, "+other");
	txn.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(bytes("v+other+kept")));
}

#[test]
fn a_change_that_no_longer_holds_on_the_newest_row_refuses_the_whole_commit() {
	// Storing the other rows of the transaction without its change would tear it.
	let engine = seeded("v");
	let only_on_v: Merge = Arc::new(|row: Option<&EncodedBytes>| {
		Ok(match row {
			Some(row) if *row == bytes("v") => Merged::Set(bytes("mine")),
			_ => Merged::Conflict,
		})
	});
	let mut txn = begin(&engine);
	txn.set(vec![(key("row"), bytes("r1"))]).unwrap();
	txn.merge(&ctx(), vec![(key("meta"), only_on_v)]).unwrap();
	merge(&engine, "+other");

	assert_eq!(refused(&mut txn), "TXN_001");
	assert_eq!(stored(&engine, "row"), None);
	assert_eq!(stored(&engine, "meta"), Some(bytes("v+other")));
}

#[test]
fn a_failing_change_fails_the_commit_and_stores_nothing() {
	// Swallowing the error would commit rows whose metadata was never updated.
	let engine = seeded("v");
	let fails_on_newest: Merge = Arc::new(|row: Option<&EncodedBytes>| match row {
		Some(row) if *row == bytes("v") => Ok(Merged::Set(bytes("mine"))),
		_ => Err(internal_error!("the row does not decode")),
	});
	let mut txn = begin(&engine);
	txn.set(vec![(key("row"), bytes("r1"))]).unwrap();
	txn.merge(&ctx(), vec![(key("meta"), fails_on_newest)]).unwrap();
	merge(&engine, "+other");

	assert_ne!(refused(&mut txn), "TXN_001");
	assert_eq!(stored(&engine, "row"), None);
	merge(&engine, "+later");
	assert_eq!(stored(&engine, "meta"), Some(bytes("v+other+later")));
}

#[test]
fn a_merge_that_removes_the_row_lets_a_racing_merge_start_it_again() {
	// The racing merge must see no row, otherwise it brings back the counts of the removed one.
	let engine = seeded("v");
	let mut starter = begin(&engine);
	starter.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();
	let mut remover = begin(&engine);
	remover.merge(&ctx(), vec![(key("meta"), Arc::new(|_: Option<&EncodedBytes>| Ok(Merged::Remove)))]).unwrap();

	remover.commit().unwrap();
	assert_eq!(stored(&engine, "meta"), None);
	starter.commit().unwrap();

	assert_eq!(stored(&engine, "meta"), Some(bytes("+m")));
}

struct Published(Arc<Mutex<Vec<Delta>>>);

impl EventListener<PostCommitEvent> for Published {
	fn on(&self, event: &PostCommitEvent) {
		self.0.lock().extend(event.deltas().iter().cloned());
	}
}

#[test]
fn a_merge_publishes_the_row_it_stored_and_the_row_it_replaced() {
	// Consumers fed from the snapshot value would drift from what is stored.
	let engine = seeded("v");
	let mut txn = begin(&engine);
	txn.merge(&ctx(), vec![(key("meta"), appending("+m"))]).unwrap();
	merge(&engine, "+other");
	let published = Arc::new(Mutex::new(Vec::new()));
	engine.event_bus.register::<PostCommitEvent, _>(Published(published.clone()));
	txn.commit().unwrap();

	assert_eq!(
		*published.lock(),
		vec![Delta::Set {
			key: key("meta"),
			bytes: bytes("v+other+m"),
			pre: SetPre::Present(bytes("v+other")),
		}]
	);
}
