// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	delta::{Delta, RemoveAnnounce},
	interface::catalog::id::object::TableId,
	key::row::{RowKey, RowKeyRange},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_transaction_impl::multi::transaction::write::api::MultiWriteStorage;
use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};

use super::*;

fn key(row: u64) -> TaggedKey {
	RowKey::new(TableId::persistent(1), RowNumber(row)).into()
}

fn bytes(value: u8) -> EncodedBytes {
	EncodedBytes(CowVec::new(vec![value]))
}

fn pending(txn: &AdminTransaction, key: &TaggedKey) -> Delta {
	txn.cmd.as_ref().unwrap().pending_writes().get(key).unwrap().delta.clone()
}

#[test]
fn a_set_with_pre_reaches_the_transaction_with_its_pre_image() {
	let mut txn = create_test_admin_transaction();
	DmlTransaction::over(Transaction::Admin(&mut txn))
		.set_with_pre(vec![(key(1), bytes(2), SetPre::Present(bytes(1)))])
		.unwrap();
	assert!(matches!(
		pending(&txn, &key(1)),
		Delta::Set { pre: SetPre::Present(pre), .. } if pre == bytes(1)
	));
}

#[test]
fn a_remove_with_pre_announces_the_callers_pre_image_instead_of_reading_its_own() {
	let mut txn = create_test_admin_transaction();
	DmlTransaction::over(Transaction::Admin(&mut txn)).remove_with_pre(vec![(key(1), bytes(1))]).unwrap();
	assert!(matches!(
		pending(&txn, &key(1)),
		Delta::Remove { announce: RemoveAnnounce::Announced { pre }, .. } if pre == bytes(1)
	));
}

#[test]
fn a_get_sees_a_set_made_in_the_same_transaction_and_none_for_a_missing_key() {
	let mut txn = create_test_admin_transaction();
	let mut dml = DmlTransaction::over(Transaction::Admin(&mut txn));
	dml.set_with_pre(vec![(key(1), bytes(1), SetPre::Absent)]).unwrap();
	assert_eq!(dml.get_tagged(&[key(1), key(2)]).unwrap(), vec![Some(bytes(1)), None]);
}

#[test]
fn a_tagged_remove_announces_the_row_it_reads_and_stays_silent_for_a_missing_key() {
	let mut txn = create_test_admin_transaction();
	let mut dml = DmlTransaction::over(Transaction::Admin(&mut txn));
	dml.set_with_pre(vec![(key(1), bytes(1), SetPre::Absent)]).unwrap();
	dml.remove_tagged(vec![key(1), key(2)]).unwrap();
	assert!(matches!(
		pending(&txn, &key(1)),
		Delta::Remove { announce: RemoveAnnounce::Announced { pre }, .. } if pre == bytes(1)
	));
	assert!(matches!(
		pending(&txn, &key(2)),
		Delta::Remove {
			announce: RemoveAnnounce::Silent,
			..
		}
	));
}

#[test]
fn a_forward_range_sees_rows_written_in_the_same_transaction_in_key_order() {
	let mut txn = create_test_admin_transaction();
	let mut dml = DmlTransaction::over(Transaction::Admin(&mut txn));
	dml.set_with_pre(vec![(key(2), bytes(2), SetPre::Absent), (key(1), bytes(1), SetPre::Absent)]).unwrap();
	let rows: Vec<EncodedBytes> = dml
		.range(RowKeyRange::storage_scan(TableId::persistent(1).into()), 16)
		.unwrap()
		.map(|row| row.unwrap().bytes)
		.collect();
	assert_eq!(rows, vec![bytes(2), bytes(1)], "row keys encode the row number descending");
}
