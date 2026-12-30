// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::bytes::{EncodedBytes, SHAPE_HEADER_SIZE, write_storage_time},
};
use reifydb_flow::operator::sink::{RowWrite, RowWrites};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	actors::pending::Pending,
	interface::catalog::{
		flow::OperatorId, id::object::ViewId, ringbuffer::EvictionVisibility, storage::StorageId,
	},
	key::row::{RowKey, partitioned::PartitionedRowKey},
	state::timer::TimerKind,
};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_testing::engine::TestEngine;
use reifydb_value::{
	util::cowvec::CowVec,
	value::{datetime::DateTime, duration::Duration, partition::Partition, row_number::RowNumber},
};

use super::{ROW_SCAN_ROWS, RowScans};
use crate::{
	operator::sink::row_ttl::{
		RowTtl,
		source::{AddressKind, KeySource},
	},
	transaction::{FlowTransaction, substrate::tests::persist, tests::FlowTxn},
};

const OP: OperatorId = OperatorId(1);
const VIEW: StorageId = StorageId::View(ViewId(1));

fn line() -> DateTime {
	DateTime::from_nanos(10_000 * 1_000_000_000)
}

fn source(partitioned: bool) -> KeySource {
	KeySource {
		storage: VIEW,
		kind: AddressKind::Row,
		partitioned,
	}
}

fn ttl(partitioned: bool) -> RowTtl {
	RowTtl::new(OP, ViewId(1), Duration::from_seconds_const(1), EvictionVisibility::Silent, source(partitioned))
}

fn key(row: u64) -> EncodedKey {
	RowKey::encoded(VIEW, RowNumber(row))
}

fn key_in(partition: &Option<Partition>, row: u64) -> EncodedKey {
	match partition {
		Some(partition) => PartitionedRowKey::encoded(VIEW, partition.clone(), RowNumber(row)),
		None => key(row),
	}
}

fn row_at(seconds: i64) -> EncodedBytes {
	let mut bytes = vec![0; SHAPE_HEADER_SIZE];
	write_storage_time(&mut bytes, DateTime::from_nanos(seconds * 1_000_000_000));
	EncodedBytes(CowVec::new(bytes))
}

fn queue(
	engine: &TestEngine,
	partitioned: bool,
	rows: impl Iterator<Item = (Option<Partition>, u64)>,
) -> OperatorStore {
	let mut txn = engine.flow_txn().deferred();
	let changes = rows
		.map(|(partition, row)| RowWrite {
			key: key_in(&partition, row),
			partition,
			row: RowNumber(row),
			time: Some(DateTime::from_nanos(1_000_000_000)),
			previous: None,
		})
		.collect();
	ttl(partitioned)
		.track(
			&mut txn,
			RowWrites {
				changes,
			},
		)
		.unwrap();
	let store = engine.inner().operator_state();
	persist(&store, &txn.take_pending());
	store
}

fn timer(key: EncodedKey) -> Timer {
	Timer {
		due: DateTime::from_nanos(2_000_000_000),
		kind: TimerKind::RowTtl,
		key,
	}
}

fn scans() -> RowScans {
	let mut scans = RowScans::default();
	scans.enable(true);
	scans
}

#[test]
fn a_fire_is_admitted_only_after_its_rows_were_scanned() {
	// Admitted without an answer, the commit would read every expired row itself.
	let engine = TestEngine::new();
	let store = queue(&engine, false, (1..=3).map(|row| (None, row)));
	let mut scans = scans();
	let due = timer(EncodedKey::new(Vec::new()));

	assert!(!scans.admit(OP, &due, Some(source(false)), line()));
	let asked = scans.request(&store).unwrap().expect("a held timer must be asked for").keys;
	assert_eq!(asked, vec![key(1), key(2), key(3)]);
	assert!(
		!scans.admit(OP, &due, Some(source(false)), line()),
		"a scan without an answer must not admit the fire"
	);
	assert!(scans.request(&store).unwrap().is_none(), "one scan at a time");

	scans.accept(asked.into_iter().map(|key| (key, Some(row_at(1)))).collect());
	assert!(scans.admit(OP, &due, Some(source(false)), line()));
	assert!(!scans.admit(OP, &due, Some(source(false)), line()), "three rows are one page, so exactly one fire");
}

#[test]
fn one_scan_admits_at_most_its_row_limit() {
	// Without the limit a large window expires in one commit.
	let engine = TestEngine::new();
	let rows = ROW_SCAN_ROWS as u64 + 500;
	let store = queue(&engine, false, (1..=rows).map(|row| (None, row)));
	let mut scans = scans();
	let due = timer(EncodedKey::new(Vec::new()));

	assert!(!scans.admit(OP, &due, Some(source(false)), line()));
	let asked = scans.request(&store).unwrap().unwrap().keys;
	assert_eq!(asked.len(), ROW_SCAN_ROWS);
	scans.accept(Vec::new());

	let fires = (0..100).take_while(|_| scans.admit(OP, &due, Some(source(false)), line())).count();
	assert_eq!(fires, ROW_SCAN_ROWS / 1_024, "each fire cuts one page of 1024 rows");
}

#[test]
fn small_partitions_share_one_scan() {
	// One scan per partition would expire a few rows per commit and never catch up.
	let engine = TestEngine::new();
	let partition = |n: u64| Some(Partition::from_encoded(&[n as u8]));
	let store = queue(&engine, true, (1..=50).map(|row| (partition(row), row)));
	let mut scans = scans();
	let due = timer(ttl(true).timer_key());
	assert!(!scans.admit(OP, &due, Some(source(true)), line()));

	let mut asked = scans.request(&store).unwrap().unwrap().keys;
	asked.sort();
	let mut all: Vec<EncodedKey> = (1..=50).map(|row| key_in(&partition(row), row)).collect();
	all.sort();
	assert_eq!(asked, all);
	scans.accept(Vec::new());

	assert!(scans.admit(OP, &due, Some(source(true)), line()), "the one timer of the view must be admitted");
}

#[test]
fn a_row_written_before_or_after_the_answer_is_never_served_from_it() {
	// A served stale row carries its old time, so a refreshed row would be deleted while alive.
	let engine = TestEngine::new();
	let store = queue(&engine, false, (1..=3).map(|row| (None, row)));
	let mut scans = scans();
	scans.admit(OP, &timer(EncodedKey::new(Vec::new())), Some(source(false)), line());
	let asked = scans.request(&store).unwrap().unwrap().keys;

	let mut refreshed = Pending::new();
	refreshed.insert(vec![key(1)], vec![row_at(5_000)]);
	scans.written(&refreshed);
	scans.accept(asked.into_iter().map(|key| (key, Some(row_at(1)))).collect());
	let mut removed = Pending::new();
	removed.remove(vec![key(2)]);
	scans.written(&removed);

	let mut txn = engine.flow_txn().deferred();
	scans.offer(&mut txn);
	assert!(txn.pending().stored_at(&key(1)).is_none(), "written while the scan was running");
	assert!(txn.pending().stored_at(&key(2)).is_none(), "written after the answer came in");
	assert_eq!(txn.pending().stored_at(&key(3)), Some(Some(&row_at(1))));
}

#[test]
fn a_cut_of_scanned_rows_reads_nothing_from_the_store() {
	// The scan is wasted if the commit reads the same rows again.
	let engine = TestEngine::new();
	let store = queue(&engine, false, (1..=3).map(|row| (None, row)));
	let mut scans = scans();
	let due = timer(EncodedKey::new(Vec::new()));
	scans.admit(OP, &due, Some(source(false)), line());
	let asked = scans.request(&store).unwrap().unwrap().keys;
	scans.accept(asked.into_iter().map(|key| (key, Some(row_at(1)))).collect());

	let mut txn = engine.flow_txn().deferred();
	scans.offer(&mut txn);
	let before = txn.storage_counts.get_many_calls;
	let cut = ttl(false).due_cut(&mut txn, &due).unwrap().unwrap();

	assert_eq!(cut.groups.len(), 1);
	assert_eq!(cut.groups[0].keys, vec![key(1), key(2), key(3)]);
	assert_eq!(txn.storage_counts.get_many_calls, before, "a scanned row must not be read again");
}
