// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_codec::{
	row::{layout::RowLayout, view::Row},
	wire::WireFormat as ClientWireFormat,
};
use reifydb_model::{common::CommitVersion, interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId};
use reifydb_runtime::{
	context::{
		clock::{Clock, MockClock},
		rng::Rng,
	},
	sync::mutex::Mutex,
};
use reifydb_sub_core::{
	registry::{EphemeralSubscriptionRegistry, PromoteResult},
	wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink},
};
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_transaction_api::{
	multi::lease::VersionLeases,
	staged::{StagedBatch, StagedCommit},
};
use reifydb_value::{
	error::Diagnostic,
	value::{
		Value,
		change_op::ChangeOp,
		duration::Duration,
		row_number::RowNumber,
		uuid::Uuid7,
		value_type::{ValueType, field::FieldType},
	},
};

const ID: EphemeralSubscriptionId = EphemeralSubscriptionId(1);
const LINGER: i64 = 100;

type Batch = (ChangeOp, Vec<(u64, i64)>);

#[derive(Clone, Default)]
struct KeepingSink {
	commits: Arc<Mutex<Vec<StagedCommit>>>,
}

impl WireSink for KeepingSink {
	type Format = ();

	fn client_wire_format(_format: ()) -> ClientWireFormat {
		ClientWireFormat::Rbcf
	}

	fn send_ephemeral_subscribed(&self, _ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		DeliveryResult::Delivered
	}

	fn send_change(
		&self,
		_format: (),
		entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery {
		self.commits.lock().extend(entries.into_iter().flat_map(|(_, commits)| commits));
		ChangeDelivery::Delivered {
			failed: Vec::new(),
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		_ephemeral_subscription_id: EphemeralSubscriptionId,
		_reason: Option<Diagnostic>,
	) -> DeliveryResult {
		DeliveryResult::Delivered
	}
}

struct Fixture {
	mock: MockClock,
	leases: Arc<VersionLeases>,
	sink: KeepingSink,
	registry: EphemeralSubscriptionRegistry<KeepingSink>,
}

impl Fixture {
	fn live() -> Self {
		Self::with(false)
	}

	fn warming() -> Self {
		Self::with(true)
	}

	fn with(warming: bool) -> Self {
		let mock = MockClock::from_millis(1000);
		let clock = Clock::Mock(mock.clone());
		let registry = EphemeralSubscriptionRegistry::new(clock.clone());
		let sink = KeepingSink::default();
		registry.ephemeral_subscribe(
			ID,
			Uuid7::generate(&clock, &Rng::seeded(42)),
			sink.clone(),
			(),
			warming,
			Duration::zero(),
			Duration::from_milliseconds(LINGER).unwrap(),
		);
		Self {
			mock,
			leases: VersionLeases::new(),
			sink,
			registry,
		}
	}

	fn deliver(&self, commit: StagedCommit) {
		assert!(matches!(self.registry.try_deliver(&ID, commit), DeliveryResult::Delivered));
	}

	fn commit(&self, version: u64, batches: &[(ChangeOp, &[(u64, i64)])]) {
		let lease = self.leases.try_acquire(CommitVersion(version), CommitVersion(0)).unwrap();
		self.deliver(
			batches.iter()
				.map(|(op, rows)| StagedBatch {
					lease: Some(lease.clone()),
					..batch("v", *op, rows)
				})
				.collect(),
		);
	}

	fn send(&self) -> Vec<StagedCommit> {
		self.mock.advance_millis(LINGER as u64);
		self.registry.flush();
		mem::take(&mut *self.sink.commits.lock())
	}

	fn sent(&self) -> Vec<Vec<Batch>> {
		self.send().iter().map(shown).collect()
	}
}

fn batch(column: &str, op: ChangeOp, rows: &[(u64, i64)]) -> StagedBatch {
	StagedBatch {
		op,
		layout: Arc::new(
			RowLayout::overlay([(column.to_string(), FieldType::from(ValueType::Int64))]).unwrap(),
		),
		rows: rows
			.iter()
			.map(|&(_, value)| Row::new(Default::default(), vec![Value::Int64(value)].into()))
			.collect(),
		numbers: Some(rows.iter().map(|&(number, _)| RowNumber(number)).collect()),
		lease: None,
	}
}

fn unnumbered(value: i64) -> StagedCommit {
	vec![StagedBatch {
		numbers: None,
		..batch("v", ChangeOp::Insert, &[(0, value)])
	}]
}

fn shown(commit: &StagedCommit) -> Vec<Batch> {
	commit.iter()
		.map(|batch| {
			let slot = batch.layout.user_columns().next().unwrap().slot;
			let values = batch.rows.iter().map(|row| match row.value(slot) {
				Value::Int64(value) => value,
				other => panic!("expected Int64, got {other:?}"),
			});
			let numbers: Vec<u64> = match &batch.numbers {
				Some(numbers) => numbers.iter().map(|number| number.0).collect(),
				None => vec![0; batch.rows.len()],
			};
			assert_eq!(numbers.len(), batch.rows.len(), "every row needs its own number");
			(batch.op, numbers.into_iter().zip(values).collect())
		})
		.collect()
}

#[test]
fn a_held_row_that_changes_twice_is_one_update_with_the_newest_values() {
	// Sent as two updates, a throttled client still sees every step between.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Update, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Update, vec![(7, 2)])]]);
}

#[test]
fn a_held_row_that_goes_is_sent_as_its_last_op_only() {
	// Losing REMOVE or LEAVE leaves a row at the client that is gone, mixing them up says deleted for filtered.
	for gone in [ChangeOp::Remove, ChangeOp::Leave] {
		let f = Fixture::live();
		f.commit(1, &[(ChangeOp::Update, &[(7, 1)])]);
		f.commit(2, &[(gone, &[(7, 1)])]);
		assert_eq!(f.sent(), [[(gone, vec![(7, 1)])]]);
	}
}

#[test]
fn a_held_row_that_left_and_was_then_deleted_after_its_return_is_a_remove() {
	// Kept as LEAVE, the client believes a deleted row still exists.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Leave, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Enter, &[(7, 2)])]);
	f.commit(3, &[(ChangeOp::Remove, &[(7, 2)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Remove, vec![(7, 2)])]]);
}

#[test]
fn a_held_row_that_leaves_and_returns_is_an_update() {
	// Sent as ENTER, the client gets a row it already holds.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Leave, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Enter, &[(7, 2)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Update, vec![(7, 2)])]]);
}

#[test]
fn a_row_created_while_waiting_is_one_insert_with_the_newest_values() {
	// An UPDATE that survives here reaches a client that does not know the row.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Insert, vec![(7, 2)])]]);
}

#[test]
fn an_older_row_that_enters_while_waiting_is_one_enter_with_the_newest_values() {
	// Sent as INSERT, the client counts an old row as a new one.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Enter, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Enter, vec![(7, 2)])]]);
}

#[test]
fn a_row_created_and_deleted_while_waiting_is_never_sent() {
	// A REMOVE alone names a row the client never had.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1), (8, 1)])]);
	f.commit(2, &[(ChangeOp::Remove, &[(7, 1)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Insert, vec![(8, 1)])]]);
}

#[test]
fn an_older_row_that_enters_and_leaves_while_waiting_is_never_sent() {
	// Its LEAVE alone names a row the client never had.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Enter, &[(7, 1)]), (ChangeOp::Insert, &[(8, 1)])]);
	f.commit(2, &[(ChangeOp::Leave, &[(7, 1)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Insert, vec![(8, 1)])]]);
}

#[test]
fn a_new_row_pushed_out_while_waiting_is_sent_as_insert_then_leave() {
	// Left out, a client that collects every new row misses this one forever.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	f.commit(3, &[(ChangeOp::Leave, &[(7, 2)]), (ChangeOp::Insert, &[(8, 3)])]);
	assert_eq!(
		f.sent(),
		[[(ChangeOp::Insert, vec![(7, 2)]), (ChangeOp::Leave, vec![(7, 2)]), (ChangeOp::Insert, vec![(8, 3)])]]
	);
}

#[test]
fn a_new_row_pushed_out_and_back_in_is_one_insert() {
	// Sent as ENTER after its INSERT was swallowed, the client never learns the row is new.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Leave, &[(7, 1)])]);
	f.commit(3, &[(ChangeOp::Enter, &[(7, 2)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Insert, vec![(7, 2)])]]);
}

#[test]
fn rows_that_go_come_first_and_new_rows_keep_their_order() {
	// New rows sent before the ones that go push the client above its own maximum.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(20, 1)]), (ChangeOp::Insert, &[(21, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(3, 2)]), (ChangeOp::Enter, &[(4, 2)])]);
	f.commit(
		3,
		&[(ChangeOp::Leave, &[(1, 0), (20, 1)]), (ChangeOp::Remove, &[(2, 0)]), (ChangeOp::Insert, &[(22, 3)])],
	);
	let sent = f.sent();
	assert_eq!(sent.len(), 1);
	let ops: Vec<(ChangeOp, u64)> =
		sent[0].iter().flat_map(|(op, rows)| rows.iter().map(|row| (*op, row.0))).collect();
	let mut gone = ops[..2].to_vec();
	gone.sort_by_key(|(_, number)| *number);
	assert_eq!(gone, [(ChangeOp::Leave, 1), (ChangeOp::Remove, 2)]);
	assert_eq!(
		ops[2..],
		[
			(ChangeOp::Update, 3),
			(ChangeOp::Insert, 20),
			(ChangeOp::Leave, 20),
			(ChangeOp::Insert, 21),
			(ChangeOp::Enter, 4),
			(ChangeOp::Insert, 22)
		]
	);
}

#[test]
fn a_commit_that_waits_alone_is_sent_exactly_as_it_came() {
	// Rebuilt, a commit above the maximum loses the chunks that keep its client within the maximum.
	let f = Fixture::live();
	let chunks: [(ChangeOp, &[(u64, i64)]); 4] = [
		(ChangeOp::Insert, &[(8, 1), (9, 1)]),
		(ChangeOp::Leave, &[(8, 1)]),
		(ChangeOp::Insert, &[(10, 1)]),
		(ChangeOp::Update, &[(9, 2)]),
	];
	f.commit(1, &chunks);
	let expected: Vec<Batch> = chunks.iter().map(|(op, rows)| (*op, rows.to_vec())).collect();
	assert_eq!(f.sent(), [expected]);
}

#[test]
fn a_change_after_everything_cancelled_out_waits_its_full_linger() {
	// Counted from the cancelled change, the next one leaves too early and gathers nothing.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Remove, &[(7, 1)])]);
	assert_eq!(f.leases.active_min(), None, "nothing waits, so no version may be held");
	f.mock.advance_millis(LINGER as u64 - 1);
	f.registry.flush();
	f.commit(3, &[(ChangeOp::Insert, &[(8, 3)])]);
	f.mock.advance_millis(1);
	f.registry.flush();
	assert!(f.sink.commits.lock().is_empty(), "sent before its own linger was over");
	assert_eq!(f.sent(), [[(ChangeOp::Insert, vec![(8, 3)])]]);
}

#[test]
fn everything_cancelled_out_sends_no_message() {
	// An empty message makes the client redraw for nothing.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Remove, &[(7, 1)])]);
	assert!(f.send().is_empty());
}

#[test]
fn waiting_commits_hold_only_the_newest_version() {
	// Held on, every older version keeps old rows alive for the whole database.
	let f = Fixture::live();
	f.commit(5, &[(ChangeOp::Update, &[(1, 5)])]);
	f.commit(6, &[(ChangeOp::Insert, &[(2, 6)])]);
	f.commit(7, &[(ChangeOp::Remove, &[(3, 0)])]);
	assert_eq!(f.leases.active_min(), Some(CommitVersion(7)));
	let sent = f.send();
	assert_eq!(sent.len(), 1);
	for batch in &sent[0] {
		let version = batch.lease.as_ref().expect("a nested read needs a version").version();
		assert_eq!(version, CommitVersion(7), "read at an older version, nested rows do not match");
	}
}

#[test]
fn the_newest_version_is_kept_when_its_rows_cancel_out() {
	// Keeping the version of the rows that remain, nested reads miss what the newest commit changed.
	let f = Fixture::live();
	f.commit(5, &[(ChangeOp::Insert, &[(1, 5), (2, 5)])]);
	f.commit(6, &[(ChangeOp::Remove, &[(2, 5)])]);
	let sent = f.send();
	assert_eq!(shown(&sent[0]), [(ChangeOp::Insert, vec![(1, 5)])]);
	assert_eq!(sent[0][0].lease.as_ref().unwrap().version(), CommitVersion(6));
}

#[test]
fn rows_of_different_layouts_never_share_a_batch() {
	// Put together, the second row is read with the columns of the first.
	let f = Fixture::live();
	f.deliver(vec![batch("v", ChangeOp::Insert, &[(1, 1)])]);
	f.deliver(vec![batch("w", ChangeOp::Insert, &[(2, 2)])]);
	let sent = f.send();
	assert_eq!(sent.len(), 1);
	let columns: Vec<String> =
		sent[0].iter().map(|batch| batch.layout.user_columns().next().unwrap().name.to_string()).collect();
	assert_eq!(columns, ["v", "w"]);
}

#[test]
fn commits_without_row_numbers_are_never_merged_and_keep_their_place() {
	// Merged without identity, two rows count as one, moved, a client applies them out of order.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	f.deliver(unnumbered(50));
	f.deliver(unnumbered(51));
	f.commit(3, &[(ChangeOp::Update, &[(7, 3)])]);
	f.commit(4, &[(ChangeOp::Update, &[(7, 4)])]);
	assert_eq!(
		f.sent(),
		[
			[(ChangeOp::Insert, vec![(7, 2)])],
			[(ChangeOp::Insert, vec![(0, 50)])],
			[(ChangeOp::Insert, vec![(0, 51)])],
			[(ChangeOp::Update, vec![(7, 4)])]
		]
	);
}

#[test]
fn commits_that_came_while_the_start_rows_were_read_are_merged_when_it_goes_live() {
	// Counted after merging, the caller believes fewer changes were waiting than really came.
	let f = Fixture::warming();
	f.commit(1, &[(ChangeOp::Enter, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	f.commit(3, &[(ChangeOp::Update, &[(7, 3)])]);
	assert!(matches!(f.registry.promote_to_live(ID), PromoteResult::Promoted(3)));
	assert_eq!(f.sent(), [[(ChangeOp::Enter, vec![(7, 3)])]]);
}

#[test]
fn a_close_sends_the_waiting_commits_merged() {
	// Skipped on this path, the last message of a subscription is the only one with every step.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Update, &[(7, 1)])]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	assert!(f.registry.close(ID));
	assert_eq!(f.sent(), [[(ChangeOp::Update, vec![(7, 2)])]]);
}

#[test]
fn a_change_after_a_send_starts_a_new_message() {
	// Remembering what was already sent, an update becomes an INSERT for a row the client holds.
	let f = Fixture::live();
	f.commit(1, &[(ChangeOp::Insert, &[(7, 1)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Insert, vec![(7, 1)])]]);
	f.commit(2, &[(ChangeOp::Update, &[(7, 2)])]);
	f.commit(3, &[(ChangeOp::Update, &[(7, 3)])]);
	assert_eq!(f.sent(), [[(ChangeOp::Update, vec![(7, 3)])]]);
}
