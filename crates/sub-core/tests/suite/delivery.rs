// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, time::Duration as StdDuration};

use reifydb_codec::{
	result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions, rows::Rows},
	row::{layout::RowLayout, view::Row},
	wire::{RawChangePayload, WireFormat as ClientWireFormat},
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::{
	context::{
		clock::{Clock, MockClock},
		rng::Rng,
	},
	sync::mutex::Mutex,
};
use reifydb_sub_core::{
	registry::{ConnectionId, EphemeralSubscriptionRegistry},
	wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink, result_sets_of},
};
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_transaction_api::staged::{StagedBatch, StagedCommit};
use reifydb_value::{
	error::Diagnostic,
	value::{
		Value,
		change_op::ChangeOp,
		duration::Duration,
		uuid::Uuid7,
		value_type::{ValueType, field::FieldType},
	},
};
use tokio::{runtime::Builder, sync::Notify, time::timeout};

#[derive(Debug, Clone, PartialEq)]
enum Call {
	Change(Vec<(EphemeralSubscriptionId, Vec<i64>)>),
	Closed(EphemeralSubscriptionId),
}

#[derive(Clone)]
struct RecordingSink {
	calls: Arc<Mutex<Vec<Call>>>,
	refused: Vec<EphemeralSubscriptionId>,
	open: bool,
}

impl RecordingSink {
	fn new() -> Self {
		Self {
			calls: Arc::new(Mutex::new(Vec::new())),
			refused: Vec::new(),
			open: true,
		}
	}

	fn refusing(refused: Vec<EphemeralSubscriptionId>) -> Self {
		Self {
			refused,
			..Self::new()
		}
	}

	fn closed() -> Self {
		Self {
			open: false,
			..Self::new()
		}
	}

	fn calls(&self) -> Vec<Call> {
		self.calls.lock().clone()
	}
}

impl WireSink for RecordingSink {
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
		if !self.open {
			return ChangeDelivery::Disconnected;
		}
		let (failed, sent): (Vec<_>, Vec<_>) =
			entries.into_iter().partition(|(id, _)| self.refused.contains(id));
		if !sent.is_empty() {
			self.calls.lock().push(Call::Change(
				sent.into_iter()
					.map(|(id, commits)| {
						(
							id,
							result_sets_of(id, commits)
								.iter()
								.map(|result_set| first_value(result_set))
								.collect(),
						)
					})
					.collect(),
			));
		}
		ChangeDelivery::Delivered {
			failed: failed.into_iter().map(|(id, _)| id).collect(),
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		_reason: Option<Diagnostic>,
	) -> DeliveryResult {
		self.calls.lock().push(Call::Closed(ephemeral_subscription_id));
		DeliveryResult::Delivered
	}
}

fn first_value(result_set: &ResultSet) -> i64 {
	let column = result_set.layout.user_columns().next().expect("one column");
	match result_set.rows[0].value(column.slot) {
		Value::Int64(value) => value,
		other => panic!("expected Int64, got {other:?}"),
	}
}

fn row(value: i64) -> (RowLayout, Vec<Row>) {
	let layout = RowLayout::overlay([(
		"v".to_string(),
		FieldType {
			value_type: ValueType::Int64,
			optional: false,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: false,
		},
	)])
	.unwrap();
	(layout, vec![Row::new(Default::default(), vec![Value::Int64(value)].into())])
}

fn staged(value: i64) -> (Arc<RowLayout>, Vec<Row>) {
	let (layout, rows) = row(value);
	(Arc::new(layout), rows)
}

fn result_set(value: i64) -> ResultSet {
	let (layout, rows) = row(value);
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
	.with_op(ChangeOp::Insert)
}

fn millis(ms: i64) -> Duration {
	Duration::from_milliseconds(ms).unwrap()
}

struct Fixture {
	mock: MockClock,
	clock: Clock,
	rng: Rng,
	registry: EphemeralSubscriptionRegistry<RecordingSink>,
}

impl Fixture {
	fn new() -> Self {
		let mock = MockClock::from_millis(1000);
		let clock = Clock::Mock(mock.clone());
		Self {
			mock,
			registry: EphemeralSubscriptionRegistry::new(clock.clone()),
			clock,
			rng: Rng::seeded(42),
		}
	}

	fn connection(&self) -> ConnectionId {
		Uuid7::generate(&self.clock, &self.rng)
	}

	fn local(&self, id: u64, connection: ConnectionId, sink: &RecordingSink, linger: i64) {
		self.registry.ephemeral_subscribe(
			EphemeralSubscriptionId(id),
			connection,
			sink.clone(),
			(),
			false,
			Duration::zero(),
			millis(linger),
		);
	}

	fn deliver(&self, id: u64, value: i64) {
		let (layout, rows) = staged(value);
		assert!(matches!(
			self.registry.try_deliver(
				&EphemeralSubscriptionId(id),
				vec![StagedBatch {
					op: ChangeOp::Insert,
					layout,
					rows,
					numbers: None,
					lease: None
				}]
			),
			DeliveryResult::Delivered
		));
	}
}

fn ids(call: &Call) -> Vec<u64> {
	match call {
		Call::Change(entries) => {
			let mut ids: Vec<u64> = entries.iter().map(|(id, _)| id.0).collect();
			ids.sort();
			ids
		}
		Call::Closed(id) => panic!("expected a change, got a close for {id:?}"),
	}
}

#[test]
fn one_flush_sends_one_envelope_per_connection() {
	// One envelope per subscription multiplies result sets; one envelope across connections leaks rows between
	// sockets.
	let f = Fixture::new();
	let (a, b) = (RecordingSink::new(), RecordingSink::new());
	let (conn_a, conn_b) = (f.connection(), f.connection());
	f.local(1, conn_a, &a, 0);
	f.local(2, conn_a, &a, 0);
	f.local(3, conn_b, &b, 0);
	for id in [1, 2, 3] {
		f.deliver(id, id as i64 * 10);
	}

	f.registry.flush();

	assert_eq!(a.calls().len(), 1, "connection A must get exactly one envelope");
	assert_eq!(ids(&a.calls()[0]), vec![1, 2]);
	assert_eq!(b.calls().len(), 1, "connection B must get exactly one envelope");
	assert_eq!(ids(&b.calls()[0]), vec![3]);
}

#[test]
fn a_lingering_ephemeral_subscription_does_not_hold_back_its_neighbour() {
	// Taking the linger as a maximum over the connection delays every subscription to the slowest one.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	let connection = f.connection();
	f.local(1, connection, &sink, 0);
	f.local(2, connection, &sink, 50);
	f.deliver(1, 1);
	f.deliver(2, 2);

	f.registry.flush();
	assert_eq!(sink.calls(), vec![Call::Change(vec![(EphemeralSubscriptionId(1), vec![1])])]);

	f.mock.advance_millis(50);
	f.registry.flush();
	assert_eq!(
		sink.calls(),
		vec![
			Call::Change(vec![(EphemeralSubscriptionId(1), vec![1])]),
			Call::Change(vec![(EphemeralSubscriptionId(2), vec![2])])
		]
	);
}

#[test]
fn promoting_queues_the_warming_changes_and_wakes_the_poller() {
	// Sending at promote skips shaping; skipping the wake strands the buffered changes until an unrelated poll.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	let waker = Arc::new(Notify::new());
	f.registry.register_waker(waker.clone());
	f.registry.ephemeral_subscribe(
		EphemeralSubscriptionId(1),
		f.connection(),
		sink.clone(),
		(),
		true,
		Duration::zero(),
		Duration::zero(),
	);
	f.deliver(1, 1);
	f.deliver(1, 2);

	f.registry.promote_to_live(EphemeralSubscriptionId(1));

	let woken = Builder::new_current_thread()
		.enable_all()
		.build()
		.unwrap()
		.block_on(async { timeout(StdDuration::from_millis(50), waker.notified()).await.is_ok() });
	assert!(woken, "promote must wake the poller");
	assert!(sink.calls().is_empty(), "promote must queue, not send");
	f.registry.flush();
	assert_eq!(sink.calls(), vec![Call::Change(vec![(EphemeralSubscriptionId(1), vec![1, 2])])]);
}

#[test]
fn a_remote_change_waits_for_the_flush() {
	// A remote change sent at push bypasses the per-connection envelope and lands out of order with local changes.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	f.registry.ephemeral_subscribe_remote(EphemeralSubscriptionId(9), f.connection(), sink.clone(), ());
	let payload = RawChangePayload::Rbcf(encode_result_sets(&[result_set(5)], &EncodeOptions::fast()).unwrap());

	assert!(f.registry.push_payload(EphemeralSubscriptionId(9), payload));
	assert!(sink.calls().is_empty(), "push must queue, not send");

	f.registry.flush();
	assert_eq!(sink.calls(), vec![Call::Change(vec![(EphemeralSubscriptionId(9), vec![5])])]);
}

#[test]
fn a_lagged_ephemeral_subscription_is_closed_and_forgotten() {
	// A silent terminate leaves the client waiting forever on a subscription that no longer delivers.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	f.local(1, f.connection(), &sink, 0);

	f.registry.terminate(&EphemeralSubscriptionId(1), Diagnostic::default());

	assert_eq!(sink.calls(), vec![Call::Closed(EphemeralSubscriptionId(1))]);
	assert!(!f.registry.active_ephemeral_subscriptions().contains(&EphemeralSubscriptionId(1)));
	let (layout, rows) = staged(1);
	assert!(matches!(
		f.registry.try_deliver(
			&EphemeralSubscriptionId(1),
			vec![StagedBatch {
				op: ChangeOp::Insert,
				layout,
				rows,
				numbers: None,
				lease: None
			}]
		),
		DeliveryResult::Disconnected
	));
}

#[test]
fn ephemeral_unsubscribe_skips_ids_another_connection_owns() {
	// Without the owner check one connection can end another's subscriptions by guessing ids.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	let (a, b) = (f.connection(), f.connection());
	f.local(1, a, &sink, 0);
	f.local(2, b, &sink, 0);

	let removed =
		f.registry.ephemeral_unsubscribe_owned(a, &[EphemeralSubscriptionId(1), EphemeralSubscriptionId(2)]);

	assert_eq!(removed, vec![EphemeralSubscriptionId(1)]);
	assert!(
		f.registry.active_ephemeral_subscriptions().contains(&EphemeralSubscriptionId(2)),
		"B's subscription must stay"
	);
}

#[test]
fn cleanup_and_ephemeral_unsubscribe_never_hand_back_a_remote_id() {
	// A remote id is the remote server's number; handing it to engine cleanup drops a local subscription sharing
	// it.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	let connection = f.connection();
	f.local(1, connection, &sink, 0);
	f.registry.ephemeral_subscribe_remote(EphemeralSubscriptionId(2), connection, sink.clone(), ());
	f.local(3, connection, &sink, 0);
	f.registry.ephemeral_subscribe_remote(EphemeralSubscriptionId(4), connection, sink.clone(), ());

	let unsubscribed = f
		.registry
		.ephemeral_unsubscribe_owned(connection, &[EphemeralSubscriptionId(3), EphemeralSubscriptionId(4)]);
	let cleaned = f.registry.cleanup_connection(connection);

	assert_eq!(unsubscribed, vec![EphemeralSubscriptionId(3)]);
	assert_eq!(cleaned, vec![EphemeralSubscriptionId(1)]);
}

#[test]
fn the_poller_never_sees_a_remote_id() {
	// The poller would probe the local store with a remote server's id and drain another subscription's rows.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	let connection = f.connection();
	f.local(1, connection, &sink, 0);
	f.registry.ephemeral_subscribe_remote(EphemeralSubscriptionId(2), connection, sink.clone(), ());

	assert_eq!(f.registry.active_ephemeral_subscriptions(), vec![EphemeralSubscriptionId(1)]);
}

#[test]
fn a_closed_remote_ephemeral_subscription_sends_its_pending_changes_first() {
	// Closing before draining loses the last changes, or sends them after the close notice.
	let f = Fixture::new();
	let sink = RecordingSink::new();
	f.registry.ephemeral_subscribe_remote(EphemeralSubscriptionId(9), f.connection(), sink.clone(), ());
	assert!(f.registry.push_result_sets(EphemeralSubscriptionId(9), vec![result_set(1), result_set(2)]));

	assert!(f.registry.close(EphemeralSubscriptionId(9)));

	assert_eq!(
		sink.calls(),
		vec![
			Call::Change(vec![(EphemeralSubscriptionId(9), vec![1, 2])]),
			Call::Closed(EphemeralSubscriptionId(9))
		]
	);
	assert!(
		!f.registry.push_result_sets(EphemeralSubscriptionId(9), vec![result_set(3)]),
		"a closed subscription must refuse more"
	);
}

#[test]
fn a_failed_entry_closes_only_its_own_ephemeral_subscription() {
	// Dropping the whole connection on one bad entry kills every neighbour that encoded fine.
	let f = Fixture::new();
	let sink = RecordingSink::refusing(vec![EphemeralSubscriptionId(2)]);
	let connection = f.connection();
	f.local(1, connection, &sink, 0);
	f.local(2, connection, &sink, 0);
	f.deliver(1, 1);
	f.deliver(2, 2);

	f.registry.flush();

	assert_eq!(
		sink.calls(),
		vec![
			Call::Change(vec![(EphemeralSubscriptionId(1), vec![1])]),
			Call::Closed(EphemeralSubscriptionId(2))
		]
	);
	assert_eq!(f.registry.active_ephemeral_subscriptions(), vec![EphemeralSubscriptionId(1)]);
}

#[test]
fn a_connection_lost_during_flush_keeps_its_ids_for_cleanup() {
	// Unregistering the ids at flush leaves the engine side registered, since cleanup then finds nothing to drop.
	let f = Fixture::new();
	let sink = RecordingSink::closed();
	let connection = f.connection();
	f.local(1, connection, &sink, 0);
	f.deliver(1, 1);

	f.registry.flush();
	f.deliver(1, 2);
	f.registry.flush();

	assert_eq!(f.registry.cleanup_connection(connection), vec![EphemeralSubscriptionId(1)]);
}
