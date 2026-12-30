// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_codec::{
	result_set::{ResultSet, decode::decode_result_sets, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_core::registry::PromoteResult;
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_transaction_api::staged::StagedBatch;
use reifydb_value::value::{
	Value,
	change_op::ChangeOp,
	duration::Duration,
	row_number::RowNumber,
	system_columns::SystemColumn,
	uuid::Uuid7,
	value_type::{ValueType, field::FieldType},
};

use super::*;

fn deliver(
	registry: &impl EphemeralSubscriptionDelivery,
	id: &EphemeralSubscriptionId,
	op: ChangeOp,
	columns: (RowLayout, Vec<Row>),
) -> DeliveryResult {
	let (layout, rows) = columns;
	registry.try_deliver(
		id,
		vec![StagedBatch {
			op,
			layout: Arc::new(layout),
			rows,
			numbers: None,
			lease: None,
		}],
	)
}

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

fn typed_field(value_type: ValueType) -> FieldType {
	FieldType {
		value_type,
		optional: false,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
	}
}

fn single_int_columns(name: &str, value: i64) -> (RowLayout, Vec<Row>) {
	let layout = RowLayout::overlay([(name.to_string(), typed_field(ValueType::Int64))]).unwrap();
	(layout, vec![Row::new(Default::default(), vec![Value::Int64(value)].into())])
}

fn columns_with_row_number(id: i64, row_number: u64) -> (RowLayout, Vec<Row>) {
	let layout = RowLayout::overlay([
		("id".to_string(), typed_field(ValueType::Int64)),
		(SystemColumn::RowNumbers.name().to_string(), typed_field(ValueType::Uint64)),
	])
	.unwrap();
	(layout, vec![Row::new(Default::default(), vec![Value::Int64(id), Value::Uint64(row_number)].into())])
}

fn encode_one(
	sub_id: EphemeralSubscriptionId,
	op: ChangeOp,
	columns: (RowLayout, Vec<Row>),
	format: WireFormat,
) -> PushMessage {
	let (message, failed) = encode_entries(
		format,
		vec![(
			sub_id,
			vec![vec![StagedBatch::from_result_set(result_set_from_rows(columns).with_op(op)).unwrap()]],
		)],
	);
	assert!(failed.is_empty(), "a well formed change must encode");
	message.expect("one encoded entry yields one push")
}

fn entries_of(message: PushMessage) -> Vec<ChangeEntry> {
	match message {
		PushMessage::ChangeJson {
			entries,
		} => entries,
		other => panic!("expected a json push message, got {:?}", other),
	}
}

fn push_body(message: PushMessage) -> JsonValue {
	let mut entries = entries_of(message);
	assert_eq!(entries.len(), 1, "one change encodes to one entry");
	entries.remove(0).body
}

fn push_rbcf(message: PushMessage) -> Vec<u8> {
	match message {
		PushMessage::ChangeRbcf {
			envelope,
		} => envelope,
		other => panic!("expected an rbcf push message, got {:?}", other),
	}
}

fn registry_with_sink()
-> (MockClock, EphemeralSubscriptionRegistry, Uuid7, WsWireSink, mpsc::UnboundedReceiver<PushMessage>) {
	let (mock, clock, rng) = test_clock_and_rng();
	let registry: EphemeralSubscriptionRegistry = EphemeralSubscriptionRegistry::new(clock.clone());
	let connection_id = Uuid7::generate(&clock, &rng);
	let (push_tx, push_rx) = mpsc::unbounded_channel();
	(mock, registry, connection_id, WsWireSink::new(push_tx), push_rx)
}

fn ephemeral_subscribe_shaped(
	registry: &EphemeralSubscriptionRegistry,
	sub: EphemeralSubscriptionId,
	connection_id: Uuid7,
	sink: &WsWireSink,
	throttle: i64,
	linger: i64,
) {
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink.clone(),
		WireFormat::Results,
		false,
		Duration::from_milliseconds(throttle).unwrap(),
		Duration::from_milliseconds(linger).unwrap(),
	);
}

#[test]
fn every_wire_format_reports_the_same_row_number_and_op() {
	let sub_id = EphemeralSubscriptionId(7);
	let op = ChangeOp::Update;

	let json = push_body(encode_one(sub_id, op, columns_with_row_number(500, 42), WireFormat::Json));
	let envelope = json.as_array().expect("json format encodes one envelope per result set");
	assert_eq!(envelope.len(), 1);
	assert_eq!(envelope[0]["op"], JsonValue::from(ChangeOp::as_u8(op)));
	let json_rows = envelope[0]["rows"].as_array().expect("envelope carries rows");
	assert_eq!(json_rows.len(), 1);
	assert_eq!(json_rows[0][SystemColumn::RowNumbers.name()], JsonValue::from(42u64));
	assert_eq!(json_rows[0]["id"], JsonValue::from("500"));

	let result_sets = push_body(encode_one(sub_id, op, columns_with_row_number(500, 42), WireFormat::Results));
	let result_set = &result_sets["results"].as_array().expect("results format carries a result set list")[0];
	assert_eq!(result_set["op"], JsonValue::from(ChangeOp::as_u8(op)));
	let row_number_column = result_set["columns"]
		.as_array()
		.expect("results format carries a column list")
		.iter()
		.find(|column| column["name"] == SystemColumn::RowNumbers.name())
		.expect("results format carries #rownum as an ordinary column");
	assert_eq!(row_number_column["payload"], JsonValue::from(vec!["42"]));

	let payload = encode_result_sets(
		&[result_set_from_rows(columns_with_row_number(500, 42)).with_op(op)],
		&EncodeOptions::fast(),
	)
	.unwrap();
	let rbcf = push_rbcf(encode_one(sub_id, op, columns_with_row_number(500, 42), WireFormat::Rbcf));
	assert!(rbcf.ends_with(&payload), "the envelope must carry the rbcf payload verbatim");
	let decoded = decode_result_sets(&payload).expect("rbcf payload must decode");
	assert_eq!(decoded.len(), 1);
	assert_eq!(decoded[0].op, Some(op));
	assert_eq!(row_numbers(&decoded[0]), &[RowNumber::new(42)]);
}

#[test]
fn a_user_column_named_id_never_shadows_the_row_number() {
	let columns = columns_with_row_number(1, 99);
	let json = push_body(encode_one(EphemeralSubscriptionId(1), ChangeOp::Insert, columns, WireFormat::Json));
	let row = &json.as_array().unwrap()[0]["rows"].as_array().unwrap()[0];

	assert_eq!(row["id"], JsonValue::from("1"));
	assert_eq!(row[SystemColumn::RowNumbers.name()], JsonValue::from(99u64));
	assert_ne!(row["id"], row[SystemColumn::RowNumbers.name()]);
}

#[test]
fn insert_update_remove_report_the_same_row_number() {
	let sub_id = EphemeralSubscriptionId(3);
	let row_number = RowNumber::new(1234);

	let ops = [ChangeOp::Insert, ChangeOp::Update, ChangeOp::Remove];
	let seen: Vec<(u8, u64)> = ops
		.iter()
		.map(|op| {
			let columns = columns_with_row_number(7, row_number.value());
			let json = push_body(encode_one(sub_id, *op, columns, WireFormat::Json));
			let envelope = &json.as_array().unwrap()[0];
			let rn = envelope["rows"].as_array().unwrap()[0][SystemColumn::RowNumbers.name()]
				.as_u64()
				.expect("every row carries its row number");
			(envelope["op"].as_u64().unwrap() as u8, rn)
		})
		.collect();

	assert_eq!(seen, vec![(1, 1234), (2, 1234), (3, 1234)]);
}

#[tokio::test]
async fn test_ephemeral_subscribe_unsubscribe() {
	let (_, registry, connection_id, sink, _rx) = registry_with_sink();

	let sub_id = EphemeralSubscriptionId(12345);
	registry.ephemeral_subscribe(
		sub_id,
		connection_id,
		sink,
		WireFormat::Results,
		false,
		Duration::zero(),
		Duration::zero(),
	);
	assert_eq!(registry.active_ephemeral_subscriptions().len(), 1);

	assert!(registry.ephemeral_unsubscribe(sub_id));
	assert_eq!(registry.active_ephemeral_subscriptions().len(), 0);
	assert!(registry.cleanup_connection(connection_id).is_empty());

	assert!(!registry.ephemeral_unsubscribe(sub_id));
}

#[tokio::test]
async fn test_cleanup_connection() {
	let (_, clock, rng) = test_clock_and_rng();
	let registry: EphemeralSubscriptionRegistry = EphemeralSubscriptionRegistry::new(clock.clone());
	let connection_id = Uuid7::generate(&clock, &rng);
	let (tx1, _rx1) = mpsc::unbounded_channel();
	let (tx2, _rx2) = mpsc::unbounded_channel();

	let sub1 = EphemeralSubscriptionId(12345);
	let sub2 = EphemeralSubscriptionId(12346);
	registry.ephemeral_subscribe(
		sub1,
		connection_id,
		WsWireSink::new(tx1),
		WireFormat::Json,
		false,
		Duration::zero(),
		Duration::zero(),
	);
	registry.ephemeral_subscribe(
		sub2,
		connection_id,
		WsWireSink::new(tx2),
		WireFormat::Json,
		false,
		Duration::zero(),
		Duration::zero(),
	);
	assert_eq!(registry.active_ephemeral_subscriptions().len(), 2);

	registry.cleanup_connection(connection_id);
	assert_eq!(registry.active_ephemeral_subscriptions().len(), 0);
	assert!(registry.cleanup_connection(connection_id).is_empty());
}

#[tokio::test]
async fn one_flush_coalesces_two_ephemeral_subscriptions_of_a_connection() {
	let (_, registry, connection_id, sink, mut push_rx) = registry_with_sink();

	let sub_a = EphemeralSubscriptionId(1);
	let sub_b = EphemeralSubscriptionId(2);
	ephemeral_subscribe_shaped(&registry, sub_a, connection_id, &sink, 0, 0);
	ephemeral_subscribe_shaped(&registry, sub_b, connection_id, &sink, 0, 0);

	assert!(matches!(
		deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("value", 10)),
		DeliveryResult::Delivered
	));
	assert!(matches!(
		deliver(&registry, &sub_b, ChangeOp::Insert, single_int_columns("value", 20)),
		DeliveryResult::Delivered
	));

	assert!(push_rx.try_recv().is_err());

	registry.flush();

	let msg = push_rx.try_recv().expect("expected one Change after flush");
	assert!(push_rx.try_recv().is_err());
	let entries = entries_of(msg);
	assert_eq!(entries.len(), 2);
	let ids: HashSet<String> = entries.iter().map(|e| e.ephemeral_subscription_id.clone()).collect();
	assert!(ids.contains(&sub_a.to_string()));
	assert!(ids.contains(&sub_b.to_string()));
}

#[tokio::test]
async fn one_flush_merges_repeated_ephemeral_subscription_deliveries() {
	let (_, registry, connection_id, sink, mut push_rx) = registry_with_sink();

	let sub_a = EphemeralSubscriptionId(100);
	ephemeral_subscribe_shaped(&registry, sub_a, connection_id, &sink, 0, 0);

	deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("value", 1));
	deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("value", 2));

	registry.flush();

	let entries = entries_of(push_rx.try_recv().expect("envelope"));
	assert_eq!(entries.len(), 1);
	assert_eq!(entries[0].ephemeral_subscription_id, sub_a.to_string());
	let result_sets = entries[0].body.get("results").expect("results key").as_array().unwrap();
	assert_eq!(result_sets.len(), 2);
}

#[tokio::test]
async fn test_warming_buffers_until_promote() {
	let (_, registry, connection_id, sink, mut push_rx) = registry_with_sink();

	let sub = EphemeralSubscriptionId(7001);
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink,
		WireFormat::Results,
		true,
		Duration::zero(),
		Duration::zero(),
	);

	assert!(matches!(
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 1)),
		DeliveryResult::Delivered
	));
	assert!(matches!(
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 2)),
		DeliveryResult::Delivered
	));
	registry.flush();
	assert!(push_rx.try_recv().is_err(), "no pushes while warming");

	match registry.promote_to_live(sub) {
		PromoteResult::Promoted(n) => assert_eq!(n, 2),
		other => panic!("unexpected promote result: {:?}", other),
	}
	assert!(push_rx.try_recv().is_err(), "promote queues the buffered changes for the next flush");

	registry.flush();
	let entries = entries_of(push_rx.try_recv().expect("expected the buffered changes after the flush"));
	assert_eq!(entries.len(), 1);
	assert_eq!(entries[0].ephemeral_subscription_id, sub.to_string());
	assert_eq!(entries[0].body["results"].as_array().unwrap().len(), 2, "both buffered changes, in one entry");
	assert!(push_rx.try_recv().is_err());

	assert!(matches!(
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 3)),
		DeliveryResult::Delivered
	));
	assert!(push_rx.try_recv().is_err(), "a live change waits for the next flush");
	registry.flush();
	let entries = entries_of(push_rx.try_recv().expect("expected live push after promote"));
	assert_eq!(entries[0].ephemeral_subscription_id, sub.to_string());
}

#[tokio::test]
async fn test_warming_overflow_marks_ephemeral_subscription() {
	let (_, registry, connection_id, sink, _push_rx) = registry_with_sink();

	let sub = EphemeralSubscriptionId(7002);
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink,
		WireFormat::Results,
		true,
		Duration::zero(),
		Duration::zero(),
	);

	for v in 0..1_025 {
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", v));
	}

	match registry.promote_to_live(sub) {
		PromoteResult::Overflowed => {}
		other => panic!("expected Overflowed, got {:?}", other),
	}
}

#[tokio::test]
async fn test_warming_at_the_limit_keeps_every_change() {
	// A limit reached too early would end a healthy subscription while it still gets its start rows.
	let (_, registry, connection_id, sink, _push_rx) = registry_with_sink();

	let sub = EphemeralSubscriptionId(7002);
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink,
		WireFormat::Results,
		true,
		Duration::zero(),
		Duration::zero(),
	);

	for v in 0..1_024 {
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", v));
	}

	match registry.promote_to_live(sub) {
		PromoteResult::Promoted(1_024) => {}
		other => panic!("expected Promoted(1024), got {:?}", other),
	}
}

#[tokio::test]
async fn test_promote_unknown_ephemeral_subscription() {
	let registry: EphemeralSubscriptionRegistry =
		EphemeralSubscriptionRegistry::new(Clock::Mock(MockClock::from_millis(0)));
	match registry.promote_to_live(EphemeralSubscriptionId(999)) {
		PromoteResult::NotFound => {}
		other => panic!("expected NotFound, got {:?}", other),
	}
}

#[tokio::test]
async fn test_linger_respects_each_ephemeral_subscription_independently_not_max() {
	let (mock, registry, connection_id, sink, mut push_rx) = registry_with_sink();

	let sub_short = EphemeralSubscriptionId(1);
	let sub_long = EphemeralSubscriptionId(2);
	ephemeral_subscribe_shaped(&registry, sub_short, connection_id, &sink, 0, 5);
	ephemeral_subscribe_shaped(&registry, sub_long, connection_id, &sink, 0, 50);

	deliver(&registry, &sub_short, ChangeOp::Insert, single_int_columns("v", 1));
	deliver(&registry, &sub_long, ChangeOp::Insert, single_int_columns("v", 2));

	registry.flush();
	assert!(push_rx.try_recv().is_err(), "no subscription is due before its own linger elapses");

	mock.advance_millis(5);
	registry.flush();
	let entries = entries_of(push_rx.try_recv().expect("the short-linger subscription is due"));
	assert_eq!(
		entries.len(),
		1,
		"only the short-linger subscription flushes - lingers are respected individually, never max-ed across the connection"
	);
	assert_eq!(entries[0].ephemeral_subscription_id, sub_short.to_string());
	assert!(
		push_rx.try_recv().is_err(),
		"the long-linger subscription is held back, not dragged out early by the short one"
	);

	mock.advance_millis(50);
	registry.flush();
	let entries = entries_of(push_rx.try_recv().expect("the long-linger subscription is now due"));
	assert_eq!(entries.len(), 1);
	assert_eq!(entries[0].ephemeral_subscription_id, sub_long.to_string());
}

#[tokio::test]
async fn test_linger_concatenates_changes_within_its_window() {
	let (mock, registry, connection_id, sink, mut push_rx) = registry_with_sink();

	let sub_a = EphemeralSubscriptionId(7);
	ephemeral_subscribe_shaped(&registry, sub_a, connection_id, &sink, 0, 10);

	deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("v", 1));
	mock.advance_millis(5);
	deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("v", 2));

	registry.flush();
	assert!(
		push_rx.try_recv().is_err(),
		"the window anchors at the first pending change and is not reset by a later one"
	);

	mock.advance_millis(5);
	registry.flush();
	let entries = entries_of(push_rx.try_recv().expect("envelope after the window elapses"));
	assert_eq!(entries.len(), 1);
	let result_sets = entries[0].body.get("results").expect("results key").as_array().unwrap();
	assert_eq!(
		result_sets.len(),
		2,
		"both changes inside the linger window are concatenated into one result set list"
	);
}

#[tokio::test]
async fn test_linger_zero_flushes_on_the_next_flush() {
	let (_, registry, connection_id, sink, mut push_rx) = registry_with_sink();

	let sub_z = EphemeralSubscriptionId(9);
	ephemeral_subscribe_shaped(&registry, sub_z, connection_id, &sink, 0, 0);

	deliver(&registry, &sub_z, ChangeOp::Insert, single_int_columns("v", 1));
	registry.flush();
	let entries = entries_of(
		push_rx.try_recv().expect("a zero-linger subscription is due immediately, with no added latency"),
	);
	assert_eq!(entries.len(), 1);
}

#[tokio::test]
async fn test_single_ephemeral_subscription_honors_linger() {
	let (mock, clock, rng) = test_clock_and_rng();
	let registry: EphemeralSubscriptionRegistry = EphemeralSubscriptionRegistry::new(clock.clone());
	let connection_id = Uuid7::generate(&clock, &rng);
	let (push_tx, mut push_rx) = mpsc::unbounded_channel();
	let sink = WsWireSink::new(push_tx);

	let sub = EphemeralSubscriptionId(21);
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink,
		WireFormat::Results,
		false,
		Duration::zero(),
		Duration::from_milliseconds(10).unwrap(),
	);

	deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 1));
	registry.flush();
	assert!(
		push_rx.try_recv().is_err(),
		"linger must hold the change on a single subscription, not deliver it immediately"
	);

	mock.advance_millis(10);
	registry.flush();
	assert!(push_rx.try_recv().is_ok(), "the held change is delivered once the linger window elapses");
}

#[tokio::test]
async fn an_ephemeral_subscription_honors_throttle() {
	let (mock, registry, connection_id, sink, mut push_rx) = registry_with_sink();

	let sub = EphemeralSubscriptionId(22);
	ephemeral_subscribe_shaped(&registry, sub, connection_id, &sink, 10, 0);

	deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 1));
	registry.flush();
	assert!(push_rx.try_recv().is_ok(), "the first change flushes immediately (throttle not yet fired)");

	mock.advance_millis(5);
	deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 2));
	registry.flush();
	assert!(push_rx.try_recv().is_err(), "throttle must hold a second change that lands inside its interval");

	mock.advance_millis(5);
	registry.flush();
	assert!(push_rx.try_recv().is_ok(), "the subscription flushes once the throttle interval elapses");
}

#[tokio::test]
async fn test_linger_next_deadline_tracks_the_nearest_ephemeral_subscription() {
	let (mock, registry, connection_id, sink, _push_rx) = registry_with_sink();

	let sub_a = EphemeralSubscriptionId(1);
	let sub_b = EphemeralSubscriptionId(2);
	ephemeral_subscribe_shaped(&registry, sub_a, connection_id, &sink, 0, 5);
	ephemeral_subscribe_shaped(&registry, sub_b, connection_id, &sink, 0, 50);

	deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("v", 1));
	deliver(&registry, &sub_b, ChangeOp::Insert, single_int_columns("v", 2));

	assert_eq!(
		registry.flush(),
		Some(Duration::from_milliseconds(5).unwrap()),
		"the poller is told to wake at the soonest subscription deadline, so a low-linger subscription never starves"
	);

	mock.advance_millis(5);
	assert_eq!(
		registry.flush(),
		Some(Duration::from_milliseconds(45).unwrap()),
		"after the near subscription drains, the deadline tracks the remaining subscription"
	);
}

#[tokio::test]
async fn an_ephemeral_unsubscribed_subscription_sends_none_of_its_queued_changes() {
	let (_, registry, connection_id, sink, mut push_rx) = registry_with_sink();
	let sub_a = EphemeralSubscriptionId(1);
	let sub_b = EphemeralSubscriptionId(2);
	ephemeral_subscribe_shaped(&registry, sub_a, connection_id, &sink, 0, 0);
	ephemeral_subscribe_shaped(&registry, sub_b, connection_id, &sink, 0, 0);
	deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("value", 1));
	deliver(&registry, &sub_b, ChangeOp::Insert, single_int_columns("value", 2));

	registry.ephemeral_unsubscribe(sub_a);
	registry.flush();

	let entries = entries_of(push_rx.try_recv().expect("the remaining subscription's change must still be sent"));
	let ids: Vec<String> = entries.iter().map(|entry| entry.ephemeral_subscription_id.clone()).collect();
	assert_eq!(ids, vec![sub_b.to_string()]);
}

fn result_set_from_rows(columns: (RowLayout, Vec<Row>)) -> ResultSet {
	let (layout, rows) = columns;
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

fn row_numbers(result_set: &ResultSet) -> Vec<RowNumber> {
	let Some(column) =
		result_set.layout.columns().iter().find(|column| column.name == SystemColumn::RowNumbers.name())
	else {
		return Vec::new();
	};
	result_set
		.rows
		.iter()
		.map(|row| match row.value(column.slot) {
			Value::Uint64(value) => RowNumber::new(value),
			other => panic!("expected a Uint64 row number, got {other:?}"),
		})
		.collect()
}
