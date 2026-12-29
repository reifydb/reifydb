// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::decode::decode_result_sets;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};
use serde_json::from_str;
use tokio::time::timeout;

use super::*;

const CONSUMER: DurableConsumerId = DurableConsumerId(1);

type Events = mpsc::UnboundedReceiver<Result<DurableSubscriptionEvent, Status>>;

fn connection() -> Uuid7 {
	Uuid7::generate(&Clock::Mock(MockClock::from_millis(1000)), &Rng::seeded(42))
}

fn consuming() -> Consuming {
	Consuming {
		consumer: CONSUMER,
		subscription: "app::feed".to_string(),
	}
}

fn one_record(token: &str) -> (Arc<RowLayout>, Vec<Row>) {
	let layout = RowLayout::overlay([("token".to_string(), FieldType::from(ValueType::Utf8))]).unwrap();
	let rows = vec![Row::new(Default::default(), [Value::Utf8(token.to_string())].into_iter().collect())];
	(Arc::new(layout), rows)
}

fn deliver(delivery: &GrpcDurableDelivery, token: &str) -> DurableDelivery {
	let (layout, rows) = one_record(token);
	delivery.deliver_records(CONSUMER, layout, rows)
}

fn next_event(rx: &mut Events) -> Event {
	rx.try_recv().expect("an event").expect("ok").event.expect("a filled event")
}

fn consume_request(worker: &str, batch: Option<u32>, lease_ttl: Option<&str>) -> DurableSubscriptionConsumeRequest {
	DurableSubscriptionConsumeRequest {
		subscription: "app::feed".to_string(),
		worker: worker.to_string(),
		batch,
		lease_ttl: lease_ttl.map(str::to_string),
	}
}

fn streams_with(identity: IdentityId) -> (DurableStreams, Uuid7) {
	let streams = DurableStreams::default();
	let connection = connection();
	streams.insert(
		connection,
		DurableStream {
			identity,
			consumer: CONSUMER,
			done: Arc::new(Notify::new()),
		},
	);
	(streams, connection)
}

#[test]
fn records_delivered_before_the_start_follow_the_consuming_event() {
	let delivery = GrpcDurableDelivery::new(Arc::new(Notify::new()));
	let (tx, mut rx) = mpsc::unbounded_channel();
	let connection = connection();

	assert_eq!(deliver(&delivery, "t1"), DurableDelivery::Delivered);
	delivery.start(tx, connection, consuming());
	assert_eq!(deliver(&delivery, "t2"), DurableDelivery::Delivered);

	match next_event(&mut rx) {
		Event::DurableSubscriptionConsuming(event) => {
			assert_eq!(event.connection_id, connection.to_string());
			assert_eq!(event.consumer_id, "d-1");
			assert_eq!(event.subscription, "app::feed");
		}
		other => panic!("the first event must be consuming, got {other:?}"),
	}
	for token in ["t1", "t2"] {
		match next_event(&mut rx) {
			Event::DurableSubscriptionRecords(event) => {
				assert_eq!(event.consumer_id, "d-1");
				let result_sets = decode_result_sets(&event.rbcf).expect("records must be RBCF");
				let rows = result_sets[0].to_rows();
				assert_eq!(rows[0], [("token".to_string(), Value::Utf8(token.to_string()))]);
			}
			other => panic!("expected records, got {other:?}"),
		}
	}
	assert!(rx.try_recv().is_err(), "each batch must be sent exactly once");
}

#[test]
fn a_dropped_stream_reports_the_consumer_as_disconnected() {
	let delivery = GrpcDurableDelivery::new(Arc::new(Notify::new()));
	let (tx, rx) = mpsc::unbounded_channel();
	delivery.start(tx, connection(), consuming());
	drop(rx);

	assert_eq!(deliver(&delivery, "t1"), DurableDelivery::Disconnected);
}

#[tokio::test]
async fn a_close_carries_its_reason_and_ends_the_stream() {
	let done = Arc::new(Notify::new());
	let delivery = GrpcDurableDelivery::new(done.clone());
	let (tx, mut rx) = mpsc::unbounded_channel();
	delivery.start(tx, connection(), consuming());
	let _ = next_event(&mut rx);
	let reason = Diagnostic {
		code: "DSUBS_005".to_string(),
		message: "dropped".to_string(),
		..Default::default()
	};

	assert_eq!(delivery.deliver_closed(CONSUMER, Some(reason)), DurableDelivery::Delivered);

	match next_event(&mut rx) {
		Event::DurableSubscriptionClosed(event) => {
			assert_eq!(event.consumer_id, "d-1");
			let sent: Diagnostic = from_str::<WithSources<Diagnostic>>(&event.reason.expect("a reason"))
				.expect("reason must be JSON")
				.value;
			assert_eq!((sent.code.as_str(), sent.message.as_str()), ("DSUBS_005", "dropped"));
		}
		other => panic!("expected closed, got {other:?}"),
	}
	timeout(Duration::from_seconds_const(1).to_std(), done.notified()).await.expect("the stream must be ended");
}

#[test]
fn a_close_without_a_reason_sends_none() {
	let delivery = GrpcDurableDelivery::new(Arc::new(Notify::new()));
	let (tx, mut rx) = mpsc::unbounded_channel();
	delivery.start(tx, connection(), consuming());
	let _ = next_event(&mut rx);

	delivery.deliver_closed(CONSUMER, None);

	match next_event(&mut rx) {
		Event::DurableSubscriptionClosed(event) => assert_eq!(event.reason, None),
		other => panic!("expected closed, got {other:?}"),
	}
}

#[test]
fn a_consume_request_is_validated_like_the_ws_layer() {
	assert_eq!(parse_consume(consume_request("", None, None)).unwrap_err(), "worker must not be empty");
	assert_eq!(parse_consume(consume_request("w1", Some(0), None)).unwrap_err(), "batch must be greater than zero");
	assert_eq!(
		parse_consume(consume_request("w1", None, Some("0s"))).unwrap_err(),
		"lease_ttl must be greater than zero, got '0s'"
	);
	assert!(parse_consume(consume_request("w1", None, Some("soon")))
		.unwrap_err()
		.starts_with("invalid lease_ttl value 'soon'"));
}

#[test]
fn a_valid_consume_request_keeps_every_option() {
	let request = parse_consume(consume_request("w1", Some(7), Some("45s"))).unwrap();

	assert_eq!((request.subscription.as_str(), request.worker.as_str()), ("app::feed", "w1"));
	assert_eq!(request.options.batch, Some(ClaimCount::new(7)));
	assert_eq!(request.options.lease_ttl, Some(Duration::from_seconds_const(45)));

	let defaults = parse_consume(consume_request("w1", None, None)).unwrap();
	assert_eq!((defaults.options.batch, defaults.options.lease_ttl), (None, None));
}

#[test]
fn an_extend_by_must_be_a_positive_duration() {
	assert_eq!(parse_positive_duration("by", "30s"), Ok(Duration::from_seconds_const(30)));
	assert_eq!(parse_positive_duration("by", "0s").unwrap_err(), "by must be greater than zero, got '0s'");
	assert!(parse_positive_duration("by", "").unwrap_err().starts_with("invalid by value ''"));
}

#[test]
fn a_malformed_consumer_id_is_refused() {
	assert_eq!(parse_consumer_id("d-3"), Ok(DurableConsumerId(3)));
	assert_eq!(parse_consumer_id("3").unwrap_err(), "invalid consumer id '3'");
}

#[test]
fn only_the_consuming_identity_owns_its_stream() {
	let alice = IdentityId::root();
	let (streams, connection) = streams_with(alice);
	let id = connection.to_string();

	assert_eq!(streams.owned(&id, CONSUMER, alice).map(|(found, _)| found), Some(connection));
	assert!(streams.owned(&id, CONSUMER, IdentityId::anonymous()).is_none());
	assert!(streams.owned(&id, DurableConsumerId(2), alice).is_none());
}

#[test]
fn an_unknown_or_malformed_connection_id_owns_nothing() {
	let alice = IdentityId::root();
	let (streams, connection) = streams_with(alice);

	assert!(streams.owned("", CONSUMER, alice).is_none());
	assert!(streams.owned("not-a-uuid", CONSUMER, alice).is_none());
	assert!(streams.owned("936da01f-9abd-4d9d-80c7-02af85c822a8", CONSUMER, alice).is_none());
	assert!(streams.owned("0198c1f0-0000-7000-8000-000000000000", CONSUMER, alice).is_none());

	streams.remove(&connection);
	assert!(streams.owned(&connection.to_string(), CONSUMER, alice).is_none());
}

#[test]
fn every_token_of_an_acknowledgement_is_listed_once_in_request_order() {
	let ack = acknowledgement(DurableSubscriptionAcknowledgeRequest {
		connection_id: String::new(),
		consumer_id: "d-1".to_string(),
		accept: vec!["a".to_string()],
		release: vec!["b".to_string()],
		reject: vec!["c".to_string()],
	});

	assert_eq!(every_token(ack), ["a", "b", "c"]);
}
