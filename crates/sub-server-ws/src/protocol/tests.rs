// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sub_server::format::WireFormat;
use reifydb_value::{params::Params, value::Value};
use serde_json::from_str;

use super::{EphemeralSubscribeDecodeError, EphemeralSubscriptionSubscribeRequest, Request, RequestPayload};

fn ephemeral_subscribe(json: &str) -> EphemeralSubscriptionSubscribeRequest {
	match from_str::<Request>(json).expect("a subscribe request should deserialise").payload {
		RequestPayload::EphemeralSubscriptionSubscribe(req) => req,
		other => panic!("expected a subscribe payload, got {other:?}"),
	}
}

#[test]
fn each_query_runs_with_the_params_at_its_own_index() {
	let queries = ephemeral_subscribe(
		r#"{"id":"s-1","type":"EphemeralSubscriptionSubscribe","payload":{"ephemeral_subscriptions":[{"rql":"from a","params":{"monitor_id":{"type":{"id":"Utf8"},"value":"m-1"}}},{"rql":"from b","params":{"monitor_id":{"type":{"id":"Utf8"},"value":"m-2"}}}]}}"#,
	)
	.into_queries()
	.unwrap();

	assert_eq!(queries.len(), 2);
	assert_eq!(queries[0].0, "from a");
	assert_eq!(queries[0].1.get_named("monitor_id"), Some(&Value::Utf8("m-1".to_string())));
	assert_eq!(queries[1].0, "from b");
	assert_eq!(queries[1].1.get_named("monitor_id"), Some(&Value::Utf8("m-2".to_string())));
}

#[test]
fn an_entry_without_params_runs_its_query_without_params() {
	let queries = ephemeral_subscribe(
		r#"{"id":"s-1","type":"EphemeralSubscriptionSubscribe","payload":{"ephemeral_subscriptions":[{"rql":"from a"},{"rql":"from b","params":[{"type":{"id":"Int32"},"value":"7"}]}]}}"#,
	)
	.into_queries()
	.unwrap();

	assert_eq!(queries[0].1, Params::None);
	assert_eq!(queries[1].1.get_ordinal(0), Some(&Value::Int32(7)));
}

#[test]
fn a_request_without_params_runs_every_query_without_params() {
	let queries = ephemeral_subscribe(
		r#"{"id":"s-1","type":"EphemeralSubscriptionSubscribe","payload":{"ephemeral_subscriptions":[{"rql":"from a"},{"rql":"from b"}]}}"#,
	)
	.into_queries()
	.unwrap();

	assert_eq!(queries.len(), 2);
	assert_eq!(queries[0].0, "from a");
	assert_eq!(queries[0].1, Params::None);
	assert_eq!(queries[1].0, "from b");
	assert_eq!(queries[1].1, Params::None);
}

#[test]
fn an_invalid_param_names_the_query_it_belongs_to() {
	let err = ephemeral_subscribe(
		r#"{"id":"s-1","type":"EphemeralSubscriptionSubscribe","payload":{"ephemeral_subscriptions":[{"rql":"from a"},{"rql":"from b","params":{"n":{"type":{"id":"Int32"},"value":"abc"}}}]}}"#,
	)
	.into_queries()
	.unwrap_err();

	assert_eq!(
		err,
		EphemeralSubscribeDecodeError::InvalidParams {
			index: 1,
			message: "subscription 1: parameter $n: invalid data: cannot parse 'abc' as Int32".to_string(),
		}
	);
}

#[test]
fn an_ephemeral_unsubscribe_request_carries_every_id_in_order() {
	let request = from_str::<Request>(
		r#"{"id":"u-1","type":"EphemeralSubscriptionUnsubscribe","payload":{"ephemeral_subscription_ids":["4","2"]}}"#,
	)
	.expect("an unsubscribe request should deserialise");

	match request.payload {
		RequestPayload::EphemeralSubscriptionUnsubscribe(req) => {
			assert_eq!(req.ephemeral_subscription_ids, vec!["4".to_string(), "2".to_string()])
		}
		other => panic!("expected an unsubscribe payload, got {other:?}"),
	}
}

fn durable(json: &str) -> RequestPayload {
	from_str::<Request>(json).expect("a durable subscription request should deserialise").payload
}

#[test]
fn a_durable_consume_request_reads_every_field() {
	let RequestPayload::DurableSubscriptionConsume(consume) = durable(
		r#"{"id":"r1","type":"DurableSubscriptionConsume","payload":{"subscription":"alice::orders_feed","worker":"c1","batch":100,"lease_ttl":"30s","format":"rbcf"}}"#,
	) else {
		panic!("expected a consume payload");
	};

	assert_eq!(consume.subscription, "alice::orders_feed");
	assert_eq!(consume.worker, "c1");
	assert_eq!(consume.batch, Some(100));
	assert_eq!(consume.lease_ttl.as_deref(), Some("30s"));
	assert_eq!(consume.format, WireFormat::Rbcf);
}

#[test]
fn a_durable_consume_request_defaults_to_results_and_no_options() {
	let RequestPayload::DurableSubscriptionConsume(consume) = durable(
		r#"{"id":"r1","type":"DurableSubscriptionConsume","payload":{"subscription":"alice::orders_feed","worker":"c1"}}"#,
	) else {
		panic!("expected a consume payload");
	};

	assert_eq!(consume.format, WireFormat::Results);
	assert_eq!(consume.batch, None);
	assert_eq!(consume.lease_ttl, None);
}

#[test]
fn a_durable_acknowledge_request_reads_its_three_lists() {
	let RequestPayload::DurableSubscriptionAcknowledge(acknowledge) = durable(
		r#"{"id":"r2","type":"DurableSubscriptionAcknowledge","payload":{"consumer_id":"d-1","accept":["qt1:9:0:1:1:c1"],"release":["qt1:9:0:2:1:c1"],"reject":["qt1:9:0:3:1:c1"]}}"#,
	) else {
		panic!("expected an acknowledge payload");
	};

	assert_eq!(acknowledge.consumer_id, "d-1");
	assert_eq!(acknowledge.accept, ["qt1:9:0:1:1:c1"]);
	assert_eq!(acknowledge.release, ["qt1:9:0:2:1:c1"]);
	assert_eq!(acknowledge.reject, ["qt1:9:0:3:1:c1"]);
}

#[test]
fn a_durable_acknowledge_request_defaults_missing_lists_to_empty() {
	let RequestPayload::DurableSubscriptionAcknowledge(acknowledge) =
		durable(r#"{"id":"r2","type":"DurableSubscriptionAcknowledge","payload":{"consumer_id":"d-1"}}"#)
	else {
		panic!("expected an acknowledge payload");
	};

	assert!(acknowledge.accept.is_empty());
	assert!(acknowledge.release.is_empty());
	assert!(acknowledge.reject.is_empty());
}

#[test]
fn a_durable_extend_request_reads_tokens_and_by() {
	let RequestPayload::DurableSubscriptionExtend(extend) = durable(
		r#"{"id":"r3","type":"DurableSubscriptionExtend","payload":{"consumer_id":"d-1","tokens":["qt1:9:0:2:1:c1"],"by":"2m"}}"#,
	) else {
		panic!("expected an extend payload");
	};

	assert_eq!(extend.consumer_id, "d-1");
	assert_eq!(extend.tokens, ["qt1:9:0:2:1:c1"]);
	assert_eq!(extend.by, "2m");
}

#[test]
fn a_durable_cancel_request_reads_its_consumer_ids() {
	let RequestPayload::DurableSubscriptionCancel(cancel) =
		durable(r#"{"id":"r4","type":"DurableSubscriptionCancel","payload":{"consumer_ids":["d-1","d-2"]}}"#)
	else {
		panic!("expected a cancel payload");
	};

	assert_eq!(cancel.consumer_ids, ["d-1", "d-2"]);
}
