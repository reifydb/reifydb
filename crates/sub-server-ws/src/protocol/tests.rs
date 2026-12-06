// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{params::Params, value::Value};
use serde_json::from_str;

use super::{Request, RequestPayload, SubscribeDecodeError, SubscribeRequest};

fn subscribe(json: &str) -> SubscribeRequest {
	match from_str::<Request>(json).expect("a subscribe request should deserialise").payload {
		RequestPayload::Subscribe(req) => req,
		other => panic!("expected a subscribe payload, got {other:?}"),
	}
}

#[test]
fn each_query_runs_with_the_params_at_its_own_index() {
	let queries = subscribe(
		r#"{"id":"s-1","type":"Subscribe","payload":{"subscriptions":[{"rql":"from a","params":{"monitor_id":{"type":{"id":"Utf8"},"value":"m-1"}}},{"rql":"from b","params":{"monitor_id":{"type":{"id":"Utf8"},"value":"m-2"}}}]}}"#,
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
	let queries = subscribe(
		r#"{"id":"s-1","type":"Subscribe","payload":{"subscriptions":[{"rql":"from a"},{"rql":"from b","params":[{"type":{"id":"Int32"},"value":"7"}]}]}}"#,
	)
	.into_queries()
	.unwrap();

	assert_eq!(queries[0].1, Params::None);
	assert_eq!(queries[1].1.get_ordinal(0), Some(&Value::Int32(7)));
}

#[test]
fn a_request_without_params_runs_every_query_without_params() {
	let queries = subscribe(
		r#"{"id":"s-1","type":"Subscribe","payload":{"subscriptions":[{"rql":"from a"},{"rql":"from b"}]}}"#,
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
	let err = subscribe(
		r#"{"id":"s-1","type":"Subscribe","payload":{"subscriptions":[{"rql":"from a"},{"rql":"from b","params":{"n":{"type":{"id":"Int32"},"value":"abc"}}}]}}"#,
	)
	.into_queries()
	.unwrap_err();

	assert_eq!(
		err,
		SubscribeDecodeError::InvalidParams {
			index: 1,
			message: "subscription 1: parameter $n: invalid data: cannot parse 'abc' as Int32".to_string(),
		}
	);
}

#[test]
fn an_unsubscribe_request_carries_every_id_in_order() {
	let request =
		from_str::<Request>(r#"{"id":"u-1","type":"Unsubscribe","payload":{"subscription_ids":["4","2"]}}"#)
			.expect("an unsubscribe request should deserialise");

	match request.payload {
		RequestPayload::Unsubscribe(req) => {
			assert_eq!(req.subscription_ids, vec!["4".to_string(), "2".to_string()])
		}
		other => panic!("expected an unsubscribe payload, got {other:?}"),
	}
}
