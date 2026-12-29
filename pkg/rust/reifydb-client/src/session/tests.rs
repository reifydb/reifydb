// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde_json::json;

use super::{parse_admin_response, parse_call_response, parse_command_response, parse_query_response};
use crate::{EphemeralSubscriptionUnsubscribedResponse, QueryResponse, Response, ResponsePayload};

fn ephemeral_unsubscribed() -> Response {
	Response {
		id: "req-1".to_string(),
		payload: ResponsePayload::EphemeralSubscriptionUnsubscribed(
			EphemeralSubscriptionUnsubscribedResponse {
				ephemeral_subscription_ids: vec!["sub-1".to_string()],
			},
		),
	}
}

#[test]
fn a_malformed_results_envelope_fails_the_request_with_a_decode_error() {
	// Zero result sets is a valid answer, so a body that fails to decode must reach the caller as an error.
	let response = Response {
		id: "req-1".to_string(),
		payload: ResponsePayload::Query(QueryResponse {
			content_type: "application/vnd.reifydb.results".to_string(),
			body: json!({ "results": [{ "columns": "not a column list" }] }),
			meta: None,
		}),
	};

	match parse_query_response(response) {
		Err(error) => assert_eq!(error.0.code, "DECODE"),
		Ok(result) => panic!("a malformed envelope decoded as {} result sets", result.result_sets.len()),
	}
}

#[test]
fn an_unexpected_response_type_fails_the_request_instead_of_panicking() {
	// A server reply of the wrong kind is bad wire data, so it must reach the caller, not abort its task.
	assert_eq!(
		parse_admin_response(ephemeral_unsubscribed()).err().map(|error| error.0.code),
		Some("UNEXPECTED_RESPONSE".to_string())
	);
	assert_eq!(
		parse_command_response(ephemeral_unsubscribed()).err().map(|error| error.0.code),
		Some("UNEXPECTED_RESPONSE".to_string())
	);
	assert_eq!(
		parse_query_response(ephemeral_unsubscribed()).err().map(|error| error.0.code),
		Some("UNEXPECTED_RESPONSE".to_string())
	);
	assert_eq!(
		parse_call_response(ephemeral_unsubscribed()).err().map(|error| error.0.code),
		Some("UNEXPECTED_RESPONSE".to_string())
	);
}
