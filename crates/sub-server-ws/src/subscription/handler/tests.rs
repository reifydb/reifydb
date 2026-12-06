// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine::subscription::{HydrateError, HydrationBound};
use reifydb_sub_core::{errors::CreateSubscriptionError, handler::SubscribeError};
use reifydb_sub_server::execute::ExecuteError;
use reifydb_value::value::{identity::IdentityId, subscription::hydration_rows::HydrationRows};
use serde_json::{Value as JsonValue, from_str};

use super::{decode_error_to_response, hydration_close_reason, subscribe_error_to_response, subscribe_identity};
use crate::protocol::{Request, RequestPayload};

fn payload(text: &str) -> JsonValue {
	from_str::<JsonValue>(text).expect("the frame must be valid json")["payload"].clone()
}

#[test]
fn missing_identity_must_not_resolve_to_root() {
	assert_eq!(subscribe_identity(None), IdentityId::anonymous());
}

#[test]
fn an_explicitly_authenticated_identity_is_preserved() {
	assert_eq!(subscribe_identity(Some(IdentityId::root())), IdentityId::root());
	assert_eq!(subscribe_identity(Some(IdentityId::anonymous())), IdentityId::anonymous());
}

#[test]
fn a_row_cap_failure_gives_a_close_reason_with_its_fix() {
	let reason = hydration_close_reason(SubscribeError::HydrationFailed {
		index: 0,
		error: HydrateError::RowCapExceeded {
			cap: 200,
			bound: HydrationBound::Absent,
		},
		rql: "from a::b".to_string(),
		rows_max: HydrationRows::new(200),
	});

	assert_eq!(reason.code, "HYDRATION_TOO_LARGE");
	assert!(reason.message.contains("TAKE"), "{}", reason.message);
	assert!(reason.message.contains("from a::b"), "{}", reason.message);
}

#[test]
fn a_create_failure_names_its_item_in_the_frame() {
	let frame = subscribe_error_to_response(
		"s",
		SubscribeError::Create {
			index: 2,
			error: CreateSubscriptionError::Execute(ExecuteError::Timeout),
		},
	);

	let payload = payload(&frame);
	assert_eq!(payload["index"], 2, "{payload}");
	assert_eq!(payload["diagnostic"]["code"], "QUERY_TIMEOUT", "{payload}");
}

#[test]
fn a_lease_failure_names_no_item_in_the_frame() {
	let frame = subscribe_error_to_response(
		"s",
		SubscribeError::LeaseFailed {
			code: "TXN_012",
			message: "evicted".to_string(),
		},
	);

	let payload = payload(&frame);
	assert!(payload.get("index").is_none(), "{payload}");
}

#[test]
fn a_bad_param_names_its_item_in_the_frame() {
	let request = from_str::<Request>(
		r#"{"id":"s","type":"Subscribe","payload":{"subscriptions":[{"rql":"from a"},{"rql":"from b","params":{"n":{"type":{"id":"Int32"},"value":"abc"}}}]}}"#,
	)
	.expect("a subscribe request should deserialise");
	let RequestPayload::Subscribe(subscribe) = request.payload else {
		panic!("expected a subscribe payload");
	};
	let err = subscribe.into_queries().unwrap_err();

	let payload = payload(&decode_error_to_response("s", err));
	assert_eq!(payload["index"], 1, "{payload}");
	assert_eq!(payload["diagnostic"]["code"], "INVALID_PARAMS", "{payload}");
}
