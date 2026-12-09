// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};
use serde_json::{Value as JsonValue, from_str, json};

use super::{ChangeEntry, EphemeralSubscriptionInfo, Response, ServerPush};

fn parsed(text: &str) -> JsonValue {
	from_str(text).expect("the push must be valid json")
}

fn entry(ephemeral_subscription_id: &str, body: JsonValue) -> ChangeEntry {
	ChangeEntry {
		ephemeral_subscription_id: ephemeral_subscription_id.to_string(),
		content_type: "application/vnd.reifydb.frames+json".to_string(),
		body,
	}
}

#[test]
fn a_change_push_carries_every_entry_and_no_batch_id() {
	let push = ServerPush::change(vec![entry("7", json!({"a": 1})), entry("9", json!({"b": 2}))]);

	assert_eq!(
		parsed(&push.to_json()),
		json!({"type": "EphemeralSubscriptionChange", "payload": {"entries": [
			{"ephemeral_subscription_id": "7", "content_type": "application/vnd.reifydb.frames+json", "body": {"a": 1}},
			{"ephemeral_subscription_id": "9", "content_type": "application/vnd.reifydb.frames+json", "body": {"b": 2}}
		]}})
	);
}

#[test]
fn ephemeral_subscribed_lists_each_index_with_its_own_id() {
	let response = Response::ephemeral_subscribed(
		"r",
		vec![
			EphemeralSubscriptionInfo {
				index: 0,
				ephemeral_subscription_id: "7".to_string(),
			},
			EphemeralSubscriptionInfo {
				index: 1,
				ephemeral_subscription_id: "9".to_string(),
			},
		],
	);

	assert_eq!(
		parsed(&response.to_json()),
		json!({"id": "r", "type": "EphemeralSubscriptionSubscribed", "payload": {"ephemeral_subscriptions": [
			{"index": 0, "ephemeral_subscription_id": "7"},
			{"index": 1, "ephemeral_subscription_id": "9"}
		]}})
	);
}

#[test]
fn an_ephemeral_subscription_closed_push_names_only_its_subscription() {
	assert_eq!(
		parsed(&ServerPush::ephemeral_subscription_closed("7", None).to_json()),
		json!({"type": "EphemeralSubscriptionClosed", "payload": {"ephemeral_subscription_id": "7"}})
	);
}

#[test]
fn an_ephemeral_subscription_closed_push_carries_its_reason() {
	let reason = Diagnostic {
		code: "ESUBS_005".to_string(),
		rql: None,
		message: "subscription 7 overran".to_string(),
		column: None,
		fragment: Fragment::None,
		label: Some("too slow".to_string()),
		help: Some("resubscribe".to_string()),
		notes: Vec::new(),
		cause: None,
		operator_chain: None,
	};

	let sent = parsed(&ServerPush::ephemeral_subscription_closed("7", Some(reason)).to_json());

	assert_eq!(sent["type"], json!("EphemeralSubscriptionClosed"));
	assert_eq!(sent["payload"]["ephemeral_subscription_id"], json!("7"));
	assert_eq!(sent["payload"]["reason"]["code"], json!("ESUBS_005"));
	assert_eq!(sent["payload"]["reason"]["message"], json!("subscription 7 overran"));
	assert_eq!(sent["payload"]["reason"]["label"], json!("too slow"));
	assert_eq!(sent["payload"]["reason"]["help"], json!("resubscribe"));
}

#[test]
fn an_err_frame_for_a_failed_item_carries_its_index() {
	let response = Response::internal_error("s", "X", "bad").with_index(1);

	assert_eq!(parsed(&response.to_json())["payload"]["index"], json!(1));
}

#[test]
fn an_err_frame_for_a_whole_call_failure_has_no_index() {
	let payload = &parsed(&Response::internal_error("s", "X", "bad").to_json())["payload"];

	assert!(payload.get("index").is_none(), "{payload}");
}
