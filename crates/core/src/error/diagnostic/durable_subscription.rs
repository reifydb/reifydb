// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub fn queue_access_refused(queue: &str, subscription: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_002".to_string(),
		rql: None,
		message: format!(
			"queue access refused: queue `{}` is the queue of durable subscription `{}`",
			queue, subscription
		),
		fragment: Fragment::None,
		label: Some("queue access refused".to_string()),
		help: Some("the queue is consumed through its durable subscription".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn token_not_in_batch(consumer_id: &str, token: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_004".to_string(),
		rql: None,
		message: format!("token `{}` is not part of the in-flight batch of consumer `{}`", token, consumer_id),
		fragment: Fragment::None,
		label: Some("token outside the batch".to_string()),
		help: Some("send only tokens from the last DurableSubscriptionRecords of this consumer; nothing in this request was applied".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn subscription_dropped(subscription: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_005".to_string(),
		rql: None,
		message: format!("durable subscription `{}` was dropped", subscription),
		fragment: Fragment::None,
		label: Some("subscription dropped".to_string()),
		help: Some("the subscription and its unread items are gone; create it again to consume".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn consumer_taken_over(consumer_id: &str, subscription: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_006".to_string(),
		rql: None,
		message: format!("consumer `{}` of durable subscription `{}` was taken over by a newer consumer", consumer_id, subscription),
		fragment: Fragment::None,
		label: Some("taken over".to_string()),
		help: Some("a durable subscription has one live consumer; items this consumer left unacknowledged are delivered again after their lease ends".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn identity_changed(consumer_id: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_007".to_string(),
		rql: None,
		message: format!(
			"consumer `{}` was closed because the identity of its connection changed",
			consumer_id
		),
		fragment: Fragment::None,
		label: Some("identity changed".to_string()),
		help: Some("consume again; the connect policy is checked for the new identity".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn connect_revoked(subscription: &str, cause: Diagnostic) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_008".to_string(),
		rql: None,
		message: format!("this identity may no longer connect to durable subscription `{}`", subscription),
		fragment: Fragment::None,
		label: Some("connect revoked".to_string()),
		help: Some("the connect policy no longer allows this identity; see the cause".to_string()),
		column: None,
		notes: vec![],
		cause: Some(Box::new(cause)),
		operator_chain: None,
	}
}

pub fn over_limit(what: &str, given: &str, limit: &str, help: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_009".to_string(),
		rql: None,
		message: format!("{} {} is over the limit of {}", what, given, limit),
		fragment: Fragment::None,
		label: Some("over the limit".to_string()),
		help: Some(help.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn source_flow_failed(subscription: &str, reason: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_010".to_string(),
		rql: None,
		message: format!("the flow that feeds durable subscription `{}` failed: {}", subscription, reason),
		fragment: Fragment::None,
		label: Some("source flow failed".to_string()),
		help: Some("every queued item was delivered before this close; fix the cause, then drop and create the subscription again".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn records_not_encodable(consumer_id: &str, message: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_011".to_string(),
		rql: None,
		message: format!("records for consumer `{}` could not be encoded: {}", consumer_id, message),
		fragment: Fragment::None,
		label: Some("encode failure".to_string()),
		help: Some("the batch stays leased and is delivered again after its lease ends; consume with another format".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn not_positive(what: &str) -> Diagnostic {
	Diagnostic {
		code: "DSUBS_012".to_string(),
		rql: None,
		message: format!("{} must be greater than zero", what),
		fragment: Fragment::None,
		label: Some("not greater than zero".to_string()),
		help: Some(format!("give a {} above zero, or leave it out to use the default", what)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
