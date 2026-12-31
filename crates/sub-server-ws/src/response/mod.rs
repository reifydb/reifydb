// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::{
	error::Diagnostic,
	fragment::{Fragment, sources::WithSources},
};
use serde::Serialize;
use serde_json::{Value as JsonValue, to_string};

#[derive(Debug, Serialize)]
pub struct Response {
	pub id: String,
	#[serde(flatten)]
	pub payload: ResponsePayload,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", content = "payload")]
pub enum ResponsePayload {
	Auth(AuthResponse),
	Err(ErrResponse),
	Admin(AdminResponse),
	Command(CommandResponse),
	Query(QueryResponse),
	Call(CallResponse),
	EphemeralSubscriptionSubscribed(EphemeralSubscriptionSubscribedResponse),
	EphemeralSubscriptionUnsubscribed(EphemeralSubscriptionUnsubscribedResponse),
	DurableSubscriptionConsuming(DurableSubscriptionConsumingResponse),
	DurableSubscriptionAcknowledged(DurableSubscriptionAcknowledgedResponse),
	DurableSubscriptionExtended(DurableSubscriptionExtendedResponse),
	DurableSubscriptionCancelled(DurableSubscriptionCancelledResponse),
	Logout(LogoutResponse),
}

#[derive(Debug, Serialize)]
pub struct AuthResponse {
	#[serde(skip_serializing_if = "Option::is_none")]
	pub status: Option<String>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub token: Option<String>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub identity: Option<String>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub challenge_id: Option<String>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub payload: Option<HashMap<String, String>>,
}

#[derive(Debug, Serialize)]
pub struct ErrResponse {
	pub diagnostic: WithSources<Diagnostic>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub index: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct ResponseMeta {
	pub fingerprint: String,
	pub duration: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub commit_version: Option<String>,
	pub written_version: String,
	pub durable_version: String,
}

#[derive(Debug, Serialize)]
pub struct AdminResponse {
	pub content_type: String,
	pub body: JsonValue,
	pub meta: ResponseMeta,
}

#[derive(Debug, Serialize)]
pub struct CommandResponse {
	pub content_type: String,
	pub body: JsonValue,
	pub meta: ResponseMeta,
}

#[derive(Debug, Serialize)]
pub struct QueryResponse {
	pub content_type: String,
	pub body: JsonValue,
	pub meta: ResponseMeta,
}

#[derive(Debug, Serialize)]
pub struct CallResponse {
	pub content_type: String,
	pub body: JsonValue,
	pub meta: ResponseMeta,
}

#[derive(Debug, Serialize)]
pub struct EphemeralSubscriptionSubscribedResponse {
	pub ephemeral_subscriptions: Vec<EphemeralSubscriptionInfo>,
}

#[derive(Debug, Serialize)]
pub struct EphemeralSubscriptionInfo {
	pub index: usize,
	pub ephemeral_subscription_id: String,
}

#[derive(Debug, Serialize)]
pub struct EphemeralSubscriptionUnsubscribedResponse {
	pub ephemeral_subscription_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DurableSubscriptionConsumingResponse {
	pub consumer_id: String,
	pub subscription: String,
}

#[derive(Debug, Serialize)]
pub struct DurableSubscriptionAcknowledgedResponse {
	pub consumer_id: String,
	pub stale: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DurableSubscriptionExtendedResponse {
	pub consumer_id: String,
	pub stale: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DurableSubscriptionCancelledResponse {
	pub consumer_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct LogoutResponse {
	pub status: String,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", content = "payload")]
pub enum ServerPush {
	EphemeralSubscriptionChange(ChangePayload),
	EphemeralSubscriptionClosed(EphemeralSubscriptionClosedPayload),
	DurableSubscriptionRecords(DurableSubscriptionRecordsPayload),
	DurableSubscriptionClosed(DurableSubscriptionClosedPayload),
}

#[derive(Debug, Serialize)]
pub struct ChangePayload {
	pub entries: Vec<ChangeEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChangeEntry {
	pub ephemeral_subscription_id: String,
	pub content_type: String,
	pub body: JsonValue,
}

#[derive(Debug, Serialize)]
pub struct EphemeralSubscriptionClosedPayload {
	pub ephemeral_subscription_id: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub reason: Option<WithSources<Diagnostic>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DurableSubscriptionRecordsPayload {
	pub consumer_id: String,
	pub content_type: String,
	pub body: JsonValue,
}

#[derive(Debug, Serialize)]
pub struct DurableSubscriptionClosedPayload {
	pub consumer_id: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub reason: Option<WithSources<Diagnostic>>,
}

impl Response {
	pub fn auth(id: impl Into<String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Auth(AuthResponse {
				status: None,
				token: None,
				identity: None,
				challenge_id: None,
				payload: None,
			}),
		}
	}

	pub fn auth_authenticated(id: impl Into<String>, token: String, identity: String) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Auth(AuthResponse {
				status: Some("authenticated".to_string()),
				token: Some(token),
				identity: Some(identity),
				challenge_id: None,
				payload: None,
			}),
		}
	}

	pub fn auth_challenge(id: impl Into<String>, challenge_id: String, payload: HashMap<String, String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Auth(AuthResponse {
				status: Some("challenge".to_string()),
				token: None,
				identity: None,
				challenge_id: Some(challenge_id),
				payload: Some(payload),
			}),
		}
	}

	pub fn admin(
		id: impl Into<String>,
		content_type: impl Into<String>,
		body: JsonValue,
		meta: ResponseMeta,
	) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Admin(AdminResponse {
				content_type: content_type.into(),
				body,
				meta,
			}),
		}
	}

	pub fn query(
		id: impl Into<String>,
		content_type: impl Into<String>,
		body: JsonValue,
		meta: ResponseMeta,
	) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Query(QueryResponse {
				content_type: content_type.into(),
				body,
				meta,
			}),
		}
	}

	pub fn command(
		id: impl Into<String>,
		content_type: impl Into<String>,
		body: JsonValue,
		meta: ResponseMeta,
	) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Command(CommandResponse {
				content_type: content_type.into(),
				body,
				meta,
			}),
		}
	}

	pub fn call(
		id: impl Into<String>,
		content_type: impl Into<String>,
		body: JsonValue,
		meta: ResponseMeta,
	) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Call(CallResponse {
				content_type: content_type.into(),
				body,
				meta,
			}),
		}
	}

	pub fn ephemeral_subscribed(
		id: impl Into<String>,
		ephemeral_subscriptions: Vec<EphemeralSubscriptionInfo>,
	) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::EphemeralSubscriptionSubscribed(
				EphemeralSubscriptionSubscribedResponse {
					ephemeral_subscriptions,
				},
			),
		}
	}

	pub fn ephemeral_unsubscribed(id: impl Into<String>, ephemeral_subscription_ids: Vec<String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::EphemeralSubscriptionUnsubscribed(
				EphemeralSubscriptionUnsubscribedResponse {
					ephemeral_subscription_ids,
				},
			),
		}
	}

	pub fn durable_consuming(
		id: impl Into<String>,
		consumer_id: impl Into<String>,
		subscription: impl Into<String>,
	) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::DurableSubscriptionConsuming(DurableSubscriptionConsumingResponse {
				consumer_id: consumer_id.into(),
				subscription: subscription.into(),
			}),
		}
	}

	pub fn durable_acknowledged(id: impl Into<String>, consumer_id: impl Into<String>, stale: Vec<String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::DurableSubscriptionAcknowledged(
				DurableSubscriptionAcknowledgedResponse {
					consumer_id: consumer_id.into(),
					stale,
				},
			),
		}
	}

	pub fn durable_extended(id: impl Into<String>, consumer_id: impl Into<String>, stale: Vec<String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::DurableSubscriptionExtended(DurableSubscriptionExtendedResponse {
				consumer_id: consumer_id.into(),
				stale,
			}),
		}
	}

	pub fn durable_cancelled(id: impl Into<String>, consumer_ids: Vec<String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::DurableSubscriptionCancelled(DurableSubscriptionCancelledResponse {
				consumer_ids,
			}),
		}
	}

	pub fn logout(id: impl Into<String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Logout(LogoutResponse {
				status: "ok".to_string(),
			}),
		}
	}

	pub fn internal_error(id: impl Into<String>, code: impl Into<String>, message: impl Into<String>) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Err(ErrResponse {
				diagnostic: WithSources {
					value: Diagnostic {
						code: code.into(),
						rql: None,
						message: message.into(),
						column: None,
						fragment: Fragment::None,
						label: None,
						help: None,
						notes: Vec::new(),
						cause: None,
						operator_chain: None,
					},
				},
				index: None,
			}),
		}
	}

	pub fn rejected(id: impl Into<String>, code: impl Into<String>, message: impl Into<String>) -> Self {
		Self::internal_error(id, code, message)
	}

	pub fn error(id: impl Into<String>, diagnostic: Diagnostic) -> Self {
		Self {
			id: id.into(),
			payload: ResponsePayload::Err(ErrResponse {
				diagnostic: WithSources {
					value: diagnostic,
				},
				index: None,
			}),
		}
	}

	pub fn with_index(mut self, index: usize) -> Self {
		if let ResponsePayload::Err(err) = &mut self.payload {
			err.index = Some(index);
		}
		self
	}

	pub fn to_json(&self) -> String {
		to_string(self).expect("Failed to serialize Response")
	}
}

impl ServerPush {
	pub fn change(entries: Vec<ChangeEntry>) -> Self {
		ServerPush::EphemeralSubscriptionChange(ChangePayload {
			entries,
		})
	}

	pub fn ephemeral_subscription_closed(
		ephemeral_subscription_id: impl Into<String>,
		reason: Option<Diagnostic>,
	) -> Self {
		ServerPush::EphemeralSubscriptionClosed(EphemeralSubscriptionClosedPayload {
			ephemeral_subscription_id: ephemeral_subscription_id.into(),
			reason: reason.map(|value| WithSources {
				value,
			}),
		})
	}

	pub fn durable_subscription_records(payload: DurableSubscriptionRecordsPayload) -> Self {
		ServerPush::DurableSubscriptionRecords(payload)
	}

	pub fn durable_subscription_closed(consumer_id: impl Into<String>, reason: Option<Diagnostic>) -> Self {
		ServerPush::DurableSubscriptionClosed(DurableSubscriptionClosedPayload {
			consumer_id: consumer_id.into(),
			reason: reason.map(|value| WithSources {
				value,
			}),
		})
	}

	pub fn to_json(&self) -> String {
		to_string(self).expect("Failed to serialize ServerPush")
	}
}

#[cfg(test)]
mod tests;
