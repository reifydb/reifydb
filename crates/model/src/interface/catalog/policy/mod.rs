// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

pub type PolicyId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataOp {
	From,
	Insert,
	Update,
	Delete,
}

impl DataOp {
	pub const ALL: &'static [DataOp] = &[DataOp::From, DataOp::Insert, DataOp::Update, DataOp::Delete];

	pub fn as_str(&self) -> &'static str {
		match self {
			DataOp::From => "from",
			DataOp::Insert => "insert",
			DataOp::Update => "update",
			DataOp::Delete => "delete",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"from" => Some(DataOp::From),
			"insert" => Some(DataOp::Insert),
			"update" => Some(DataOp::Update),
			"delete" => Some(DataOp::Delete),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallableOp {
	Call,
}

impl CallableOp {
	pub const ALL: &'static [CallableOp] = &[CallableOp::Call];

	pub fn as_str(&self) -> &'static str {
		match self {
			CallableOp::Call => "call",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"call" => Some(CallableOp::Call),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionOp {
	Admin,
	Command,
	Query,
	EphemeralSubscription,
}

impl SessionOp {
	pub const ALL: &'static [SessionOp] =
		&[SessionOp::Admin, SessionOp::Command, SessionOp::Query, SessionOp::EphemeralSubscription];

	pub fn as_str(&self) -> &'static str {
		match self {
			SessionOp::Admin => "admin",
			SessionOp::Command => "command",
			SessionOp::Query => "query",
			SessionOp::EphemeralSubscription => "ephemeral_subscription",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"admin" => Some(SessionOp::Admin),
			"command" => Some(SessionOp::Command),
			"query" => Some(SessionOp::Query),
			"ephemeral_subscription" => Some(SessionOp::EphemeralSubscription),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurableSubscriptionOp {
	Connect,
}

impl DurableSubscriptionOp {
	pub fn as_str(&self) -> &'static str {
		match self {
			DurableSubscriptionOp::Connect => "connect",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"connect" => Some(DurableSubscriptionOp::Connect),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PolicyTargetType {
	Table,
	Column,
	Namespace,
	Procedure,
	Function,
	EphemeralSubscription,
	Series,
	Dictionary,
	Session,
	Feature,
	View,
	RingBuffer,
	Queue,
	DurableSubscription,
}

impl PolicyTargetType {
	pub fn as_str(&self) -> &'static str {
		match self {
			PolicyTargetType::Table => "table",
			PolicyTargetType::Column => "column",
			PolicyTargetType::Namespace => "namespace",
			PolicyTargetType::Procedure => "procedure",
			PolicyTargetType::Function => "function",
			PolicyTargetType::EphemeralSubscription => "ephemeral subscription",
			PolicyTargetType::Series => "series",
			PolicyTargetType::Dictionary => "dictionary",
			PolicyTargetType::Session => "session",
			PolicyTargetType::Feature => "feature",
			PolicyTargetType::View => "view",
			PolicyTargetType::RingBuffer => "ringbuffer",
			PolicyTargetType::Queue => "queue",
			PolicyTargetType::DurableSubscription => "durable subscription",
		}
	}

	pub fn parse(s: &str) -> Option<Self> {
		match s {
			"table" => Some(PolicyTargetType::Table),
			"column" => Some(PolicyTargetType::Column),
			"namespace" => Some(PolicyTargetType::Namespace),
			"procedure" => Some(PolicyTargetType::Procedure),
			"function" => Some(PolicyTargetType::Function),
			"ephemeral subscription" => Some(PolicyTargetType::EphemeralSubscription),
			"series" => Some(PolicyTargetType::Series),
			"dictionary" => Some(PolicyTargetType::Dictionary),
			"session" => Some(PolicyTargetType::Session),
			"feature" => Some(PolicyTargetType::Feature),
			"view" => Some(PolicyTargetType::View),
			"ringbuffer" => Some(PolicyTargetType::RingBuffer),
			"queue" => Some(PolicyTargetType::Queue),
			"durable subscription" => Some(PolicyTargetType::DurableSubscription),
			_ => None,
		}
	}

	pub fn is_valid_operation(&self, op: &str) -> bool {
		match self {
			PolicyTargetType::Table
			| PolicyTargetType::View
			| PolicyTargetType::Series
			| PolicyTargetType::RingBuffer
			| PolicyTargetType::Dictionary
			| PolicyTargetType::Column
			| PolicyTargetType::Namespace => DataOp::parse(op).is_some(),
			PolicyTargetType::Procedure | PolicyTargetType::Function => CallableOp::parse(op).is_some(),
			PolicyTargetType::Session => SessionOp::parse(op).is_some(),
			PolicyTargetType::DurableSubscription => DurableSubscriptionOp::parse(op).is_some(),
			PolicyTargetType::EphemeralSubscription
			| PolicyTargetType::Feature
			| PolicyTargetType::Queue => false,
		}
	}

	pub fn valid_operation_names(&self) -> &'static [&'static str] {
		match self {
			PolicyTargetType::Table
			| PolicyTargetType::View
			| PolicyTargetType::Series
			| PolicyTargetType::RingBuffer
			| PolicyTargetType::Dictionary
			| PolicyTargetType::Column
			| PolicyTargetType::Namespace => &["from", "insert", "update", "delete"],
			PolicyTargetType::Procedure | PolicyTargetType::Function => &["call"],
			PolicyTargetType::Session => &["admin", "command", "query", "ephemeral_subscription"],
			PolicyTargetType::DurableSubscription => &["connect"],
			PolicyTargetType::EphemeralSubscription
			| PolicyTargetType::Feature
			| PolicyTargetType::Queue => &[],
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Policy {
	pub id: PolicyId,
	pub name: Option<String>,
	pub target_type: PolicyTargetType,
	pub target_namespace: Option<String>,
	pub target_object: Option<String>,
	pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PolicyOperation {
	pub policy_id: PolicyId,
	pub operation: String,
	pub body_source: String,
}

pub struct PolicyToCreate {
	pub name: Option<String>,
	pub target_type: PolicyTargetType,
	pub target_namespace: Option<String>,
	pub target_object: Option<String>,
	pub operations: Vec<PolicyOpToCreate>,
}

pub struct PolicyOpToCreate {
	pub operation: String,
	pub body_source: String,
}

#[cfg(test)]
mod tests;
