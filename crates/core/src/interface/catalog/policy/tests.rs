// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn listed(target: PolicyTargetType) -> PolicyTargetType {
	match target {
		PolicyTargetType::Table
		| PolicyTargetType::Column
		| PolicyTargetType::Namespace
		| PolicyTargetType::Procedure
		| PolicyTargetType::Function
		| PolicyTargetType::EphemeralSubscription
		| PolicyTargetType::Series
		| PolicyTargetType::Dictionary
		| PolicyTargetType::Session
		| PolicyTargetType::Feature
		| PolicyTargetType::View
		| PolicyTargetType::RingBuffer
		| PolicyTargetType::Queue
		| PolicyTargetType::DurableSubscription => target,
	}
}

const VARIANTS: [PolicyTargetType; 14] = [
	PolicyTargetType::Table,
	PolicyTargetType::Column,
	PolicyTargetType::Namespace,
	PolicyTargetType::Procedure,
	PolicyTargetType::Function,
	PolicyTargetType::EphemeralSubscription,
	PolicyTargetType::Series,
	PolicyTargetType::Dictionary,
	PolicyTargetType::Session,
	PolicyTargetType::Feature,
	PolicyTargetType::View,
	PolicyTargetType::RingBuffer,
	PolicyTargetType::Queue,
	PolicyTargetType::DurableSubscription,
];

#[test]
fn test_policy_target_type_text_round_trips_for_every_variant() {
	for target in VARIANTS {
		assert_eq!(PolicyTargetType::parse(listed(target).as_str()), Some(target), "{}", target.as_str());
	}
}

#[test]
fn test_policy_target_type_texts_are_distinct() {
	for (i, a) in VARIANTS.iter().enumerate() {
		for b in &VARIANTS[i + 1..] {
			assert_ne!(a.as_str(), b.as_str());
		}
	}
}

#[test]
fn test_policy_target_type_parse_rejects_unknown_text() {
	assert_eq!(PolicyTargetType::parse("durable_subscription"), None);
	assert_eq!(PolicyTargetType::parse("Table"), None);
	assert_eq!(PolicyTargetType::parse(""), None);
}

#[test]
fn test_queue_target_parses_as_queue() {
	assert_eq!(PolicyTargetType::parse("queue"), Some(PolicyTargetType::Queue));
}

#[test]
fn test_durable_subscription_target_text() {
	assert_eq!(PolicyTargetType::DurableSubscription.as_str(), "durable subscription");
}

#[test]
fn test_durable_subscription_target_accepts_only_connect() {
	let target = PolicyTargetType::DurableSubscription;
	assert!(target.is_valid_operation("connect"));
	assert_eq!(target.valid_operation_names(), &["connect"]);
	for op in ["from", "insert", "update", "delete", "call", "query", "ephemeral_subscription", "Connect", ""] {
		assert!(!target.is_valid_operation(op), "{op}");
	}
}

#[test]
fn test_connect_is_valid_only_for_durable_subscription() {
	for target in VARIANTS {
		assert_eq!(
			target.is_valid_operation("connect"),
			target == PolicyTargetType::DurableSubscription,
			"{}",
			target.as_str()
		);
	}
}

#[test]
fn test_valid_operation_names_agree_with_is_valid_operation() {
	for target in VARIANTS {
		for name in target.valid_operation_names() {
			assert!(target.is_valid_operation(name), "{} {name}", target.as_str());
		}
	}
}

#[test]
fn test_durable_subscription_op_round_trips() {
	assert_eq!(DurableSubscriptionOp::Connect.as_str(), "connect");
	assert_eq!(DurableSubscriptionOp::parse("connect"), Some(DurableSubscriptionOp::Connect));
	assert_eq!(DurableSubscriptionOp::parse("consume"), None);
}
