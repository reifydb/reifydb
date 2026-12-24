// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::CommitVersion;

use super::*;

fn policy_row(target_type: &str) -> MultiVersionRow<()> {
	let mut row = policy::allocate();
	policy::set_id(&mut row, 7);
	policy::set_name(&mut row, "p");
	policy::set_target_type(&mut row, target_type);
	policy::set_target_namespace(&mut row, "app");
	policy::set_target_object(&mut row, "orders");
	policy::set_enabled(&mut row, true);

	MultiVersionRow {
		key: (),
		bytes: row.freeze().into(),
		version: CommitVersion(1),
	}
}

#[test]
fn test_convert_rejects_unknown_target_type() {
	let err = convert_policy(policy_row("mystery")).unwrap_err();
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "CA_145");
	assert!(diagnostic.message.contains("mystery"));
}

#[test]
fn test_convert_reads_queue_as_queue() {
	let policy = convert_policy(policy_row("queue")).unwrap();
	assert_eq!(policy.target_type, PolicyTargetType::Queue);
}

#[test]
fn test_convert_reads_durable_subscription() {
	let policy = convert_policy(policy_row("durable subscription")).unwrap();
	assert_eq!(policy.target_type, PolicyTargetType::DurableSubscription);
	assert_eq!(policy.target_namespace.as_deref(), Some("app"));
	assert_eq!(policy.target_object.as_deref(), Some("orders"));
}
