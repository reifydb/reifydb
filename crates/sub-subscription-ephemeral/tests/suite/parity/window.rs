// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::parity::common::create_ephemeral_subscription_error;

#[test]
fn window_rejected_in_ephemeral_subscription() {
	let diag = create_ephemeral_subscription_error(
		"from app::t | window tumbling { math::sum(qty) } with { duration: 100ms }",
	);
	assert_eq!(diag.code, "ESUBS_004", "expected ESUBS_004, got {:?}: {}", diag.code, diag.message);
	assert!(diag.message.contains("window"), "diagnostic should name the offending operator: {}", diag.message);
}
