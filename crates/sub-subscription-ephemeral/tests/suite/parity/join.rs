// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::parity::common::create_ephemeral_subscription_error;

#[test]
fn join_rejected_in_ephemeral_subscription() {
	let diag = create_ephemeral_subscription_error(
		"from app::t | left join { from app::other }  as o using (id,  o.id)",
	);
	assert_eq!(diag.code, "ESUBS_004", "expected ESUBS_004, got {:?}: {}", diag.code, diag.message);
	assert!(diag.message.contains("join"), "diagnostic should name the offending operator: {}", diag.message);
}
