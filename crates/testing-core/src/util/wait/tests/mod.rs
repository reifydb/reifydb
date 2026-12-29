// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

mod os_threads;

#[tokio::test]
async fn test_wait_for_immediate() {
	wait_for(|| true, "Should not timeout").await;
}

#[tokio::test]
#[should_panic(expected = "Timeout after")]
async fn test_wait_for_timeout() {
	wait_for_condition(
		|| false,
		Duration::from_milliseconds(10).unwrap(),
		Duration::from_milliseconds(1).unwrap(),
		"Condition never becomes true",
	)
	.await;
}
