// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

const PROCEDURE: &str = "queue::test";

fn token(worker: &str) -> ClaimToken {
	ClaimToken {
		queue: QueueId(9),
		partition: Partition::from_encoded(&u128::to_be_bytes(u128::MAX)),
		row: RowNumber(17),
		attempt: 2,
		worker: worker.to_string(),
	}
}

#[test]
fn test_a_token_survives_a_round_trip() {
	let original = token("worker-1");

	assert_eq!(ClaimToken::parse(PROCEDURE, &Fragment::none(), &original.format()).unwrap(), original);
}

#[test]
fn test_a_worker_id_containing_colons_survives() {
	let original = token("10.0.0.1:8080:pool:a");

	let parsed = ClaimToken::parse(PROCEDURE, &Fragment::none(), &original.format()).unwrap();

	assert_eq!(parsed.worker, "10.0.0.1:8080:pool:a");
	assert_eq!(parsed, original);
}

#[test]
fn test_the_boundary_values_of_every_numeric_field_survive() {
	let original = ClaimToken {
		queue: QueueId(u64::MAX),
		partition: Partition::from_encoded(&u128::to_be_bytes(u128::MAX)),
		row: RowNumber(u64::MAX),
		attempt: u32::MAX,
		worker: "w".to_string(),
	};

	assert_eq!(ClaimToken::parse(PROCEDURE, &Fragment::none(), &original.format()).unwrap(), original);
}

#[test]
fn test_malformed_tokens_are_rejected_rather_than_panicking() {
	for malformed in [
		"",
		"qt1",
		"qt1:9:3:17:2",
		"qt0:9:3:17:2:w",
		"qt1:nine:3:17:2:w",
		"qt1:9:340282366920938463463374607431768211456:17:2:w",
		"qt1:9:3:17:99999999999999999999:w",
		"qt1:-9:3:17:2:w",
		"qt1:9:3:17:2:",
	] {
		assert!(
			matches!(
				ClaimToken::parse(PROCEDURE, &Fragment::none(), malformed),
				Err(QueueError::TokenInvalid { .. })
			),
			"expected {malformed:?} to be rejected"
		);
	}
}
