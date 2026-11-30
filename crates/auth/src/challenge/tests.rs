// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::clock::MockClock;

use super::*;

fn test_clock_and_rng() -> (Clock, MockClock, Rng) {
	let mock = MockClock::from_millis(1000);
	(Clock::Mock(mock.clone()), mock, Rng::seeded(42))
}

#[test]
fn test_create_and_consume() {
	let (clock, _, rng) = test_clock_and_rng();
	let store = ChallengeStore::new(Duration::from_seconds(60).unwrap());
	let data = HashMap::from([("nonce".to_string(), "abc123".to_string())]);

	let id = store.create(
		IdentityId::anonymous(),
		"alice".to_string(),
		"solana".to_string(),
		data,
		None,
		&clock,
		&rng,
	);
	let info = store.consume(&id).unwrap();

	assert_eq!(info.identifier, "alice");
	assert_eq!(info.method, "solana");
	assert_eq!(info.payload.get("nonce").unwrap(), "abc123");
}

#[test]
fn test_one_time_use() {
	let (clock, _, rng) = test_clock_and_rng();
	let store = ChallengeStore::new(Duration::from_seconds(60).unwrap());
	let id = store.create(
		IdentityId::anonymous(),
		"alice".to_string(),
		"solana".to_string(),
		HashMap::new(),
		None,
		&clock,
		&rng,
	);

	assert!(store.consume(&id).is_some());
	assert!(store.consume(&id).is_none());
}

#[test]
fn test_unknown_challenge() {
	let store = ChallengeStore::new(Duration::from_seconds(60).unwrap());
	assert!(store.consume("nonexistent").is_none());
}

#[test]
fn test_pending_public_key_round_trips_outside_the_payload() {
	let (clock, _, rng) = test_clock_and_rng();
	let store = ChallengeStore::new(Duration::from_seconds(60).unwrap());

	let id = store.create(
		IdentityId::anonymous(),
		"wallet".to_string(),
		"solana".to_string(),
		HashMap::from([("message".to_string(), "sign me".to_string())]),
		Some("PubKey111".to_string()),
		&clock,
		&rng,
	);
	let info = store.consume(&id).unwrap();

	assert_eq!(info.pending_public_key.as_deref(), Some("PubKey111"));
	assert!(!info.payload.contains_key("public_key"), "the pending key must never reach the client payload");
}

#[test]
fn test_expired_challenge() {
	let (clock, mock, rng) = test_clock_and_rng();
	let store = ChallengeStore::new(Duration::from_milliseconds(1).unwrap());
	let id = store.create(
		IdentityId::anonymous(),
		"alice".to_string(),
		"solana".to_string(),
		HashMap::new(),
		None,
		&clock,
		&rng,
	);

	mock.advance_millis(10);
	assert!(store.consume(&id).is_none());
}
