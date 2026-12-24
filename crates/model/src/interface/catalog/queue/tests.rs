// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_value::util::cowvec::CowVec;

use super::{retry_attempts::RetryAttempts, *};

#[test]
fn test_item_state_roundtrips_with_no_temporals_set() {
	let state = QueueItemState::ready(None);

	let decoded = decode_queue_item_state(&encode_queue_item_state(&state)).unwrap();

	assert_eq!(decoded, state);
	assert_eq!(decoded.not_before, None);
	assert_eq!(decoded.lease_deadline, None);
	assert_eq!(decoded.backoff_until, None);
}

#[test]
fn test_item_state_roundtrips_with_every_field_set() {
	let state = QueueItemState {
		status: QueueItemStatus::Leased,
		attempt: 3,
		budget_base: 7,
		key_hash: 0xDEAD_BEEF_CAFE_F00D,
		not_before: Some(DateTime::from_nanos(1_000)),
		lease_deadline: Some(DateTime::from_nanos(2_000)),
		backoff_until: Some(DateTime::from_nanos(3_000)),
	};

	let decoded = decode_queue_item_state(&encode_queue_item_state(&state)).unwrap();

	assert_eq!(decoded, state);
}

#[test]
fn test_every_status_survives_its_tag() {
	for status in [
		QueueItemStatus::Ready,
		QueueItemStatus::Leased,
		QueueItemStatus::Done,
		QueueItemStatus::Dead,
		QueueItemStatus::Parked,
	] {
		assert_eq!(QueueItemStatus::try_from(status.tag()), Ok(status));
	}
}

#[test]
fn test_an_unknown_status_tag_does_not_decode() {
	let mut row = encode_queue_item_state(&QueueItemState::ready(None)).thaw();
	item_state_shape::SHAPE.set::<u8>(&mut row, item_state_shape::STATUS, 99);

	assert_eq!(decode_queue_item_state(&row.freeze()), None);
}

#[test]
fn test_partition_counters_roundtrip() {
	let counters = QueuePartitionCounters {
		depth: 42,
		in_flight: 7,
		blocked_keys: 3,
		dead: 5,
		done: 11,
	};

	assert_eq!(decode_queue_partition_counters(&encode_queue_partition_counters(&counters)), counters);
}

#[test]
fn test_partition_counters_keep_all_five_fields_apart() {
	let counters = QueuePartitionCounters {
		depth: 1,
		in_flight: 2,
		blocked_keys: 3,
		dead: 4,
		done: 5,
	};

	let decoded = decode_queue_partition_counters(&encode_queue_partition_counters(&counters));

	assert_eq!(
		[decoded.depth, decoded.in_flight, decoded.blocked_keys, decoded.dead, decoded.done],
		[1, 2, 3, 4, 5]
	);
}

#[test]
fn test_an_absent_counter_row_reads_as_zero() {
	let row = partition_counters_shape::SHAPE.allocate_pod().freeze();

	assert_eq!(decode_queue_partition_counters(&row), QueuePartitionCounters::default());
}

#[test]
fn test_an_attempt_record_roundtrips_with_its_optional_fields_absent() {
	let record = QueueAttemptRecord {
		worker: "worker-1".to_string(),
		outcome: AttemptOutcome::Ok,
		response: None,
		finished_at: DateTime::from_nanos(1_234),
		lost: false,
		anomaly: None,
	};

	let decoded = decode_queue_attempt(&encode_queue_attempt(&record)).unwrap();

	assert_eq!(decoded, record);
	assert_eq!(decoded.response, None);
	assert_eq!(decoded.anomaly, None);
}

#[test]
fn test_an_attempt_record_roundtrips_with_every_field_set() {
	let record = QueueAttemptRecord {
		worker: "10.0.0.1:8080".to_string(),
		outcome: AttemptOutcome::Err,
		response: Some("connection refused".to_string()),
		finished_at: DateTime::from_nanos(9_999),
		lost: true,
		anomaly: Some("stale: item is no longer leased".to_string()),
	};

	assert_eq!(decode_queue_attempt(&encode_queue_attempt(&record)).unwrap(), record);
}

#[test]
fn test_every_attempt_outcome_survives_its_tag() {
	for outcome in [AttemptOutcome::Ok, AttemptOutcome::Err, AttemptOutcome::Dead] {
		assert_eq!(AttemptOutcome::try_from(outcome.tag()), Ok(outcome));
	}
}

#[test]
fn test_an_unknown_attempt_outcome_tag_does_not_decode() {
	let mut row = encode_queue_attempt(&QueueAttemptRecord {
		worker: "w".to_string(),
		outcome: AttemptOutcome::Ok,
		response: None,
		finished_at: DateTime::from_nanos(1),
		lost: false,
		anomaly: None,
	})
	.thaw();
	row.set_outcome(99);

	assert_eq!(decode_queue_attempt(&row.freeze()), None);
}

#[test]
fn test_a_deduplication_record_roundtrips_its_row_number_and_expiry() {
	let row_number = RowNumber(9_007_199_254_740_993);
	let expires_at = DateTime::from_nanos(1_700_000_000_000_000_000);

	let decoded = decode_queue_deduplication(&encode_queue_deduplication(row_number, expires_at)).unwrap();

	assert_eq!(decoded, (row_number, expires_at));
}

#[test]
fn test_a_deduplication_record_survives_boundary_row_numbers_and_instants() {
	for row_number in [RowNumber(0), RowNumber(1), RowNumber(u64::MAX)] {
		for expires_at in [DateTime::from_nanos(0), DateTime::from_nanos(i64::MAX)] {
			let encoded = encode_queue_deduplication(row_number, expires_at);

			assert_eq!(decode_queue_deduplication(&encoded).unwrap(), (row_number, expires_at));
		}
	}
}

#[test]
fn test_a_truncated_deduplication_record_does_not_decode() {
	let full = encode_queue_deduplication(RowNumber(7), DateTime::from_nanos(11)).into_bytes();

	for length in 0..full.len() {
		let truncated = EncodedQueueDeduplicationRow::from(EncodedBytes(CowVec::new(
			full.as_slice()[..length].to_vec(),
		)));

		assert_eq!(decode_queue_deduplication(&truncated), None, "a {length}-byte record must not decode");
	}

	assert!(
		decode_queue_deduplication(&EncodedQueueDeduplicationRow::from(full)).is_some(),
		"the full-width record must still decode, otherwise the guard rejects everything"
	);
}

#[test]
fn test_an_item_with_no_not_before_is_due_at_epoch() {
	assert_eq!(QueueItemState::ready(None).due(), DateTime::from_nanos(0));
	assert_eq!(QueueItemState::ready(Some(DateTime::from_nanos(9))).due(), DateTime::from_nanos(9));
}

fn leased(attempt: u32, budget_base: u32) -> QueueItemState {
	QueueItemState {
		status: QueueItemStatus::Leased,
		attempt,
		budget_base,
		key_hash: 0,
		not_before: None,
		lease_deadline: None,
		backoff_until: None,
	}
}

fn retry_policy(attempts: u32, backoff: Duration) -> QueueRetry {
	QueueRetry {
		attempts,
		backoff,
	}
}

#[test]
fn test_a_backed_off_item_is_due_at_the_backoff_not_the_original_not_before() {
	let state = QueueItemState {
		not_before: Some(DateTime::from_nanos(5)),
		backoff_until: Some(DateTime::from_nanos(90)),
		..leased(1, 0)
	};
	assert_eq!(state.due(), DateTime::from_nanos(90));

	let overdue_backoff = QueueItemState {
		not_before: Some(DateTime::from_nanos(90)),
		backoff_until: Some(DateTime::from_nanos(5)),
		..leased(1, 0)
	};
	assert_eq!(
		overdue_backoff.due(),
		DateTime::from_nanos(90),
		"a user-declared not_before in the future must still hold a retried item back"
	);
}

#[test]
fn test_the_backoff_delay_doubles_per_attempt_in_this_life() {
	let base = Duration::from_seconds_const(10);
	let cap = Duration::from_hours_const(1);

	assert_eq!(backoff_delay(base, cap, 1), Duration::from_seconds_const(10));
	assert_eq!(backoff_delay(base, cap, 2), Duration::from_seconds_const(20));
	assert_eq!(backoff_delay(base, cap, 3), Duration::from_seconds_const(40));
	assert_eq!(backoff_delay(base, cap, 4), Duration::from_seconds_const(80));
}

#[test]
fn test_the_backoff_delay_clamps_at_the_cap() {
	let base = Duration::from_seconds_const(10);
	let cap = Duration::from_hours_const(1);

	assert_eq!(backoff_delay(base, cap, 9), Duration::from_seconds_const(2560));
	assert_eq!(backoff_delay(base, cap, 10), cap, "10 doublings of 10s exceed 1h");
	assert_eq!(backoff_delay(base, cap, 64), cap, "a shift wider than i64 must clamp, not wrap");
	assert_eq!(backoff_delay(base, cap, u32::MAX), cap);
}

#[test]
fn test_the_first_attempt_of_a_life_waits_one_base_interval() {
	let base = Duration::from_seconds_const(10);
	let cap = Duration::from_hours_const(1);

	assert_eq!(backoff_delay(base, cap, 1), base);
	assert_eq!(backoff_delay(base, cap, 0), base, "a degenerate zero must not underflow the shift");
}

#[test]
fn test_the_budget_is_spent_when_attempts_in_this_life_reach_the_limit() {
	assert!(!is_exhausted(1, 0, RetryAttempts::new(2)));
	assert!(is_exhausted(2, 0, RetryAttempts::new(2)), "attempts: 2 means the second failure is terminal");
	assert!(
		is_exhausted(3, 0, RetryAttempts::new(2)),
		"a budget overshoot must stay exhausted, never wrap to alive"
	);
}

#[test]
fn test_budget_base_grants_a_fresh_budget_without_resetting_the_attempt_counter() {
	assert_eq!(attempts_in_life(7, 5), 2);
	assert!(is_exhausted(7, 0, RetryAttempts::new(5)), "without a replay the same attempt number is long spent");
	assert!(
		!is_exhausted(7, 5, RetryAttempts::new(5)),
		"after replay at attempt 5 the item has a full budget again"
	);
	assert!(is_exhausted(10, 5, RetryAttempts::new(5)), "the fresh budget still ends after five more attempts");
}

#[test]
fn test_attempts_in_life_never_underflows_below_a_replay_point() {
	assert_eq!(attempts_in_life(3, 9), 0);
	assert!(!is_exhausted(3, 9, RetryAttempts::new(1)));
}

#[test]
fn test_on_failure_retries_inside_budget_and_buries_at_the_limit() {
	let policy = retry_policy(2, Duration::from_seconds_const(10));
	let now = DateTime::from_nanos(1_000_000_000);

	assert_eq!(
		on_failure(&policy, &leased(1, 0), now),
		QueueFailure::Retry {
			backoff_until: DateTime::from_nanos(11_000_000_000),
		},
		"the first failure waits exactly one base interval"
	);
	assert_eq!(on_failure(&policy, &leased(2, 0), now), QueueFailure::Dead);
}

#[test]
fn test_on_failure_of_a_replayed_item_retries_from_the_start_of_the_delay_curve() {
	let policy = retry_policy(5, Duration::from_seconds_const(10));
	let now = DateTime::from_nanos(0);

	assert_eq!(
		on_failure(&policy, &leased(21, 20), now),
		QueueFailure::Retry {
			backoff_until: DateTime::from_nanos(10_000_000_000),
		}
	);
}
