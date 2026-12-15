// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::future::pending;

use reifydb_subscription::delivery::DurableConsumerId;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, queue::claim_count::ClaimCount},
};
use tokio::{
	runtime::Builder,
	spawn,
	time::{Duration as StdDuration, timeout},
};

use super::{
	connect::{Limits, resolve_options},
	joined,
	limit::DurableConsumers,
	request::{Acknowledgement, ConsumeOptions},
	run::{idle_cap, idle_wait},
	settle::{check_tokens, outcomes},
	state::Flight,
};

fn limits() -> Limits {
	Limits {
		batch_default: 100,
		batch_max: 10_000,
		lease_default: Duration::from_seconds_const(30),
		lease_max: Duration::from_hours_const(1),
	}
}

fn at(seconds: i64) -> DateTime {
	DateTime::from_epoch_secs(seconds).unwrap()
}

fn flight_of(tokens: &[(&str, i64)]) -> Flight {
	let mut flight = Flight::default();
	flight.begin(tokens.iter().map(|(token, deadline)| (token.to_string(), at(*deadline))));
	flight
}

#[test]
fn a_consumer_id_round_trips_through_its_wire_text() {
	for id in [DurableConsumerId(1), DurableConsumerId(42), DurableConsumerId(u64::MAX)] {
		assert_eq!(DurableConsumerId::parse(&id.format()), Some(id));
	}
	assert_eq!(DurableConsumerId(7).format(), "d-7");
}

#[test]
fn a_malformed_consumer_id_is_refused() {
	for raw in ["d-", "d-x", "7", "", "D-1", "d-1 ", "d--1", "d-+1", "e-1", "d-18446744073709551616"] {
		assert_eq!(DurableConsumerId::parse(raw), None, "`{raw}` must not parse");
	}
}

#[test]
fn a_request_without_options_gets_the_defaults() {
	let (batch, lease_ttl) = resolve_options(&ConsumeOptions::default(), &limits()).unwrap();

	assert_eq!(batch, ClaimCount::new(100));
	assert_eq!(lease_ttl, Duration::from_seconds_const(30));
}

#[test]
fn a_default_above_the_max_is_capped_by_the_max() {
	let limits = Limits {
		batch_default: 500,
		batch_max: 50,
		lease_default: Duration::from_hours_const(2),
		lease_max: Duration::from_seconds_const(90),
	};

	let (batch, lease_ttl) = resolve_options(&ConsumeOptions::default(), &limits).unwrap();

	assert_eq!(batch, ClaimCount::new(50));
	assert_eq!(lease_ttl, Duration::from_seconds_const(90));
}

#[test]
fn a_request_at_the_max_is_taken_as_asked() {
	let options = ConsumeOptions {
		batch: Some(ClaimCount::new(10_000)),
		lease_ttl: Some(Duration::from_hours_const(1)),
	};

	let (batch, lease_ttl) = resolve_options(&options, &limits()).unwrap();

	assert_eq!(batch, ClaimCount::new(10_000));
	assert_eq!(lease_ttl, Duration::from_hours_const(1));
}

#[test]
fn a_batch_over_the_max_is_refused_not_clamped() {
	let options = ConsumeOptions {
		batch: Some(ClaimCount::new(10_001)),
		lease_ttl: None,
	};

	let refusal = resolve_options(&options, &limits()).unwrap_err();

	assert_eq!(refusal.code, "DSUBS_009");
	assert_eq!(refusal.message, "batch 10001 is over the limit of 10000");
	assert_eq!(refusal.help.as_deref(), Some("lower batch or raise DURABLE_SUBSCRIPTION_BATCH_MAX"));
}

#[test]
fn a_lease_over_the_max_is_refused_not_clamped() {
	let options = ConsumeOptions {
		batch: None,
		lease_ttl: Some(Duration::from_hours_const(2)),
	};

	let refusal = resolve_options(&options, &limits()).unwrap_err();

	assert_eq!(refusal.code, "DSUBS_009");
	assert!(refusal.message.starts_with("lease_ttl "), "{}", refusal.message);
	assert_eq!(refusal.help.as_deref(), Some("lower the lease or raise DURABLE_SUBSCRIPTION_LEASE_MAX"));
}

#[test]
fn tokens_of_the_current_batch_pass_the_check() {
	let flight = flight_of(&[("a", 10), ("b", 10)]);
	let tokens = vec!["a".to_string(), "b".to_string()];

	assert!(check_tokens(&flight, DurableConsumerId(1), &tokens).is_ok());
}

#[test]
fn the_first_token_outside_the_batch_is_named() {
	let flight = flight_of(&[("a", 10)]);
	let tokens = vec!["a".to_string(), "x".to_string(), "y".to_string()];

	let refusal = check_tokens(&flight, DurableConsumerId(3), &tokens).unwrap_err();

	assert_eq!(refusal.code, "DSUBS_004");
	assert_eq!(refusal.message, "token `x` is not part of the in-flight batch of consumer `d-3`");
}

#[test]
fn unsettled_tokens_of_the_batch_before_stay_known_for_one_batch() {
	let mut flight = flight_of(&[("old", 10), ("acked", 10)]);
	flight.settle(&["acked".to_string()]);
	flight.begin([("new".to_string(), at(20))]);

	assert!(check_tokens(&flight, DurableConsumerId(1), &["old".to_string()]).is_ok());
	assert!(check_tokens(&flight, DurableConsumerId(1), &["acked".to_string()]).is_err());

	flight.begin([("newer".to_string(), at(30))]);

	assert!(check_tokens(&flight, DurableConsumerId(1), &["old".to_string()]).is_err());
	assert!(check_tokens(&flight, DurableConsumerId(1), &["new".to_string()]).is_ok());
}

#[test]
fn the_lease_end_is_the_latest_deadline_of_the_unsettled_tokens() {
	let mut flight = flight_of(&[("a", 10), ("b", 40), ("c", 25)]);
	assert_eq!(flight.lease_end(), Some(at(40)));

	flight.settle(&["b".to_string()]);
	assert_eq!(flight.lease_end(), Some(at(25)));

	flight.settle(&["a".to_string(), "c".to_string()]);
	assert_eq!(flight.lease_end(), None);
}

#[test]
fn an_extend_moves_the_lease_end() {
	let mut flight = flight_of(&[("a", 10), ("b", 20)]);

	flight.extend("a", at(90));

	assert_eq!(flight.lease_end(), Some(at(90)));
}

#[test]
fn an_extend_of_a_token_of_the_batch_before_does_not_hold_the_current_batch() {
	let mut flight = flight_of(&[("old", 10)]);
	flight.begin([("new".to_string(), at(20))]);

	flight.extend("old", at(900));

	assert_eq!(flight.lease_end(), Some(at(20)));
}

#[test]
fn outcomes_keep_the_order_accept_release_reject() {
	let ordered = outcomes(Acknowledgement {
		accept: vec!["a".to_string()],
		release: vec!["r".to_string()],
		reject: vec!["x".to_string()],
	});

	let tokens: Vec<&str> = ordered.iter().map(|(token, _)| token.as_str()).collect();
	assert_eq!(tokens, ["a", "r", "x"]);
}

#[test]
fn an_idle_consumer_waits_until_the_next_due_time() {
	let wait = idle_wait(Some(at(103)), at(100), Duration::from_seconds_const(60), Duration::from_seconds_const(5));

	assert_eq!(wait, Duration::from_seconds_const(3));
}

#[test]
fn a_due_time_past_the_idle_cap_waits_the_idle_cap() {
	let wait =
		idle_wait(Some(at(1_000)), at(100), Duration::from_seconds_const(60), Duration::from_seconds_const(5));

	assert_eq!(wait, Duration::from_seconds_const(60));
}

#[test]
fn a_due_time_not_after_now_polls_at_the_lease_timeout_interval_never_zero() {
	// A passed due time can come from a backoff that ended after the claim; the full cap would strand it.
	let cap = Duration::from_seconds_const(60);
	let poll = Duration::from_seconds_const(5);

	assert_eq!(idle_wait(Some(at(90)), at(100), cap, poll), poll);
	assert_eq!(idle_wait(Some(at(100)), at(100), cap, poll), poll);
	assert_eq!(idle_wait(None, at(100), cap, poll), cap);
	assert_eq!(
		idle_wait(Some(at(90)), at(100), Duration::from_seconds_const(2), poll),
		Duration::from_seconds_const(2)
	);
}

#[test]
fn one_connection_holds_sixteen_durable_consumers() {
	assert_eq!(DurableConsumers::MAX.consumers(), 16);
}

#[test]
fn an_idle_queue_waits_the_full_idle_cap() {
	let cap = idle_cap(Duration::from_seconds_const(60), 0, Duration::from_seconds_const(5));

	assert_eq!(cap, Duration::from_seconds_const(60));
}

#[test]
fn a_queue_with_leases_out_is_rechecked_at_the_lease_timeout_interval() {
	let cap = idle_cap(Duration::from_seconds_const(60), 3, Duration::from_seconds_const(5));

	assert_eq!(cap, Duration::from_seconds_const(5));
}

#[test]
fn the_lease_timeout_interval_never_raises_the_idle_cap() {
	let cap = idle_cap(Duration::from_seconds_const(2), 1, Duration::from_seconds_const(5));

	assert_eq!(cap, Duration::from_seconds_const(2));
}

#[test]
fn a_blocking_task_cancelled_by_runtime_shutdown_never_resolves_to_an_error() {
	let runtime = Builder::new_current_thread().enable_time().build().unwrap();

	let outcome = runtime.block_on(async {
		let handle = spawn(pending::<Result<(), ValueError>>());
		handle.abort();
		timeout(StdDuration::from_millis(50), joined("test", handle)).await
	});

	assert!(outcome.is_err(), "a cancelled join must stay pending, got {outcome:?}");
}
