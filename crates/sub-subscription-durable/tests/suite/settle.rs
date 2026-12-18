// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sub_subscription_durable::consumer::request::Acknowledgement;
use reifydb_subscription::delivery::DurableConsumerId;
use reifydb_value::value::duration::Duration;

use crate::support::{FEED, LONG_LEASE, TIMEOUT, harness};

fn foreign(token: &str) -> String {
	// Same queue and worker, another row: well formed, but never delivered to this consumer.
	let mut parts: Vec<&str> = token.split(':').collect();
	parts[3] = "999999";
	parts.join(":")
}

#[test]
fn a_token_outside_the_batch_rejects_the_whole_request() {
	// All or nothing: a request that is half applied would leave the client unable to tell what settled.
	let h = harness();
	h.insert(&[1]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	let good = first.tokens[0].clone();
	let mixed = vec![good.clone(), foreign(&good)];

	let refusal = h
		.acknowledge(
			connection,
			consumer,
			Acknowledgement {
				accept: mixed.clone(),
				..Acknowledgement::default()
			},
		)
		.unwrap_err();
	assert_eq!(refusal.code, "DSUBS_004", "{}", refusal.message);
	assert!(refusal.message.contains(&foreign(&good)), "the refusal names the token: {}", refusal.message);
	let counters = h.counters("feed");
	assert_eq!((counters.in_flight, counters.done), (1, 0), "the good token must not have been settled");

	let refusal = h.extend(connection, consumer, &mixed, Duration::from_seconds_const(120)).unwrap_err();
	assert_eq!(refusal.code, "DSUBS_004", "{}", refusal.message);

	assert!(h.accept(connection, consumer, &[good]).is_empty(), "the lease is untouched and still settles");
	assert_eq!(h.await_counters("feed", |counters| counters.done == 1).in_flight, 0);
}

#[test]
fn an_unknown_consumer_gets_every_token_stale() {
	// A consumer that was cancelled or taken over may still have requests on the wire. They are answered
	// with "nothing applied", not with an error the client would have to special-case.
	let h = harness();
	let connection = h.connection();
	let tokens = |names: &[&str]| -> Vec<String> { names.iter().map(|name| name.to_string()).collect() };

	let stale = h
		.acknowledge(
			connection,
			DurableConsumerId(99),
			Acknowledgement {
				accept: tokens(&["a"]),
				release: tokens(&["b"]),
				reject: tokens(&["c"]),
			},
		)
		.unwrap();
	assert_eq!(stale, tokens(&["a", "b", "c"]));

	let stale = h
		.extend(connection, DurableConsumerId(99), &tokens(&["x", "y"]), Duration::from_seconds_const(5))
		.unwrap();
	assert_eq!(stale, tokens(&["x", "y"]));
}

#[test]
fn a_consumer_of_another_connection_is_unknown() {
	// Consumer ids count per connection; `d-1` of one socket must never settle the batch of another.
	let h = harness();
	h.insert(&[1]);
	let owner = h.connection();
	let (consumer, delivery) = h.consume(owner, FEED, 1, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	let stale = h.accept(h.connection(), consumer, &first.tokens);

	assert_eq!(stale, first.tokens);
	assert_eq!(h.counters("feed").in_flight, 1, "the foreign connection must not settle the lease");
}

#[test]
fn a_token_sent_twice_in_one_request_settles_once() {
	// A doubled token must not run the settle twice; the second mention is answered as stale.
	let h = harness();
	h.insert(&[1]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	let token = first.tokens[0].clone();

	let stale = h
		.acknowledge(
			connection,
			consumer,
			Acknowledgement {
				accept: vec![token.clone(), token.clone()],
				release: vec![],
				reject: vec![token.clone()],
			},
		)
		.unwrap();

	assert_eq!(stale, vec![token.clone(), token]);
	let counters = h.await_counters("feed", |counters| counters.done == 1);
	assert_eq!((counters.in_flight, counters.dead), (0, 0));
}

#[test]
fn a_repeated_accept_is_not_stale() {
	// A client that retries an ack after a lost reply must not be told its first ack failed.
	let h = harness();
	h.insert(&[1, 2]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 2, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	assert!(h.accept(connection, consumer, &first.tokens[..1]).is_empty());
	h.await_counters("feed", |counters| counters.done == 1);

	assert!(h.accept(connection, consumer, &first.tokens[..1]).is_empty(), "the same ack again is a repeat");
	assert_eq!(h.counters("feed").done, 1);
}
