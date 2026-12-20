// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sub_subscription_durable::consumer::request::Acknowledgement;
use reifydb_testing::prelude::*;
use reifydb_value::value::duration::Duration;

use crate::support::{FEED, SHORT_LEASE, TIMEOUT, harness};

#[test]
fn a_disconnect_returns_the_items_after_the_lease() {
	// A consumer that vanishes has processed nothing for sure; its batch must come back, never be acked.
	let h = harness();
	h.insert(&[1, 2]);
	let connection = h.connection();
	let (_, delivery) = h.consume(connection, FEED, 2, SHORT_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	h.consumers.close_connection(connection);
	assert_eq!(h.live_consumers(), 0);

	let (_, again) = h.consume(h.connection(), FEED, 2, SHORT_LEASE);
	let redelivered = again.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(redelivered.items, first.items);
	assert_eq!(redelivered.attempts, [2, 2]);
	assert!(delivery.closes().is_empty(), "a disconnected consumer gets no close push");
	assert_eq!(h.counters("feed").done, 0);
}

#[test]
fn an_extended_item_is_not_redelivered() {
	// An extend that only answers but does not move the lease would let the reaper hand the item out again
	// while the consumer still works on it.
	let h = harness();
	h.insert(&[1]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, SHORT_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	let stale = h.extend(connection, consumer, &first.tokens, Duration::from_seconds_const(5)).unwrap();
	assert!(stale.is_empty(), "{stale:?}");

	h.db.idle_for_advancing(Duration::from_milliseconds_const(1500));
	assert_eq!(delivery.batches().len(), 1, "the extended lease must hold past the original 300 ms");

	let stale = h.accept(connection, consumer, &first.tokens);
	assert!(stale.is_empty(), "the lease is still live after the extend: {stale:?}");
	assert_eq!(h.await_counters("feed", |counters| counters.done == 1).in_flight, 0);
}

#[test]
fn the_lease_timer_follows_an_extend() {
	// The loop waits on its own copy of the deadline. If an extend does not move that copy, the loop claims
	// the next batch at the old deadline and the consumer holds two batches.
	let h = harness();
	h.insert(&[1, 2]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, SHORT_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(first.ids, [1]);

	h.extend(connection, consumer, &first.tokens, Duration::from_seconds_const(3)).unwrap();
	h.db.idle_for_advancing(Duration::from_milliseconds_const(1200));
	assert_eq!(delivery.batches().len(), 1, "row 2 must wait while the extended lease of row 1 is unsettled");

	h.accept(connection, consumer, &first.tokens);
	let second = delivery.await_batches(&h.db, 2, TIMEOUT).remove(1);
	assert_eq!(second.ids, [2]);
}

#[test]
fn a_late_ack_for_the_previous_batch_is_answered_not_refused() {
	// A slow consumer acks after its lease ended and the next batch is out. That is late, not malformed:
	// the answer is a reply (settled or stale), never the hard token error.
	let h = harness();
	h.insert(&[1, 2]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, SHORT_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	let second = delivery.await_batches(&h.db, 2, TIMEOUT).remove(1);
	assert_ne!(second.tokens, first.tokens, "the next batch is out before the late ack");

	let stale = h
		.acknowledge(
			connection,
			consumer,
			Acknowledgement {
				accept: first.tokens.clone(),
				..Acknowledgement::default()
			},
		)
		.unwrap_or_else(|refusal| panic!("a late ack must be answered: {} {}", refusal.code, refusal.message));
	assert!(stale.iter().all(|token| first.tokens.contains(token)), "{stale:?}");
}
