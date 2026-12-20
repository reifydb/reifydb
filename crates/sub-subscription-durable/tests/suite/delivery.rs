// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicUsize, Ordering},
};

use reifydb_sub_subscription_durable::consumer::request::Acknowledgement;
use reifydb_testing::prelude::*;
use reifydb_value::value::duration::Duration;

use crate::support::{FEED, LONG_LEASE, TIMEOUT, harness, harness_with};

#[test]
fn an_accepted_batch_is_followed_by_the_next_batch() {
	// The settle of a batch is what releases the next one; a loop that only wakes on the lease timer would
	// stall a fast consumer for the whole lease.
	let h = harness();
	h.insert(&[1, 2, 3, 4]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 2, LONG_LEASE);

	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(first.ids, [1, 2]);
	assert_eq!(first.attempts, [1, 1]);
	assert_eq!(
		first.columns,
		["token", "item", "attempt", "deadline", "id", "change", "source_rownum"],
		"the internal row number column must not reach the consumer"
	);

	let stale = h.accept(connection, consumer, &first.tokens);
	assert!(stale.is_empty(), "both leases are live: {stale:?}");

	let second = delivery.await_batches(&h.db, 2, TIMEOUT).remove(1);
	assert_eq!(second.ids, [3, 4]);
	assert_eq!(h.await_counters("feed", |counters| counters.done == 2).in_flight, 2);
}

#[test]
fn no_second_batch_while_the_first_is_unsettled() {
	// One batch in flight at a time is the back pressure contract: a slow consumer must not be flooded.
	let h = harness();
	h.insert(&[1, 2, 3, 4]);
	let (_, delivery) = h.consume(h.connection(), FEED, 2, LONG_LEASE);

	delivery.await_batches(&h.db, 1, TIMEOUT);
	h.db.idle_for_advancing(Duration::from_seconds_const(1));

	assert_eq!(delivery.batches().len(), 1, "the second batch must wait for the first to settle");
	assert_eq!(h.counters("feed").in_flight, 2, "only the delivered batch may be leased");
}

#[test]
fn a_released_item_is_delivered_again() {
	// Release means "try again": the same item must come back under a new attempt.
	let h = harness();
	h.insert(&[1]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	let stale = h
		.acknowledge(
			connection,
			consumer,
			Acknowledgement {
				release: first.tokens.clone(),
				..Acknowledgement::default()
			},
		)
		.unwrap();
	assert!(stale.is_empty(), "{stale:?}");

	let second = delivery.await_batches(&h.db, 2, TIMEOUT).remove(1);
	assert_eq!(second.items, first.items);
	assert_eq!(second.attempts, [2]);
	assert_eq!(h.counters("feed").done, 0, "a released item is not done");
}

#[test]
fn a_rejected_item_is_dead() {
	// Reject means "never again": the item must leave the delivery path and show up as dead.
	let h = harness();
	h.insert(&[1]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	let stale = h
		.acknowledge(
			connection,
			consumer,
			Acknowledgement {
				reject: first.tokens.clone(),
				..Acknowledgement::default()
			},
		)
		.unwrap();
	assert!(stale.is_empty(), "{stale:?}");

	let counters = h.await_counters("feed", |counters| counters.dead == 1);
	assert_eq!((counters.done, counters.in_flight, counters.depth), (0, 0, 0));
	h.db.idle_for_advancing(Duration::from_milliseconds_const(500));
	assert_eq!(delivery.batches().len(), 1, "a dead item must not be delivered again");
}

#[test]
fn an_item_due_later_is_delivered_at_its_due_time() {
	// The end of a retry backoff wakes nobody, so the parked loop has to time its own wake by the next due
	// time; with the idle cap alone the item would sit for a minute.
	let h = harness_with(Duration::from_milliseconds_const(50), "300ms");
	h.insert(&[1]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	h.acknowledge(
		connection,
		consumer,
		Acknowledgement {
			release: first.tokens.clone(),
			..Acknowledgement::default()
		},
	)
	.unwrap();

	let second = delivery.await_batches(&h.db, 2, Duration::from_seconds_const(5)).remove(1);
	assert_eq!(second.attempts, [2]);
}

#[test]
fn a_blocked_key_does_not_spin_the_loop() {
	// An item whose key is busy stays due in the past while nothing is claimable. A loop that sleeps
	// "due minus now" would then sleep zero and burn a core until the other lease ends. While a lease is out
	// the loop re-checks at the lease timeout interval, so that interval is kept at its 5 s default here.
	let h = harness_with(Duration::from_seconds_const(5), "100ms");
	h.insert(&[1]);
	h.db.command("update app::t { id: id } filter { id == 1 }");
	h.db.await_all_flows_advancing(TIMEOUT);
	assert_eq!(h.await_counters("feed", |counters| counters.depth == 2).depth, 2);

	let (_, holder) = h.consume(h.connection(), FEED, 1, LONG_LEASE);
	holder.await_batches(&h.db, 1, TIMEOUT);
	let (_, blocked) = h.consume(h.connection(), FEED, 1, LONG_LEASE);
	assert_eq!(holder.await_closed(&h.db, TIMEOUT).code, "DSUBS_006");
	h.db.idle_for_advancing(Duration::from_milliseconds_const(300));

	let commands = Arc::new(AtomicUsize::new(0));
	let counted = commands.clone();
	h.db.engine().add_interceptor_factory(Arc::new(move |_| {
		counted.fetch_add(1, Ordering::SeqCst);
	}));
	h.db.idle_for_advancing(Duration::from_milliseconds_const(500));

	let begun = commands.load(Ordering::SeqCst);
	assert!(begun <= 2, "a parked loop must not keep claiming, saw {begun} command transactions in 500 ms");
	assert!(blocked.batches().is_empty(), "the second change of the row must wait for the first");
}
