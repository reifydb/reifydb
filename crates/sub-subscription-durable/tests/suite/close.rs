// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, atomic::Ordering};

use reifydb_engine_api::queue::lookup::find_queue_id;
use reifydb_model::interface::catalog::id::object::NamespaceId;
use reifydb_runtime::sync::waiter::WaiterHandle;
use reifydb_subscription::delivery::DurableConsumerId;
use reifydb_testing::prelude::*;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{duration::Duration, identity::IdentityId};

use crate::support::{FEED, FakeDelivery, LONG_LEASE, TIMEOUT, await_task_end, feed_ddl, harness, options};

#[test]
fn cancel_stops_the_consumer_without_acking() {
	// Cancel is the consumer walking away. What it holds must come back through the lease, exactly as after a
	// disconnect; an ack here would lose the batch.
	let h = harness();
	h.insert(&[1, 2]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, LONG_LEASE);
	delivery.await_batches(&h.db, 1, TIMEOUT);

	h.consumers.cancel(connection, &[DurableConsumerId(99), consumer]);

	assert_eq!(h.live_consumers(), 0, "a cancelled consumer must leave the registry at once");
	await_task_end(&h.db, &delivery);
	h.db.idle_for_advancing(Duration::from_milliseconds_const(500));
	assert_eq!(delivery.batches().len(), 1, "no records after cancel");
	assert!(delivery.closes().is_empty(), "the cancel reply is the confirmation; no close push");
	let counters = h.counters("feed");
	assert_eq!((counters.in_flight, counters.done), (1, 0), "the batch stays leased until its lease ends");

	h.consumers.cancel(connection, &[consumer]);
}

#[test]
fn a_dropped_subscription_closes_its_consumer() {
	// The drop wakes the parked loop. Without that the consumer would learn of the drop only at the idle cap.
	let h = harness();
	let (_, delivery) = h.consume(h.connection(), FEED, 1, LONG_LEASE);
	h.db.idle_for_advancing(Duration::from_milliseconds_const(200));

	h.db.admin("drop durable subscription app::feed");

	let reason = delivery.await_closed(&h.db, Duration::from_seconds_const(3));
	assert_eq!(reason.code, "DSUBS_005");
	assert_eq!(reason.message, "durable subscription `app::feed` was dropped");
	assert_eq!(h.live_consumers(), 0);
	await_task_end(&h.db, &delivery);
}

#[test]
fn a_drop_mid_batch_closes_after_the_batch() {
	// The consumer may ack a batch whose subscription is gone. That is not its fault: the ack answers with
	// every token stale, and the close follows.
	let h = harness();
	h.insert(&[1]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 1, LONG_LEASE);
	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);

	h.db.admin("drop durable subscription app::feed");
	let stale = h.accept(connection, consumer, &first.tokens);

	assert_eq!(stale, first.tokens, "nothing was applied, so every token is stale");
	assert_eq!(delivery.await_closed(&h.db, TIMEOUT).code, "DSUBS_005");
}

#[test]
fn a_new_consume_takes_over() {
	// One live consumer per subscription: two would each get half of an ordered stream.
	let h = harness();
	let first_connection = h.connection();
	let (_, first) = h.consume(first_connection, FEED, 1, LONG_LEASE);

	let second = Arc::new(FakeDelivery::default());
	h.try_consume(h.connection(), IdentityId::root(), FEED, "w2", options(1, LONG_LEASE), second.clone()).unwrap();

	let reason = first.await_closed(&h.db, TIMEOUT);
	assert_eq!(reason.code, "DSUBS_006");
	assert_eq!(
		reason.message,
		"consumer `d-1` of durable subscription `app::feed` was taken over by a newer consumer"
	);
	await_task_end(&h.db, &first);

	h.insert(&[1]);
	second.await_batches(&h.db, 1, TIMEOUT);
	assert!(first.batches().is_empty(), "the taken over consumer must get no records");

	let stats = h.consumers.consumer_stats();
	assert_eq!(stats.len(), 1);
	assert_eq!(stats[0].worker, "w2");
}

#[test]
fn a_closing_consumer_passes_its_wake_on() {
	// Without the hand-over the next consumer must sleep until its idle cap although a record is ready.
	let h = harness();
	let queue_name = format!("system::subscription::queue::ds_{}", h.subscription_id("feed"));
	let queue =
		find_queue_id(h.db.engine(), IdentityId::root(), &queue_name).expect("the subscription has a queue");
	let registry = h.db.engine().queue_wake();
	let connection = h.connection();
	let (consumer, _) = h.consume(connection, FEED, 1, LONG_LEASE);
	h.db.poll_until(|| (registry.parked(queue) == 1).then_some(()), TIMEOUT).expect("the idle consumer must park");
	let next = Arc::new(WaiterHandle::new());
	registry.register(queue, next.clone());

	h.consumers.cancel(connection, &[consumer]);
	registry.nudge(queue, 1);

	h.db.poll_until(|| next.wait_timeout(Duration::zero()).then_some(()), TIMEOUT)
		.expect("the wake of a closing consumer must reach the next one");
}

#[test]
fn a_poisoned_flow_closes_after_the_queue_is_drained() {
	// A failed flow feeds nothing new, but what it already queued is good data. The consumer gets all of it
	// first and only then the close, so the close means "there is nothing more".
	let h = harness();
	h.insert(&[1, 2]);
	let engine = h.db.engine();
	let catalog = engine.catalog();
	let name = format!("ds_{}", h.subscription_id("feed"));
	let mut admin = engine.begin_admin(IdentityId::root()).unwrap();
	let flow = catalog
		.find_flow_by_name(&mut Transaction::Admin(&mut admin), NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE, &name)
		.unwrap()
		.expect("the subscription has a flow");
	catalog.poison_flow(&mut admin, flow.id, "operator blew up".to_string()).unwrap();
	admin.commit().unwrap();

	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 2, LONG_LEASE);
	let batch = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(batch.ids, [1, 2], "queued items are delivered although the flow is poisoned");
	assert!(delivery.closes().is_empty(), "no close while items are queued");

	h.accept(connection, consumer, &batch.tokens);

	let reason = delivery.await_closed(&h.db, TIMEOUT);
	assert_eq!(reason.code, "DSUBS_010");
	assert!(reason.message.contains("operator blew up"), "{}", reason.message);
	assert_eq!(h.counters("feed").done, 2);
}

#[test]
fn an_encode_failure_closes_the_consumer() {
	// Records that cannot be put on the wire must not vanish: the consumer is told, and the loop stops
	// instead of leasing batch after batch that nobody receives.
	let h = harness();
	let delivery = Arc::new(FakeDelivery::default());
	delivery.fail_encode.store(true, Ordering::SeqCst);
	h.try_consume(h.connection(), IdentityId::root(), FEED, "w1", options(1, LONG_LEASE), delivery.clone())
		.unwrap();

	h.insert(&[1, 2]);

	let reason = delivery.await_closed(&h.db, TIMEOUT);
	assert_eq!(reason.code, "DSUBS_011");
	assert!(reason.message.contains("the fake cannot encode"), "{}", reason.message);
	await_task_end(&h.db, &delivery);
	assert_eq!(delivery.closes().len(), 1);
	assert_eq!(h.counters("feed").in_flight, 1, "only the batch that failed to encode was leased");
	assert_eq!(h.live_consumers(), 0);
}

#[test]
fn a_disconnected_delivery_ends_the_consumer_silently() {
	// A push into a closed socket is the first sign of a disconnect the loop can see; it must stop there.
	let h = harness();
	let delivery = Arc::new(FakeDelivery::default());
	delivery.disconnected.store(true, Ordering::SeqCst);
	h.try_consume(h.connection(), IdentityId::root(), FEED, "w1", options(1, LONG_LEASE), delivery.clone())
		.unwrap();

	h.insert(&[1, 2]);

	await_task_end(&h.db, &delivery);
	assert!(delivery.closes().is_empty());
	assert_eq!(h.live_consumers(), 0);
	assert_eq!(h.counters("feed").in_flight, 1);
}

#[test]
fn shutdown_ends_every_consumer_silently() {
	// At shutdown the sockets are going away anyway; a loop left running would keep claiming into nothing.
	let h = harness();
	h.db.admin(&feed_ddl("other", "100ms"));
	let (_, first) = h.consume(h.connection(), FEED, 1, LONG_LEASE);
	let (_, second) = h.consume(h.connection(), "app::other", 1, LONG_LEASE);
	assert_eq!(h.live_consumers(), 2);

	h.consumers.close_all();

	assert_eq!(h.live_consumers(), 0);
	await_task_end(&h.db, &first);
	await_task_end(&h.db, &second);
	assert!(first.closes().is_empty() && second.closes().is_empty(), "shutdown pushes no close");

	h.insert(&[1]);
	h.db.idle_for_advancing(Duration::from_milliseconds_const(300));
	assert!(first.batches().is_empty() && second.batches().is_empty());
}
