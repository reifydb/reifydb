// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb::{ConfigKey, SqliteConfig, WithSubsystem, testing::db::TestDb};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_test_harness::engine::AsEngine;
use reifydb_value::value::{Value, duration::Duration};
use tokio::runtime::Builder;

use crate::support::{FEED, Harness, TIMEOUT, feed_ddl};

const LEASE: Duration = Duration::from_seconds_const(3);

fn boot(config: SqliteConfig) -> Harness {
	// Both boots must use the same file, otherwise the second one starts empty and proves nothing.
	let db = TestDb::builder().running_clock().lifecycle_auto().sqlite(config, |builder| {
		builder.with_config(
			ConfigKey::QueueLeaseTimeoutInterval,
			Value::Duration(Duration::from_milliseconds_const(50)),
		)
		.with_flow(|flow| flow)
	});
	let consumers = db
		.engine()
		.ioc()
		.resolve::<DurableSubscriptionConsumers>()
		.expect("the durable subscription subsystem registers its consumers");
	let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("test runtime");

	Harness {
		consumers,
		runtime,
		db,
	}
}

#[test]
fn a_restart_delivers_every_record_that_was_not_accepted_and_no_accepted_one() {
	// A leased or waiting record lost in a restart is lost for good, and an accepted one must never come back.
	let (config, _guard) = SqliteConfig::test();

	let leased = {
		let mut h = boot(config.clone());
		h.db.admin("create namespace app");
		h.db.admin("create table app::t { id: int32 } with { time: processing }");
		h.db.admin(&feed_ddl("feed", "100ms"));
		h.insert(&[1, 2, 3, 4]);

		let connection = h.connection();
		let (consumer, delivery) = h.consume(connection, FEED, 3, LEASE);
		let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
		assert_eq!(first.ids, [1, 2, 3], "row 4 must still wait in the queue at the restart");

		let stale = h.accept(connection, consumer, &first.tokens[..1]);
		assert!(stale.is_empty(), "{stale:?}");
		let counters = h.await_counters("feed", |counters| counters.done == 1);
		assert_eq!(counters.in_flight, 2, "rows 2 and 3 must be leased at the restart");

		h.db.stop();
		assert_eq!(delivery.batches().len(), 1, "a second batch before the restart would change the attempts");
		first
	};

	let mut h = boot(config);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 3, LEASE);

	let mut delivered = BTreeMap::new();
	let mut batches = 0;
	while delivered.len() < 3 {
		batches += 1;
		let batch = delivery.await_batches(&h.db, batches, TIMEOUT).remove(batches - 1);
		for (index, id) in batch.ids.iter().enumerate() {
			let again = delivered.insert(*id, (batch.items[index], batch.attempts[index]));
			assert_eq!(again, None, "row {id} must be delivered once, it is accepted right away");
		}
		let stale = h.accept(connection, consumer, &batch.tokens);
		assert!(stale.is_empty(), "{stale:?}");
	}

	assert_eq!(delivered.keys().copied().collect::<Vec<_>>(), [2, 3, 4], "row 1 was accepted before the restart");
	assert_eq!(delivered[&2], (leased.items[1], 2), "the same item must return as its second attempt");
	assert_eq!(delivered[&3], (leased.items[2], 2), "the same item must return as its second attempt");
	assert_eq!(delivered[&4].1, 1, "row 4 was never handed out before the restart");

	let counters = h.await_counters("feed", |counters| counters.done == 4);
	assert_eq!((counters.depth, counters.in_flight, counters.dead), (0, 0, 0), "nothing may be left over");
	h.db.stop();
}
