// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{ConfigKey, Migration, SqliteConfig};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_testing::{
	db::{TestDb, builder::TestDbBuilder},
	prelude::*,
};
use reifydb_value::value::{Value, duration::Duration};
use tokio::runtime::Builder;

use crate::support::{FEED, Harness, LONG_LEASE, TIMEOUT, feed_ddl};

const QUIET: Duration = Duration::from_milliseconds_const(500);

const SEAL_ORDER_FEED: &str = "create durable subscription app::bad { k: int32, v: int32 } with { queue: { retry: { \
                               attempts: 3, backoff: 100ms } } } as { from app::src inner lookup { from app::d1 } as x \
                               using (k, x.k) with { emit: false, forget: { left: 20s } } inner lookup { from app::d2 } \
                               as y using (k, y.k) with { emit: false, forget: { left: 10s } } map { k: k, v: v } }";

fn base() -> TestDbBuilder {
	// The lease timeout interval is read once at boot, so it has to be set before the database is built.
	TestDb::builder().running_clock().lifecycle_auto().with_config(
		ConfigKey::QueueLeaseTimeoutInterval,
		Value::Duration(Duration::from_milliseconds_const(50)),
	)
}

fn online() -> TestDbBuilder {
	base().with_flow(|flow| flow)
}

fn harness_of(db: TestDb) -> Harness {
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

fn schema() -> Migration {
	Migration::new(
		"001_schema",
		vec!["create namespace app", "create table app::t { id: int32 } with { time: processing }"],
	)
}

fn seal_order_schema() -> Migration {
	// The lookups need partitioned event time tables, otherwise the subscription is refused before the registration
	// check.
	Migration::new(
		"001_schema",
		vec![
			"create namespace app",
			"create table app::src { k: int32, v: int32, ts: datetime } with { time: event(ts) }",
			"create table app::d1 { k: int32, a: int32, ts: datetime } with { partition: { by: { k } }, time: \
			 event(ts) }",
			"create table app::d2 { k: int32, b: int32, ts: datetime } with { partition: { by: { k } }, time: \
			 event(ts) }",
		],
	)
}

fn feed(statements: Vec<String>) -> Migration {
	let mut body = vec![feed_ddl("feed", "100ms")];
	body.extend(statements);
	Migration::new("002_feed", body)
}

fn stop_offline(db: &mut TestDb) {
	// A stop right after a write must not race that write's own release into the commit queue.
	let head = db.engine().current_version().expect("the current version after the last write");
	db.poll_until(|| (db.engine().commit_released() >= head).then_some(()), TIMEOUT)
		.expect("the last write was never released before the stop");
	db.stop();
}

fn create_feed_then_write_offline(config: &SqliteConfig) {
	{
		let mut db = online().sqlite(config.clone());
		db.admin("create namespace app");
		db.admin("create table app::t { id: int32 } with { time: processing }");
		db.admin(&feed_ddl("feed", "100ms"));
		db.await_all_flows_advancing(TIMEOUT);
		db.stop();
	}
	{
		let mut db = base().without_flow().sqlite(config.clone());
		db.command("insert app::t [{ id: 1 }, { id: 2 }]");
		stop_offline(&mut db);
	}
}

#[test]
fn a_subscription_created_by_a_migration_delivers_the_rows_of_that_migration() {
	// A subscription flow created before the boot finished must still be picked up, or its consumers wait for ever.
	let h = harness_of(
		online().with_migrations(vec![
			schema(),
			feed(vec!["insert app::t [{ id: 1 }, { id: 2 }]".to_string()]),
		])
		.memory(),
	);

	let connection = h.connection();
	let (_, delivery) = h.consume(connection, FEED, 5, LONG_LEASE);

	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(first.ids, [1, 2], "both rows the migration inserted must be delivered, in commit order");
	assert_eq!(first.attempts, [1, 1], "a row delivered for the first time must be on its first attempt");
}

#[test]
fn a_migration_whose_subscription_the_registration_check_refuses_fails_the_boot_and_leaves_no_queue() {
	// The queue of a subscription is created before its flow is checked; a refusal that leaks it is never drained.
	let (config, _guard) = SqliteConfig::test();
	let queues_of_a_schema_only_database =
		online().with_migrations(vec![seal_order_schema()]).memory().row_count("from system::queues");

	let built = online()
		.with_migrations(vec![seal_order_schema(), Migration::new("002_bad_feed", vec![SEAL_ORDER_FEED])])
		.try_sqlite(config.clone());
	let Err(err) = built else {
		panic!("a lower lookup sealing after 10s below one sealing after 20s must fail the migration");
	};
	let refusal = format!("{:?}", err.diagnostic());
	assert!(refusal.contains("FLOW_099"), "the boot error must carry the seal order refusal: {refusal}");

	// A refused migration stays registered and is retried by every boot that lists any migration at all.
	let db = online().sqlite(config);
	assert_eq!(
		db.row_count("from system::subscription::durable"),
		0,
		"a refused migration must not leave its subscription in the catalog"
	);
	assert_eq!(
		db.row_count("from system::queues"),
		queues_of_a_schema_only_database,
		"a refused migration must not leave the queue of its subscription behind"
	);
	assert_eq!(db.row_count("from system::flows"), 0, "a refused migration must not leave a flow behind");
}

#[test]
fn a_second_boot_with_the_same_migrations_continues_the_subscription_where_it_stopped() {
	// A boot that creates the subscription again resets its queue, so accepted rows come back or new ones are lost.
	let (config, _guard) = SqliteConfig::test();
	let migrations = || vec![schema(), feed(Vec::new())];

	{
		let mut h = harness_of(online().with_migrations(migrations()).sqlite(config.clone()));
		h.insert(&[1, 2, 3]);
		let connection = h.connection();
		let (consumer, delivery) = h.consume(connection, FEED, 5, LONG_LEASE);
		let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
		assert_eq!(first.ids, [1, 2, 3], "the first life must deliver its three rows");
		let stale = h.accept(connection, consumer, &first.tokens);
		assert!(stale.is_empty(), "{stale:?}");
		h.await_counters("feed", |counters| counters.done == 3);
		h.db.stop();
	}

	let h = harness_of(online().with_migrations(migrations()).sqlite(config));
	assert_eq!(
		h.db.row_count("from system::subscription::durable"),
		1,
		"the second boot must not create the subscription again"
	);
	h.insert(&[4]);
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 5, LONG_LEASE);

	let next = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(next.ids, [4], "only the row of the second life may be delivered, the rest were accepted");
	let stale = h.accept(connection, consumer, &next.tokens);
	assert!(stale.is_empty(), "{stale:?}");

	let counters = h.await_counters("feed", |counters| counters.done == 4);
	assert_eq!((counters.depth, counters.in_flight, counters.dead), (0, 0, 0), "nothing may be left over");
}

#[test]
fn a_subscription_delivers_on_a_database_that_never_asked_for_flow() {
	// Flow is on unless it is turned off; a builder that needs the call again stores subscriptions nothing feeds.
	let h = harness_of(base().memory());
	h.db.admin("create namespace app");
	h.db.admin("create table app::t { id: int32 } with { time: processing }");
	h.db.admin(&feed_ddl("feed", "100ms"));
	h.insert(&[1, 2]);

	let connection = h.connection();
	let (_, delivery) = h.consume(connection, FEED, 5, LONG_LEASE);

	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(first.ids, [1, 2], "a subscription on a default database must deliver its rows");
}

#[test]
fn a_consumer_connects_while_flow_is_offline_and_is_handed_nothing() {
	// The durable subsystem runs without flow; a consume that errors or invents items would break the escape hatch.
	let (config, _guard) = SqliteConfig::test();
	create_feed_then_write_offline(&config);

	let mut h = harness_of(base().without_flow().sqlite(config));
	let connection = h.connection();
	let (_, delivery) = h.consume(connection, FEED, 5, LONG_LEASE);

	let handed_out = h.db.poll_until(|| delivery.batches().into_iter().next(), QUIET);
	assert_eq!(handed_out, None, "no flow ran, so no row may have reached the queue");
	assert_eq!(h.counters("feed").depth, 0, "the queue must be empty while flow is offline");
	stop_offline(&mut h.db);
}

#[test]
fn rows_written_while_flow_was_offline_are_delivered_once_in_commit_order_when_flow_is_back() {
	// An offline life whose writes never reach the queue, or reach it twice, breaks the at-least-once contract.
	let (config, _guard) = SqliteConfig::test();
	create_feed_then_write_offline(&config);

	let h = harness_of(online().sqlite(config));
	let connection = h.connection();
	let (consumer, delivery) = h.consume(connection, FEED, 5, LONG_LEASE);

	let first = delivery.await_batches(&h.db, 1, TIMEOUT).remove(0);
	assert_eq!(first.ids, [1, 2], "both offline rows must be delivered, in commit order");
	assert_eq!(first.attempts, [1, 1], "an offline row must arrive on its first attempt");
	let stale = h.accept(connection, consumer, &first.tokens);
	assert!(stale.is_empty(), "{stale:?}");

	let counters = h.await_counters("feed", |counters| counters.done == 2);
	assert_eq!((counters.depth, counters.in_flight, counters.dead), (0, 0, 0), "each offline row exactly once");
}
