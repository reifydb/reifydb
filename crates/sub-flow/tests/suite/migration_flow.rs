// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{Migration, SqliteConfig};
use reifydb_testing::{
	db::{TestDb, builder::TestDbBuilder},
	prelude::*,
};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(10);

const SEAL_ORDER_VIEW: &str = "CREATE DEFERRED VIEW app::bad { k: int32, v: int32 } AS { FROM app::src INNER LOOKUP { FROM \
                               app::d1 } AS x USING (k, x.k) WITH { emit: false, forget: { left: 20s } } INNER LOOKUP { \
                               FROM app::d2 } AS y USING (k, y.k) WITH { emit: false, forget: { left: 10s } } MAP { k: k, \
                               v: v } }";

fn with_migrations(migrations: Vec<Migration>) -> TestDbBuilder {
	// Flow is asked for by name so these tests fail on the boot order alone, never on the builder default.
	TestDb::builder().running_clock().with_flow(|f| f).with_migrations(migrations)
}

fn without_migrations() -> TestDbBuilder {
	// A refused migration stays registered and is retried by every boot that lists any migration at all.
	TestDb::builder().running_clock().with_flow(|f| f)
}

fn schema() -> Migration {
	Migration::new("001_schema", vec!["CREATE NAMESPACE app", "CREATE TABLE app::t { id: int32 }"])
}

fn seal_order_schema() -> Migration {
	// The lookups need partitioned event time tables, otherwise the view is refused before the registration check.
	Migration::new(
		"001_schema",
		vec![
			"CREATE NAMESPACE app",
			"CREATE TABLE app::src { k: int32, v: int32, ts: datetime } WITH { time: event(ts) }",
			"CREATE TABLE app::d1 { k: int32, a: int32, ts: datetime } WITH { partition: { by: { k } }, time: \
			 event(ts) }",
			"CREATE TABLE app::d2 { k: int32, b: int32, ts: datetime } WITH { partition: { by: { k } }, time: \
			 event(ts) }",
		],
	)
}

fn views_named(db: &TestDb, name: &str) -> usize {
	db.row_count(&format!("FROM system::views FILTER {{ name == '{name}' }}"))
}

#[test]
fn a_view_created_by_a_migration_holds_the_rows_of_that_migration_and_of_later_writes() {
	// The flow subsystem is live before migrations run, so a view it never picks up would stay empty for good.
	let db = with_migrations(vec![
		schema(),
		Migration::new(
			"002_view",
			vec![
				"CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }",
				"INSERT app::t [{ id: 1 }, { id: 2 }]",
			],
		),
	])
	.memory();

	assert_eq!(
		db.await_exact_row_count("FROM app::v", 2, TIMEOUT),
		2,
		"the view must hold both rows its own migration inserted"
	);

	db.command("INSERT app::t [{ id: 3 }]");
	assert_eq!(
		db.await_exact_row_count("FROM app::v", 3, TIMEOUT),
		3,
		"the view must keep following its source after the boot"
	);
}

#[test]
fn a_migration_whose_flow_the_registration_check_refuses_fails_the_boot_and_stores_nothing() {
	// Only the registration check sees the seal order, so a migration that runs before it stores a broken flow.
	let (config, _guard) = SqliteConfig::test();

	let built = with_migrations(vec![seal_order_schema(), Migration::new("002_bad_view", vec![SEAL_ORDER_VIEW])])
		.try_sqlite(config.clone());
	let Err(err) = built else {
		panic!("a lower lookup sealing after 10s below one sealing after 20s must fail the migration");
	};
	let refusal = format!("{:?}", err.diagnostic());
	assert!(refusal.contains("FLOW_099"), "the boot error must carry the seal order refusal: {refusal}");

	let db = without_migrations().sqlite(config);
	assert_eq!(views_named(&db, "bad"), 0, "a refused migration must not leave its view in the catalog");
	assert_eq!(db.row_count("FROM system::flows"), 0, "a refused migration must not leave a flow behind");
}

#[test]
fn a_database_opens_and_runs_flows_again_after_a_migration_failed_with_flow_live() {
	// The flow actors already run when a migration fails, so a dirty stop would poison the next open of the file.
	let (config, _guard) = SqliteConfig::test();

	let built = with_migrations(vec![seal_order_schema(), Migration::new("002_bad_view", vec![SEAL_ORDER_VIEW])])
		.try_sqlite(config.clone());
	assert!(built.is_err(), "the seal order view must fail the first boot");
	drop(built);

	let db = without_migrations().sqlite(config);
	db.admin("CREATE NAMESPACE late");
	db.admin("CREATE TABLE late::t { id: int32 }");
	db.admin("CREATE DEFERRED VIEW late::good { id: int32 } AS { FROM late::t }");
	db.command("INSERT late::t [{ id: 1 }]");

	assert_eq!(
		db.await_exact_row_count("FROM late::good", 1, TIMEOUT),
		1,
		"a view created after the failed boot must fill, so the flow subsystem came back healthy"
	);
}

#[test]
fn a_second_boot_with_the_same_migrations_keeps_one_view_and_keeps_it_filling() {
	// Every deployed app restarts with its migrations still listed; a second create or a reset view loses rows.
	let (config, _guard) = SqliteConfig::test();
	let migrations = || {
		vec![
			schema(),
			Migration::new(
				"002_view",
				vec![
					"CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }",
					"INSERT app::t [{ id: 1 }, { id: 2 }]",
				],
			),
		]
	};

	{
		let mut db = with_migrations(migrations()).sqlite(config.clone());
		assert_eq!(db.await_exact_row_count("FROM app::v", 2, TIMEOUT), 2, "the first boot must fill the view");
		db.stop();
	}

	let db = with_migrations(migrations()).sqlite(config);
	assert_eq!(views_named(&db, "v"), 1, "the second boot must not create the view again");
	assert_eq!(db.row_count("FROM app::t"), 2, "the second boot must not run the insert of the migration again");

	db.command("INSERT app::t [{ id: 3 }]");
	assert_eq!(
		db.await_exact_row_count("FROM app::v", 3, TIMEOUT),
		3,
		"the view must hold the two rows of the first life and the row of the second"
	);
}

#[test]
fn a_durable_subscription_created_by_a_migration_queues_the_rows_of_that_migration() {
	// A subscription is the second kind of stored flow; one the boot misses never queues an item.
	let db = with_migrations(vec![
		Migration::new(
			"001_schema",
			vec!["CREATE NAMESPACE app", "CREATE TABLE app::t { id: int32 } WITH { time: processing }"],
		),
		Migration::new(
			"002_feed",
			vec![
				"CREATE DURABLE SUBSCRIPTION app::feed { id: int32 } WITH { queue: { retry: { attempts: 3, \
				 backoff: 100ms } } } AS { FROM app::t MAP { id } }",
				"INSERT app::t [{ id: 1 }, { id: 2 }]",
			],
		),
	])
	.memory();

	let queued = db.await_exact_row_count("FROM system::queues FILTER { depth == 2 }", 1, TIMEOUT);
	assert_eq!(queued, 1, "the queue of the subscription must hold both rows its own migration inserted");
}

#[test]
fn a_later_migration_feeds_and_backfills_views_of_the_same_boot() {
	// Flow is live between two migrations of one boot, so both the live path and the backfill path run mid-boot.
	let db = with_migrations(vec![
		schema(),
		Migration::new("002_view", vec!["CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t }"]),
		Migration::new("003_rows", vec!["INSERT app::t [{ id: 1 }, { id: 2 }]"]),
		Migration::new("004_late_view", vec!["CREATE DEFERRED VIEW app::w { id: int32 } AS { FROM app::t }"]),
	])
	.memory();

	assert_eq!(
		db.await_exact_row_count("FROM app::v", 2, TIMEOUT),
		2,
		"a view from an earlier migration must see the rows of a later one"
	);
	assert_eq!(
		db.await_exact_row_count("FROM app::w", 2, TIMEOUT),
		2,
		"a view from a later migration must backfill the rows of an earlier one"
	);
}

#[test]
fn a_windowed_view_group_created_by_a_migration_fills_its_member() {
	// A group stores one flow for all its members; a boot that misses it leaves every member empty.
	let db = with_migrations(vec![
		Migration::new(
			"001_schema",
			vec![
				"CREATE NAMESPACE app",
				"CREATE TABLE app::events { id: int32, g: int32, v: int32, ts: datetime } WITH { time: \
				 event(ts) }",
			],
		),
		Migration::new(
			"002_group",
			vec![
				"CREATE DEFERRED WINDOWED VIEW GROUP app::grp { g: int32, total: int64 } WITH { members: [ { \
				 view: app::grp_1s, duration: 1s } ] } AS { FROM app::events WINDOW TUMBLING { total: \
				 math::sum(v) } BY { g } }",
				"INSERT app::events [{ id: 1, g: 1, v: 10, ts: datetime::from_epoch_millis(1000) }]",
				"INSERT app::events [{ id: 2, g: 1, v: 1, ts: datetime::from_epoch_millis(7000) }]",
			],
		),
	])
	.memory();

	let closed = db.await_exact_row_count("FROM app::grp_1s FILTER { total == 10 }", 1, TIMEOUT);
	assert_eq!(closed, 1, "the member must hold the one second window that summed to 10");
}

#[test]
fn a_transactional_view_created_by_a_migration_holds_its_rows_with_no_wait() {
	// A transactional view is maintained inside the write, so the moved migration step must not make it lag.
	let db = with_migrations(vec![
		schema(),
		Migration::new(
			"002_view",
			vec![
				"CREATE TRANSACTIONAL VIEW app::tv { id: int32 } AS { FROM app::t }",
				"INSERT app::t [{ id: 1 }, { id: 2 }]",
			],
		),
	])
	.memory();

	assert_eq!(db.row_count("FROM app::tv"), 2, "both rows must be in the view as soon as the boot returns");
}
