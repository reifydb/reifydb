// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fs,
	panic::{AssertUnwindSafe, catch_unwind},
	path::Path,
	sync::Barrier,
	thread,
};

use reifydb::{
	ConfigKey, Params, SqliteConfig, Value, WalMode,
	value::value::{datetime::DateTime, duration::Duration, identity::IdentityId},
};
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_value::params;

const EPOCH_NANOS: i64 = 1_700_000_000_000_000_000;

const SETTLE: Duration = Duration::from_seconds_const(10);

const CATALOG_LISTINGS: [&str; 21] = [
	"namespaces",
	"tables",
	"views",
	"series",
	"ringbuffers",
	"dictionaries",
	"enums",
	"events",
	"columns",
	"primary_keys",
	"policies",
	"roles",
	"identities",
	"flows",
	"sequences",
	"handlers",
	"procedures",
	"queues",
	"bindings",
	"migrations",
	"types",
];

const WIDE_DDL: [&str; 49] = [
	"create namespace app",
	"create namespace app::deep::er",
	"create enum app::Color { Red, Green, Blue }",
	"create enum app::Shape { Circle { radius: float64 }, Dot }",
	"create event app::order_event { OrderPlaced { id: int32 }, Gone }",
	"create dictionary app::d for utf8 as uint16",
	"create table app::t { id: int32 with { auto_increment }, name: utf8(10), c: app::Color, s: app::Shape, dv: utf8 with { dictionary: app::d }, o: Option(decimal(10,2)) } with { time: processing, row: { ttl: 1h } }",
	"create primary key on app::t { id }",
	"create table app::vol { id: uint64 } with { durability: volatile }",
	"create table app::part { id: int32, region: utf8 } with { partition: { by: { region } } }",
	"create ringbuffer app::rb { id: int32, region: utf8 } with { capacity: 10, partition: { by: { region } }, row: { ttl: 1h }, time: processing }",
	"create series app::se { ts: datetime, v: float64 } with { key: ts, time: event(ts), row: { ttl: 2h } }",
	"create deferred view app::dv { id: int32, name: utf8 } as { from app::t map { id, name } }",
	"create transactional view app::tv { id: int32 } as { from app::t map { id } }",
	"create queue app::q { id: int32 } with { fifo: {} }",
	"create role admin",
	"create role auditor",
	"create user alice",
	"create service svc",
	"grant admin to alice",
	"create table policy allow_all on app::t { from: { filter { true } } }",
	"create table policy p2 on app::t { from: { filter { true } } }",
	"alter table policy p2 disable",
	"create procedure app::greet as { \"hi\" }",
	"create http binding app::greet_http for app::greet with { method: \"POST\", path: \"/shared\", format: \"json\" }",
	"create handler app::on_placed on app::order_event::OrderPlaced { }",
	"create durable subscription app::feed { id: int32 } as { from app::t map { id } }",
	"alter sequence app::t::id set value 41",
	"alter table app::t add column extra: Option(int64)",
	"alter table app::t rename column o to amount",
	"create table app::gone { id: int32 }",
	"create primary key on app::gone { id }",
	"drop table app::gone",
	"create ringbuffer app::gone_rb { id: int32 } with { capacity: 2 }",
	"drop ringbuffer app::gone_rb",
	"create series app::gone_se { ts: datetime } with { key: ts }",
	"drop series app::gone_se",
	"create enum app::GoneE { A }",
	"drop enum app::GoneE",
	"create dictionary app::goned for utf8 as uint8",
	"drop dictionary app::goned",
	"create role gone_role",
	"drop role gone_role",
	"create table policy gone_pol on app::t { from: { filter { true } } }",
	"drop table policy gone_pol",
	"create procedure app::gonep as { \"x\" }",
	"drop procedure app::gonep",
	"create transactional view app::gonev { id: int32 } as { from app::t map { id } }",
	"drop view app::gonev",
];

fn lifecycle_db(path: &Path, at_secs: i64) -> TestDb {
	TestDb::builder()
		.mock_time(DateTime::from_nanos(EPOCH_NANOS + at_secs * 1_000_000_000))
		.lifecycle_auto()
		.with_configs([
			(ConfigKey::LifecycleStartupDelay, Value::duration_seconds(1)),
			(ConfigKey::ExpireInterval, Value::duration_seconds(1)),
			(ConfigKey::EpochBucketInterval, Value::duration_seconds(1)),
			(ConfigKey::MultiFlushInterval, Value::duration_seconds(1)),
		])
		.sqlite(SqliteConfig::new(path))
}

fn tick_seconds(db: &TestDb, secs: u64) {
	let lifecycle = db.progress().lifecycle().expect("the lifecycle subsystem runs");
	for _ in 0..secs {
		db.mock_clock().advance_millis(1_000);
		lifecycle.settle();
	}
}

fn memory_db() -> TestDb {
	TestDb::builder().running_clock().memory()
}

fn rendered(db: &TestDb, rql: &str) -> String {
	db.query(rql).iter().map(|frame| frame.to_string()).collect()
}

fn error_of(db: &TestDb, rql: &str) -> String {
	match db.try_command(rql) {
		Ok(_) => String::from("accepted"),
		Err(error) => format!("{} {}", error.0.code, error.0.message),
	}
}

fn error_of_admin(db: &TestDb, rql: &str) -> String {
	match db.try_admin(rql) {
		Ok(_) => String::from("accepted"),
		Err(error) => format!("{} {}", error.0.code, error.0.message),
	}
}

#[test]
fn concurrent_inserts_of_one_primary_key_store_exactly_one_row() {
	// Without a conflict on the key entry, two transactions that both saw the key free both commit it.
	let db = memory_db();
	db.admin("create namespace t");
	db.admin("create table t::k { id: int32, w: int32 }");
	db.admin("create primary key on t::k { id }");
	for round in 0..50 {
		let barrier = Barrier::new(8);
		let accepted: usize = thread::scope(|scope| {
			let handles: Vec<_> = (0..8)
				.map(|writer| {
					let db = &db;
					let barrier = &barrier;
					scope.spawn(move || {
						barrier.wait();
						usize::from(
							db.try_command(&format!(
								"insert t::k [{{ id: {round}, w: {writer} }}]"
							))
							.is_ok(),
						)
					})
				})
				.collect();
			handles.into_iter().map(|handle| handle.join().unwrap()).sum()
		});
		assert_eq!(accepted, 1, "round {round}: exactly one writer of the key commits");
		assert_eq!(
			db.row_count(&format!("from t::k | filter {{ id == {round} }}")),
			1,
			"round {round}: one stored row"
		);
	}
}

#[test]
fn concurrent_updates_onto_one_primary_key_keep_it_unique() {
	// Without a conflict on the target key entry, two rows moved onto one free key both commit.
	let db = memory_db();
	db.admin("create namespace t");
	db.admin("create table t::k { id: int32, w: int32 }");
	db.admin("create primary key on t::k { id }");
	for round in 0..30 {
		let base = 1000 + round * 10;
		db.command(&format!("insert t::k [{{ id: {}, w: 1 }}, {{ id: {}, w: 2 }}]", base + 1, base + 2));
		let barrier = Barrier::new(2);
		thread::scope(|scope| {
			for source in [base + 1, base + 2] {
				let db = &db;
				let barrier = &barrier;
				scope.spawn(move || {
					barrier.wait();
					let _ = db.try_command(&format!(
						"update t::k {{ id: {base} }} filter {{ id == {source} }}"
					));
				});
			}
		});
		assert_eq!(
			db.row_count(&format!("from t::k | filter {{ id == {base} }}")),
			1,
			"round {round}: one row holds the key"
		);
		assert_eq!(
			db.row_count(&format!("from t::k | filter {{ id >= {base} and id <= {} }}", base + 2)),
			2,
			"round {round}: no row is lost"
		);
	}
}

#[test]
fn concurrent_auto_increment_inserts_never_share_a_value() {
	// Without one counter step per row under concurrency, two transactions take the same auto value.
	temp_dir(|dir| {
		let path = dir.join("auto.reifydb");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.admin("create namespace t");
		db.admin("create table t::a { id: int32 with { auto_increment }, w: int32 }");
		let insert_round = |db: &TestDb| {
			thread::scope(|scope| {
				for writer in 0..8 {
					scope.spawn(move || {
						for _ in 0..25 {
							db.command(&format!(
								"insert t::a [{{ w: {writer} }}, {{ w: {writer} }}]"
							));
						}
					});
				}
			});
		};
		insert_round(&db);
		db.stop();
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		insert_round(&db);
		let rows = db.row_count("from t::a");
		let distinct = db.row_count("from t::a | aggregate { n: math::count(w) } by { id }");
		db.stop();
		assert_eq!(rows, 800, "every insert is stored");
		assert_eq!(distinct, 800, "every row holds its own auto value, also across the restart");
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_deferred_view_keeps_following_its_table_after_a_column_it_reads_is_renamed() {
	// Without the dependency check on rename, the flow of a deferred view stops delivering rows without an error.
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.admin("create namespace app");
	db.admin("create table app::t { id: int32, name: utf8 }");
	db.admin("create deferred view app::dv { id: int32, name: utf8 } as { from app::t map { id, name } }");
	db.command("insert app::t [{ id: 1, name: \"a\" }]");
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(db.row_count("from app::dv"), 1, "precondition: the view follows its table");
	let renamed = db.try_admin("alter table app::t rename column name to title").is_ok();
	let written = if renamed {
		error_of(&db, "insert app::t [{ id: 2, title: \"b\" }]")
	} else {
		error_of(&db, "insert app::t [{ id: 2, name: \"b\" }]")
	};
	let settled = db.try_await_all_flows(SETTLE).map_err(|error| error.0.message);
	assert_eq!(
		(written.as_str(), db.row_count("from app::dv")),
		("accepted", 2),
		"the view holds both rows; rename accepted: {renamed}, flows settled: {settled:?}"
	);
}

fn survivors(db: &TestDb, rql: &str) -> Vec<i64> {
	let mut ids: Vec<i64> =
		(1..=40).filter(|id| db.row_count(&format!("{rql} | filter {{ id == {id} }}")) == 1).collect();
	ids.sort_unstable();
	ids
}

#[test]
fn a_row_ttl_is_counted_from_the_last_write_of_the_row_in_every_object_kind() {
	// Without one anchor for all kinds, an updated row lives longer in one kind of object than in another.
	temp_dir(|dir| {
		let mut db = lifecycle_db(&dir.join("ttl_anchor.reifydb"), 0);
		db.admin("create namespace test");
		db.admin("create table test::t { id: int32, v: int32 } with { time: processing, row: { ttl: 10s } }");
		db.admin(
			"create series test::s { ts: datetime, id: int32, v: int32 } with { key: ts, time: processing, row: { ttl: 10s } }",
		);
		db.admin(
			"create ringbuffer test::r { id: int32, v: int32 } with { time: processing, capacity: 10, row: { ttl: 10s } }",
		);
		db.command("insert test::t [{ id: 1, v: 0 }, { id: 2, v: 0 }]");
		db.command("insert test::r [{ id: 1, v: 0 }, { id: 2, v: 0 }]");
		db.command(
			"insert test::s [{ ts: @2020-01-01T00:00:00Z, id: 1, v: 0 }, { ts: @2020-01-01T00:00:01Z, id: 2, v: 0 }]",
		);
		tick_seconds(&db, 6);
		for object in ["t", "s", "r"] {
			db.command(&format!("update test::{object} {{ v: 1 }} filter {{ id == 1 }}"));
		}
		tick_seconds(&db, 6);
		let after_first_ttl: Vec<_> =
			["t", "s", "r"].map(|object| survivors(&db, &format!("from test::{object}"))).to_vec();
		tick_seconds(&db, 6);
		let after_second_ttl: Vec<_> =
			["t", "s", "r"].map(|object| db.row_count(&format!("from test::{object}"))).to_vec();
		db.stop();
		assert_eq!(
			after_first_ttl,
			[[1], [1], [1]],
			"12s in: only the row rewritten at 6s is younger than the ttl"
		);
		assert_eq!(after_second_ttl, [0, 0, 0], "18s in: the rewritten row is older than the ttl as well");
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_ring_buffer_keeps_exactly_its_newest_capacity_rows_per_partition_across_a_restart() {
	// Without a per partition head that survives a restart, an overflow evicts from the wrong partition or keeps
	// too many.
	temp_dir(|dir| {
		let path = dir.join("ring.reifydb");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.admin("create namespace test");
		db.admin("create ringbuffer test::rb { id: int32, p: utf8 } with { capacity: 3, partition: { by: { p } } }");
		db.command(
			"insert test::rb [{ id: 1, p: \"a\" }, { id: 2, p: \"a\" }, { id: 3, p: \"b\" }, { id: 4, p: \"a\" }, { id: 5, p: \"a\" }, { id: 6, p: \"a\" }]",
		);
		assert_eq!(survivors(&db, "from test::rb"), [3, 4, 5, 6], "a overflowed twice, b holds its single row");
		for id in 7..=13 {
			db.command(&format!("insert test::rb [{{ id: {id}, p: \"b\" }}]"));
		}
		assert_eq!(survivors(&db, "from test::rb"), [4, 5, 6, 11, 12, 13]);
		db.command("delete test::rb filter { id == 12 }");
		db.command("insert test::rb [{ id: 14, p: \"b\" }]");
		assert_eq!(survivors(&db, "from test::rb"), [4, 5, 6, 11, 13, 14], "a freed slot is filled before anything is evicted");
		db.stop();
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.command("insert test::rb [{ id: 15, p: \"b\" }, { id: 16, p: \"a\" }]");
		let after_restart = survivors(&db, "from test::rb");
		db.stop();
		assert_eq!(after_restart, [5, 6, 13, 14, 15, 16], "each partition evicts its own oldest row after the restart");
		Ok(())
	})
	.unwrap();
}

fn catalog_listing(db: &TestDb) -> Vec<(&'static str, String)> {
	CATALOG_LISTINGS.iter().map(|name| (*name, rendered(db, &format!("from system::{name}")))).collect()
}

#[test]
fn every_catalog_listing_reads_the_same_from_the_live_cache_and_after_a_restart() {
	// Without a cache that mirrors storage after each DDL, a restart changes what the catalog says exists.
	temp_dir(|dir| {
		let path = dir.join("listing.reifydb");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		for ddl in WIDE_DDL {
			db.try_admin(ddl).unwrap_or_else(|error| panic!("{ddl}: {}", error.0.message));
		}
		db.command("insert app::t [{ name: \"a\", c: \"red\", s: \"dot\", dv: \"x\", amount: 1.5 }]");
		db.await_all_flows(SETTLE);
		let live = catalog_listing(&db);
		let live_rows = rendered(&db, "from app::t");
		db.stop();
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let reloaded = catalog_listing(&db);
		let reloaded_rows = rendered(&db, "from app::t");
		db.command("insert app::t [{ name: \"b\", c: \"green\", s: \"dot\", dv: \"y\", amount: 2.5 }]");
		let ids = db.row_count("from app::t | filter { id == 42 or id == 43 }");
		db.stop();
		for (live, reloaded) in live.iter().zip(&reloaded) {
			assert_eq!(live, reloaded, "system::{} differs after the restart", live.0);
		}
		assert_eq!(live_rows, reloaded_rows, "the rows decode the same against the reloaded catalog");
		assert_eq!(ids, 2, "the sequence altered to 41 gave 42 before and 43 after the restart");
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_failed_or_self_cancelling_ddl_transaction_leaves_the_catalog_as_a_restart_finds_it() {
	// Without undoing cache changes of a failed transaction, the live catalog keeps objects that storage never got.
	temp_dir(|dir| {
		let path = dir.join("ddl_txn.reifydb");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.admin("create namespace t");
		db.admin("create table t::x { id: int32 }");
		db.command("insert t::x [{ id: 7 }]");
		let failed = db.try_admin(
			"create table t::new1 { id: int32 }; create primary key on t::new1 { id }; alter table t::x add column b: int32; drop table t::x; create table t::x { v: utf8 }; create table t::x { v: utf8 }",
		);
		assert!(failed.is_err(), "the last statement repeats a name");
		assert!(db.try_query("from t::new1").is_err(), "the table of the failed transaction does not exist");
		assert_eq!(survivors(&db, "from t::x"), [7], "the dropped and altered table is back with its row");
		db.admin("create table t::tmp { id: int32 }; drop table t::tmp");
		db.admin("create table t::y { id: int32 }; alter table t::y add column a: int32; alter table t::y rename column a to aa; alter table t::y drop column id");
		db.command("insert t::y [{ aa: 1 }]");
		db.admin("drop table t::x; create table t::x { id: int32, other: utf8 }");
		assert_eq!(db.row_count("from t::x"), 0, "the table re-created in the dropping transaction starts empty");
		db.command("insert t::x [{ id: 9, other: \"a\" }]");
		let live = catalog_listing(&db);
		db.stop();
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let reloaded = catalog_listing(&db);
		let rows = (survivors(&db, "from t::x"), db.row_count("from t::y"), db.try_query("from t::tmp").is_err());
		db.stop();
		for (live, reloaded) in live.iter().zip(&reloaded) {
			assert_eq!(live, reloaded, "system::{} differs after the restart", live.0);
		}
		assert_eq!(rows, (vec![9], 1, true));
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_write_that_breaks_the_declared_column_type_is_refused_on_insert_and_on_update() {
	// Without the same checks on update as on insert, an update stores a value the column type forbids.
	let db = memory_db();
	db.admin("create namespace t");
	db.admin("create enum t::Color { Red, Green }");
	db.admin("create table t::c { id: int32, i8: int8, u8: uint8, s: utf8(3), dec: decimal(5,2), col: t::Color }");
	let row = |change: &str| {
		let mut fields = vec![
			("id", "2"),
			("i8", "1"),
			("u8", "1"),
			("s", "\"abc\""),
			("dec", "1.5"),
			("col", "\"red\""),
		];
		let (name, value) = change.split_once(": ").unwrap();
		fields.iter_mut().find(|(field, _)| *field == name).unwrap().1 = value;
		let body: Vec<String> = fields.iter().map(|(field, value)| format!("{field}: {value}")).collect();
		format!("insert t::c [{{ {} }}]", body.join(", "))
	};
	db.command(&row("id: 1"));
	let broken = [
		("i8: 128", "NUMBER_002"),
		("i8: none", "CONSTRAINT_007"),
		("u8: -1", "NUMBER_002"),
		("u8: 256", "NUMBER_002"),
		("s: \"abcd\"", "CONSTRAINT_001"),
		("dec: 1.234", "CONSTRAINT_006"),
		("dec: 99999.5", "NUMBER_002"),
		("col: \"purple\"", "CA_100"),
	];
	for (change, code) in broken {
		let inserted = error_of(&db, &row(change));
		assert!(inserted.starts_with(code), "insert of {change}: {inserted}");
		let updated = error_of(&db, &format!("update t::c {{ {change} }} filter {{ id == 1 }}"));
		assert!(updated.starts_with(code), "update to {change}: {updated}");
	}
	assert_ne!(error_of(&db, &row("col: none")), "accepted", "none into an enum column on insert");
	assert_ne!(
		error_of(&db, "update t::c { col: none } filter { id == 1 }"),
		"accepted",
		"none into an enum column on update"
	);
	let tag = error_of(&db, "update t::c { col_tag: 9 } filter { id == 1 }");
	assert!(tag.starts_with("CONSTRAINT_009"), "a raw tag outside the enum: {tag}");
	assert_eq!(
		db.row_count("from t::c | filter { i8 == 1 and u8 == 1 and s == \"abc\" and col == \"red\" }"),
		1,
		"the only row is unchanged"
	);
	assert_eq!(db.row_count("from t::c"), 1);
}

#[test]
fn an_exhausted_auto_increment_column_refuses_the_insert_instead_of_wrapping() {
	// Without a check at the type maximum, the counter wraps and hands out values that are already stored.
	let db = memory_db();
	db.admin("create namespace t");
	db.admin("create table t::s { id: int8 with { auto_increment }, v: utf8 }");
	db.admin("alter sequence t::s::id set value 126");
	db.command("insert t::s [{ v: \"last\" }]");
	let exhausted = error_of(&db, "insert t::s [{ v: \"over\" }]");
	assert!(exhausted.starts_with("SEQUENCE_001"), "{exhausted}");
	assert_eq!(db.row_count("from t::s | filter { id == 127 }"), 1);
	assert_eq!(db.row_count("from t::s"), 1, "the refused insert stored nothing");
}

#[test]
fn an_object_that_another_object_depends_on_cannot_be_dropped() {
	// Without the dependency checks, a drop leaves a view, a column or a namespace pointing at nothing.
	let db = memory_db();
	for ddl in [
		"create namespace a",
		"create namespace b",
		"create enum a::Color { Red }",
		"create dictionary a::d for utf8 as uint8",
		"create table a::t { id: int32, name: utf8, c: a::Color, s: utf8 with { dictionary: a::d } }",
		"create transactional view a::tv { id: int32, name: utf8 } as { from a::t map { id, name } }",
		"create deferred view b::dv { id: int32 } as { from a::tv map { id } }",
	] {
		db.admin(ddl);
	}
	for (ddl, code) in [
		("drop table a::t", "CA_035"),
		("drop view a::tv", "CA_036"),
		("drop namespace a", "CA_034"),
		("alter table a::t drop column name", "CA_032"),
	] {
		let refused = error_of_admin(&db, ddl);
		assert!(refused.starts_with(code), "{ddl}: {refused}");
	}
	for ddl in ["drop enum a::Color", "drop dictionary a::d"] {
		assert_ne!(error_of_admin(&db, ddl), "accepted", "{ddl}");
	}
	db.command("insert a::t [{ id: 1, name: \"n\", c: \"red\", s: \"x\" }]");
	assert_eq!(db.row_count("from a::tv"), 1, "the view still follows its table");
}

#[test]
fn a_primary_key_is_released_by_a_delete_and_taken_by_an_update_inside_one_transaction() {
	// Without index changes visible inside the transaction, a freed key stays taken or a taken key is given twice.
	let db = memory_db();
	db.admin("create namespace t");
	db.admin("create table t::k { a: int32, b: int16, v: utf8 }");
	db.admin("create primary key on t::k { a, b }");
	db.command("insert t::k [{ a: 1, b: 2, v: \"x\" }, { a: 2, b: 1, v: \"y\" }]");
	db.command("delete t::k filter { a == 1 }; insert t::k [{ a: 1, b: 2, v: \"again\" }]");
	let moved = error_of(
		&db,
		"update t::k { a: 3 } filter { a == 2 }; insert t::k [{ a: 2, b: 1, v: \"free\" }]; insert t::k [{ a: 3, b: 1, v: \"taken\" }]",
	);
	assert!(moved.starts_with("INDEX_001"), "the key the update moved onto is taken: {moved}");
	let onto = error_of(&db, "update t::k { a: 1, b: 2 } filter { a == 2 }");
	assert!(onto.starts_with("INDEX_001"), "an update onto a stored key: {onto}");
	let failed = error_of(&db, "insert t::k [{ a: 9, b: 9, v: \"a\" }]; insert t::k [{ a: 9, b: 9, v: \"b\" }]");
	assert!(failed.starts_with("INDEX_001"), "{failed}");
	db.command("insert t::k [{ a: 9, b: 9, v: \"after the rollback\" }]");
	assert_eq!(db.row_count("from t::k"), 3);
	assert_eq!(
		db.row_count("from t::k | filter { v == \"again\" or v == \"y\" or v == \"after the rollback\" }"),
		3
	);
}

#[test]
fn concurrent_creates_of_one_name_leave_exactly_one_object() {
	// Without a conflict on the name, two admin transactions both create it and the catalog lists the name twice.
	temp_dir(|dir| {
		let path = dir.join("ddl_race.reifydb");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.admin("create namespace t");
		let kinds = [
			"create table t::n{round} { id: int32 }",
			"create ringbuffer t::n{round} { id: int32 } with { capacity: 2 }",
			"create series t::n{round} { ts: datetime } with { key: ts }",
			"create enum t::n{round} { A }",
			"create dictionary t::n{round} for utf8 as uint8",
			"create namespace t::n{round}",
			"create transactional view t::n{round} { id: int32 } as { from t::src }",
			"create namespace n{round}",
		];
		db.admin("create table t::src { id: int32 }");
		for round in 0..24 {
			let barrier = Barrier::new(kinds.len());
			let accepted: usize = thread::scope(|scope| {
				let handles: Vec<_> = (0..kinds.len())
					.map(|offset| {
						let db = &db;
						let barrier = &barrier;
						let same_kind = round % 2 == 0;
						let ddl = kinds[if same_kind {
							round / 2 % kinds.len()
						} else {
							offset.min(6)
						}]
						.replace("{round}", &round.to_string());
						scope.spawn(move || {
							barrier.wait();
							usize::from(db.try_admin(&ddl).is_ok())
						})
					})
					.collect();
				handles.into_iter().map(|handle| handle.join().unwrap()).sum()
			});
			assert_eq!(accepted, 1, "round {round}: exactly one create of the name commits");
		}
		let count_named = |db: &TestDb| -> usize {
			["tables", "ringbuffers", "series", "enums", "dictionaries", "views", "namespaces"]
				.iter()
				.map(|listing| {
					(0..24).map(|round| {
						let name = if *listing == "namespaces" {
							"local_name"
						} else {
							"name"
						};
						db.row_count(&format!(
							"from system::{listing} | filter {{ {name} == \"n{round}\" }}"
						))
					})
					.sum::<usize>()
				})
				.sum()
		};
		let live = count_named(&db);
		db.stop();
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let reloaded = count_named(&db);
		db.stop();
		assert_eq!((live, reloaded), (24, 24), "one object per name, in the live catalog and after a restart");
		Ok(())
	})
	.unwrap();
}

#[test]
fn rows_written_while_a_column_is_added_all_read_back_with_the_new_column() {
	// Without a conflict between a write and a concurrent ALTER, a row lands with a shape the table cannot decode.
	let db = memory_db();
	db.admin("create namespace t");
	db.admin("create table t::a { id: int32 }");
	let written: usize = thread::scope(|scope| {
		let writers: Vec<_> = (0..4)
			.map(|writer| {
				let db = &db;
				scope.spawn(move || {
					(0..200).filter(|row| {
						db.try_command(&format!(
							"insert t::a [{{ id: {} }}]",
							writer * 1000 + row
						))
						.is_ok()
					})
					.count()
				})
			})
			.collect();
		for column in 0..10 {
			db.admin(&format!("alter table t::a add column c{column}: Option(int32)"));
		}
		writers.into_iter().map(|writer| writer.join().unwrap()).sum()
	});
	assert_eq!(db.row_count("from t::a"), written, "every committed row reads back");
	assert_eq!(
		db.row_count("from t::a | filter { is::none(c9) }"),
		written,
		"every row reads none in the added column"
	);
}

fn copy_tree(from: &Path, to: &Path) {
	fs::create_dir_all(to).unwrap();
	for entry in fs::read_dir(from).unwrap() {
		let entry = entry.unwrap();
		let target = to.join(entry.file_name());
		if entry.file_type().unwrap().is_dir() {
			copy_tree(&entry.path(), &target);
		} else {
			fs::copy(entry.path(), &target).unwrap();
		}
	}
}

#[test]
fn an_auto_increment_value_is_never_given_twice_across_a_crash() {
	// Without a durable counter step before the row commits, a crash rewinds the counter under rows that survived.
	temp_dir(|dir| {
		let live = dir.join("live");
		let crashed = dir.join("crashed");
		fs::create_dir_all(&live).unwrap();
		let open = |root: &Path| {
			TestDb::builder()
				.running_clock()
				.with_wal(|wal| wal.mode(WalMode::Sync))
				.with_config(ConfigKey::MultiFlushInterval, Value::duration_seconds(3600))
				.sqlite(SqliteConfig::new(root.join("auto.reifydb")))
		};
		let mut db = open(&live);
		db.admin("create namespace t");
		db.admin("create table t::a { id: int32 with { auto_increment }, w: int32 }");
		db.admin("create table t::k { id: int32 with { auto_increment }, w: int32 }");
		db.admin("create primary key on t::k { id }");
		for w in 0..20 {
			db.command(&format!("insert t::a [{{ w: {w} }}]"));
			db.command(&format!("insert t::k [{{ w: {w} }}]"));
		}
		copy_tree(&live, &crashed);
		db.stop();

		let mut db = open(&crashed);
		let survived = db.row_count("from t::a");
		let keyed = error_of(&db, "insert t::k [{ w: 100 }]");
		for w in 100..120 {
			db.command(&format!("insert t::a [{{ w: {w} }}]"));
		}
		let rows = db.row_count("from t::a");
		let distinct = db.row_count("from t::a | aggregate { n: math::count(w) } by { id }");
		db.stop();
		assert_eq!(survived, 20, "precondition: the committed rows survive the crash");
		assert_eq!(keyed, "accepted", "the next auto value of the keyed table is free");
		assert_eq!(distinct, rows, "every row of t::a holds its own auto value");
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_column_added_under_a_dropped_or_renamed_name_never_shows_the_old_values() {
	// Without binding stored fields to the column they were written for, a re-used name surfaces dropped data.
	temp_dir(|dir| {
		let path = dir.join("reuse.reifydb");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.admin("create namespace t");
		db.admin("create table t::a { id: int32, w: int32, v: int32 }");
		db.command("insert t::a [{ id: 1, w: 7, v: 111 }]");
		db.admin("alter table t::a drop column v");
		db.admin("alter table t::a add column v: Option(utf8)");
		db.admin("alter table t::a rename column w to x");
		db.admin("alter table t::a add column w: Option(int32)");
		db.command("insert t::a [{ id: 2, v: \"two\", x: 8, w: 9 }]");
		let read = |db: &TestDb| {
			(
				db.row_count(
					"from t::a | filter { id == 1 and is::none(v) and x == 7 and is::none(w) }",
				),
				db.row_count("from t::a | filter { id == 2 and v == \"two\" and x == 8 and w == 9 }"),
			)
		};
		let live = read(&db);
		db.stop();
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let reloaded = read(&db);
		db.stop();
		assert_eq!((live, reloaded), ((1, 1), (1, 1)), "the old row reads none in both re-used names");
		Ok(())
	})
	.unwrap();
}

fn bulk_outcome(db: &TestDb, unchecked: bool, target: &str, row: Params) -> String {
	let result = catch_unwind(AssertUnwindSafe(|| {
		if unchecked {
			let mut builder = db.engine().bulk_insert_unchecked(IdentityId::root());
			match target {
				"table" => builder.table("t::c").rows([row]).done(),
				"ringbuffer" => builder.ringbuffer("t::r").rows([row]).done(),
				_ => builder.series("t::s").rows([row]).done(),
			};
			builder.execute().map(|_| ())
		} else {
			let mut builder = db.engine().bulk_insert(IdentityId::root());
			match target {
				"table" => builder.table("t::c").rows([row]).done(),
				"ringbuffer" => builder.ringbuffer("t::r").rows([row]).done(),
				_ => builder.series("t::s").rows([row]).done(),
			};
			builder.execute().map(|_| ())
		}
	}));
	match result {
		Ok(Ok(())) => String::from("accepted"),
		Ok(Err(error)) => format!("error {}", error.0.code),
		Err(_) => String::from("panic"),
	}
}

#[test]
fn a_validated_bulk_insert_refuses_every_value_that_an_rql_insert_refuses() {
	// Without the column checks on the bulk path, a bulk load stores values the declared types forbid.
	let db = memory_db();
	db.admin("create namespace t");
	db.admin("create enum t::Color { Red, Green }");
	db.admin("create table t::c { id: int32, i8: int8, s: utf8(3), col: t::Color }");
	db.admin("create ringbuffer t::r { id: int32, i8: int8, s: utf8(3), col: t::Color } with { capacity: 8 }");
	db.admin("create series t::s { id: int64, i8: int8, s: utf8(3), col_tag: uint8 } with { key: id }");
	let mut stored = Vec::new();
	for target in ["table", "ringbuffer", "series"] {
		let good = bulk_outcome(&db, false, target, params! { id: 1, i8: 1, s: "abc", col_tag: 0u8 });
		assert_eq!(good, "accepted", "precondition: a valid row loads into the {target}");
		let broken = [
			("i8 out of range", params! { id: 2, i8: 300, s: "abc", col_tag: 0u8 }),
			("i8 none", params! { id: 3, i8: Value::none(), s: "abc", col_tag: 0u8 }),
			("i8 missing", params! { id: 4, s: "abc", col_tag: 0u8 }),
			("s too long", params! { id: 5, i8: 1, s: "abcd", col_tag: 0u8 }),
			("col unknown", params! { id: 6, i8: 1, s: "abc", col_tag: 9u8 }),
		];
		for (case, row) in broken {
			let outcome = bulk_outcome(&db, false, target, row);
			if !outcome.starts_with("error") && (target, case) != ("series", "col unknown") {
				stored.push((target, case, outcome));
			}
		}
	}
	assert_eq!(stored, [], "rows a validated bulk insert took or panicked on: (target, case, outcome)");
	assert_eq!(db.row_count("from t::c"), 1, "only the valid row is stored");
}
