// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb::{
	SqliteConfig, Value, multi_storage::MultiStore, transaction_impl::multi::transaction::api::MultiStorage,
};
use reifydb_model::{common::CommitVersion, lifecycle::task::LifecycleTask};
use reifydb_sub_lifecycle::{
	gc::historical::actor::HistoricalGcTask,
	plane::{LifecyclePlane, resolver::EngineFloors},
};
use reifydb_testing::{db::TestDb, flow::rows::typed_columns, prelude::*};
use reifydb_value::value::duration::Duration;

use crate::gate::{GatedPassThrough, gate, set_gate};

const SETTLE: Duration = Duration::from_seconds_const(10);
const HELD: Duration = Duration::from_seconds_const(1);
const T0: &str = "2026-01-01T00:00:00Z";

fn memory_db() -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f.register_operator::<GatedPassThrough>()).memory()
}

fn create_level(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::level { id: int32, k: utf8, at: datetime } WITH { time: event(at) }");
}

fn create_price_table(db: &TestDb) {
	db.admin("CREATE TABLE app::price { k: utf8, v: int64 } WITH { partition: { by: { k } } }");
}

fn create_price_view(db: &TestDb, body: &str) {
	db.admin("CREATE TABLE app::src { k: utf8, v: int64 }");
	db.admin(&format!(
		"CREATE DEFERRED VIEW app::price {{ k: utf8, v: int64 }} WITH {{ partition: {{ by: {{ k }} }} }} AS {{ FROM app::src {body} }}"
	));
}

fn create_cost(db: &TestDb, form: &str) {
	db.admin(&format!("CREATE DEFERRED VIEW app::cost {{ id: int32, usd: Option(int64) }} AS {{ \
		 FROM app::level \
		 {form} LOOKUP {{ FROM app::price }} AS p USING (k, p.k) WITH {{ emit: false, forget: {{ left: 10s }} }} \
		 MAP {{ id, usd: p_v }} }}"));
}

fn create_total(db: &TestDb) {
	db.admin("CREATE DEFERRED VIEW app::total { total: int64 } AS { \
		 FROM app::level \
		 INNER LOOKUP { FROM app::price } AS p USING (k, p.k) WITH { emit: false, forget: { left: 10s } } \
		 AGGREGATE { total: math::sum(p_v) } BY {} }");
}

fn insert_level(db: &TestDb, id: i32, k: &str, at: &str) {
	db.command(&format!(r#"INSERT app::level [{{ id: {id}, k: '{k}', at: "{at}" }}]"#));
}

fn put_price(db: &TestDb, table: &str, k: &str, v: i64) {
	db.command(&format!("INSERT app::{table} [{{ k: '{k}', v: {v} }}]"));
}

fn set_price(db: &TestDb, table: &str, k: &str, v: i64) {
	db.command(&format!("UPDATE app::{table} {{ v: {v} }} FILTER {{ k == '{k}' }}"));
}

fn cost_rows(db: &TestDb) -> Vec<(i32, Option<i64>)> {
	let mut rows = Vec::new();
	for result_set in db.query("FROM app::cost") {
		let ids = typed_columns(&result_set.layout, &result_set.rows)
			.into_iter()
			.find(|(column, _, _)| column == "id")
			.map(|(_, _, values)| values)
			.expect("cost must expose id");
		let usds = typed_columns(&result_set.layout, &result_set.rows)
			.into_iter()
			.find(|(column, _, _)| column == "usd")
			.map(|(_, _, values)| values)
			.expect("cost must expose usd");
		for row in 0..ids.len() {
			let id = match ids[row].clone() {
				Value::Int32(id) => id,
				other => panic!("id must be int32, got {other:?}"),
			};
			let usd = match usds[row].clone() {
				Value::Int64(usd) => Some(usd),
				Value::None {
					..
				} => None,
				other => panic!("usd must be int64 or none, got {other:?}"),
			};
			rows.push((id, usd));
		}
	}
	rows.sort();
	rows
}

fn total(db: &TestDb) -> Option<i64> {
	let result_sets = db.query("FROM app::total");
	let result_set = result_sets.first()?;
	let column = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == "total")
		.map(|(_, _, values)| values)?;
	match column.len() {
		0 => None,
		1 => match column[0].clone() {
			Value::Int64(v) => Some(v),
			other => panic!("total must be int64, got {other:?}"),
		},
		n => panic!("the ungrouped total must hold at most one row, got {n}"),
	}
}

fn await_total(db: &TestDb, want: i64) -> Option<i64> {
	db.poll_until(|| (total(db) == Some(want)).then_some(want), SETTLE).or_else(|| total(db))
}

#[test]
fn an_inner_lookup_on_a_table_returns_the_row_of_the_matching_partition() {
	// S2 thin slice: the right row of the left key's partition, never the other partition's row.
	let db = memory_db();
	create_level(&db);
	create_price_table(&db);
	create_cost(&db, "INNER");
	put_price(&db, "price", "a", 10);
	put_price(&db, "price", "b", 20);

	insert_level(&db, 1, "a", T0);
	insert_level(&db, 2, "b", T0);
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(cost_rows(&db), vec![(1, Some(10)), (2, Some(20))]);
}

#[test]
fn an_inner_lookup_on_a_table_with_no_match_emits_no_row() {
	// LT1 table form: an unmatched left row must not leak into the output.
	let db = memory_db();
	create_level(&db);
	create_price_table(&db);
	create_cost(&db, "INNER");
	put_price(&db, "price", "a", 10);

	insert_level(&db, 1, "zz", T0);
	insert_level(&db, 2, "a", T0);
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(cost_rows(&db), vec![(2, Some(10))], "the unmatched row 1 must not appear");
}

#[test]
fn a_left_lookup_on_a_table_with_no_match_keeps_the_row_with_none() {
	// LT2 end to end: the left form must keep the unmatched row with none right columns.
	let db = memory_db();
	create_level(&db);
	create_price_table(&db);
	create_cost(&db, "LEFT");
	put_price(&db, "price", "a", 10);

	insert_level(&db, 1, "zz", T0);
	insert_level(&db, 2, "a", T0);
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(cost_rows(&db), vec![(1, None), (2, Some(10))]);
}

#[test]
fn a_table_lookup_keeps_the_price_of_its_step_and_a_later_right_change_emits_nothing() {
	// LT3 and LT5 table form: a right change alone must not re-emit, and a new left row must see the new price.
	let db = memory_db();
	create_level(&db);
	create_price_table(&db);
	create_cost(&db, "INNER");
	put_price(&db, "price", "a", 10);
	insert_level(&db, 1, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(cost_rows(&db), vec![(1, Some(10))]);

	set_price(&db, "price", "a", 20);
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(cost_rows(&db), vec![(1, Some(10))], "a right-side change alone must produce no output");

	insert_level(&db, 2, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(cost_rows(&db), vec![(1, Some(10)), (2, Some(20))], "a new left row reads the newest price");
}

#[test]
fn a_dictionary_partitioned_table_matches_on_both_keys_and_a_miss_does_not_grow_the_dictionary() {
	// S3 on polaris::pool's shape and LT6: a miss must be no match and must never intern the value.
	let db = memory_db();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE DICTIONARY app::tokens FOR utf8 AS uint32");
	db.admin(
		"CREATE TABLE app::pool { pool: utf8 with { dictionary: app::tokens }, pair: utf8 with { dictionary: app::tokens }, fee: int64 } \
		 WITH { partition: { by: { dictionary::id(pool), dictionary::id(pair) } } }",
	);
	db.admin(
		"CREATE TABLE app::level { id: int32, pool: utf8, pair: utf8, at: datetime } WITH { time: event(at) }",
	);
	db.admin("CREATE DEFERRED VIEW app::cost { id: int32, usd: Option(int64) } AS { \
		 FROM app::level \
		 INNER LOOKUP { FROM app::pool } AS info USING (pair, info.pair) and (pool, info.pool) \
		 WITH { emit: false, forget: { left: 10s } } \
		 MAP { id, usd: info_fee } }");
	db.command("INSERT app::pool [{ pool: 'p1', pair: 'x', fee: 5 }, { pool: 'p1', pair: 'y', fee: 7 }]");
	let entries = db.row_count("FROM app::tokens");
	assert_eq!(entries, 3, "precondition: p1, x and y are interned");

	for (id, pool, pair) in [(1, "p1", "x"), (2, "p1", "y"), (3, "p1", "nope"), (4, "x", "p1"), (5, "q9", "x")] {
		db.command(&format!(
			r#"INSERT app::level [{{ id: {id}, pool: '{pool}', pair: '{pair}', at: "{T0}" }}]"#
		));
	}
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(
		cost_rows(&db),
		vec![(1, Some(5)), (2, Some(7))],
		"only exact (pool, pair) partitions match; swapped keys and unknown values match nothing"
	);
	assert_eq!(db.row_count("FROM app::tokens"), entries, "the lookup must never intern a left value");
}

#[test]
fn a_lookup_keyed_on_an_extend_computed_over_dictionary_columns_registers_and_matches() {
	// Without the computed key typed as its decoded value, registration rejects the lookup and the view stays
	// empty.
	let db = memory_db();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE DICTIONARY app::tokens FOR utf8 AS uint32");
	db.admin(
		"CREATE TABLE app::price { k: utf8 with { dictionary: app::tokens }, v: int64 } WITH { partition: { by: { dictionary::id(k) } } }",
	);
	db.admin(
		"CREATE TABLE app::level { id: int32, a: utf8 with { dictionary: app::tokens }, b: Option(utf8) with { dictionary: app::tokens }, at: datetime } \
		 WITH { time: event(at) }",
	);
	db.admin("CREATE DEFERRED VIEW app::cost { id: int32, usd: Option(int64) } AS { \
		 FROM app::level \
		 EXTEND { k: if is::none(b) { a } else { b } } \
		 LEFT LOOKUP { FROM app::price } AS p USING (k, p.k) WITH { emit: false } \
		 MAP { id, usd: p_v } }");
	db.command("INSERT app::price [{ k: 'x', v: 5 }, { k: 'y', v: 7 }]");

	db.command(&format!(r#"INSERT app::level [{{ id: 1, a: 'x', b: none, at: "{T0}" }}]"#));
	db.command(&format!(r#"INSERT app::level [{{ id: 2, a: 'x', b: 'y', at: "{T0}" }}]"#));
	db.command(&format!(r#"INSERT app::level [{{ id: 3, a: 'x', b: 'nope', at: "{T0}" }}]"#));
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(
		cost_rows(&db),
		vec![(1, Some(5)), (2, Some(7)), (3, None)],
		"the computed key must pick b when present, else a, and match by value across the dictionary"
	);
}

#[test]
fn a_lagging_producer_holds_the_lookup_then_the_price_its_commit_made_comes_out() {
	// S5 and LT3 view form: reading at S finds nothing and at latest finds 20, so only the MD25 read gives 10.
	let db = memory_db();
	set_gate("lt3", false);
	create_level(&db);
	create_price_view(&db, "APPLY gated_pass_through { gate: 'lt3' }");
	create_cost(&db, "INNER");
	db.await_all_flows_advancing(SETTLE);

	put_price(&db, "src", "a", 10);
	assert!(
		db.poll_until(|| gate("lt3").entered.then_some(()), SETTLE).is_some(),
		"the producer never started its step"
	);
	insert_level(&db, 1, "a", T0);
	assert_eq!(
		db.await_row_count_advancing("FROM app::cost", 1, HELD),
		0,
		"the lookup ran before its producer completed the source it needs"
	);

	set_price(&db, "src", "a", 20);
	set_gate("lt3", true);
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(db.row_count("FROM app::price"), 1, "precondition: one row per key in the looked-up view");
	assert_eq!(cost_rows(&db), vec![(1, Some(10))], "the left row must pair with the commit made for its source");

	insert_level(&db, 2, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(cost_rows(&db), vec![(1, Some(10)), (2, Some(20))]);
}

#[test]
fn a_looked_up_view_with_a_backlog_pairs_each_left_row_with_its_own_price() {
	// A producer that folds prices 10 and 20 into one commit leaves no commit for level 1's source, so it misses
	// 10.
	let db = memory_db();
	set_gate("backlog", false);
	create_level(&db);
	create_price_view(&db, "APPLY gated_pass_through { gate: 'backlog' }");
	create_cost(&db, "INNER");
	db.await_all_flows_advancing(SETTLE);

	put_price(&db, "src", "z", 1);
	assert!(
		db.poll_until(|| gate("backlog").entered.then_some(()), SETTLE).is_some(),
		"the producer never started the step that holds the backlog"
	);
	put_price(&db, "src", "a", 10);
	insert_level(&db, 1, "a", T0);
	set_price(&db, "src", "a", 20);
	insert_level(&db, 2, "a", T0);
	set_gate("backlog", true);
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(db.row_count("FROM app::price"), 2, "precondition: one row per key in the looked-up view");
	assert_eq!(
		cost_rows(&db),
		vec![(1, Some(10)), (2, Some(20))],
		"each left row must pair with the price committed at or below its own source"
	);
}

#[test]
fn a_right_change_alone_on_a_looked_up_view_emits_nothing() {
	// LT5 view form: a price row change must cost the lookup flow no output (MG1).
	let db = memory_db();
	create_level(&db);
	create_price_view(&db, "MAP { k, v }");
	create_cost(&db, "INNER");
	create_total(&db);
	put_price(&db, "src", "a", 10);
	db.await_all_flows_advancing(SETTLE);
	insert_level(&db, 1, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(cost_rows(&db), vec![(1, Some(10))]);
	assert_eq!(total(&db), Some(10));

	for v in 11..=15 {
		set_price(&db, "src", "a", v);
	}
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(cost_rows(&db), vec![(1, Some(10))], "a right-side change alone must produce no output");
	assert_eq!(total(&db), Some(10), "no retraction or re-emission may reach the aggregate");
}

#[test]
fn a_removed_left_row_retracts_exactly_the_view_row_it_published() {
	// LT4 end to end: a retraction built from the newest price instead of the stored version drifts the total.
	let db = memory_db();
	create_level(&db);
	create_price_view(&db, "MAP { k, v }");
	create_total(&db);
	put_price(&db, "src", "a", 10);
	db.await_all_flows_advancing(SETTLE);
	insert_level(&db, 1, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	set_price(&db, "src", "a", 30);
	db.await_all_flows_advancing(SETTLE);
	insert_level(&db, 2, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(total(&db), Some(40));

	db.command("DELETE app::level FILTER { id == 1 }");
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(await_total(&db, 30), Some(30), "retracting 30 instead of the published 10 would leave 10");
}

#[test]
fn the_lookup_lease_moves_past_the_read_versions_of_forgotten_left_rows() {
	// LT11: once a left row is forgotten its read version must stop holding GC, otherwise the lease pins it
	// forever.
	let db = memory_db();
	create_level(&db);
	create_price_table(&db);
	create_cost(&db, "INNER");
	put_price(&db, "price", "a", 10);
	insert_level(&db, 1, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	let first = db.engine().current_version().expect("current version");
	let leases = db.engine().multi().leases().clone();
	assert!(
		leases.active_min().is_some_and(|lease| lease <= first),
		"precondition: the lookup holds a lease at or below its first read, got {:?}",
		leases.active_min()
	);

	insert_level(&db, 2, "a", "2026-01-01T00:01:00Z");
	insert_level(&db, 3, "a", "2026-01-01T00:02:00Z");
	db.await_all_flows_advancing(SETTLE);

	let moved = db.poll_until(|| leases.active_min().filter(|lease| *lease > first), SETTLE);
	assert!(
		moved.is_some(),
		"the lease must move above {first:?} once row 1 was forgotten, still at {:?}",
		leases.active_min()
	);
}

fn force_gc_and_flush(db: &TestDb) -> CommitVersion {
	let engine = db.engine().clone();
	let store = match engine.multi_owned().store() {
		MultiStore::Standard(store) => store.clone(),
	};
	let plane = LifecyclePlane::new(Arc::new(EngineFloors::new(engine.clone())), engine.version_epoch().clone());
	let mut gc = HistoricalGcTask::new(store.clone(), plane, engine.clock().clone(), Arc::new(engine.catalog()));
	while gc.run_slice().is_yielded() {}
	store.flush_pending_blocking();
	engine.multi().leases().active_min().unwrap_or(CommitVersion(u64::MAX)).min(engine.query_done_until())
}

#[test]
fn a_retraction_after_gc_and_flush_equals_the_published_row() {
	// LT9 (MD29): even after GC and flush past the published read, the retraction must carry the published price.
	let (config, _guard) = SqliteConfig::in_memory();
	let db = TestDb::builder()
		.running_clock()
		.with_flow(|f| f.register_operator::<GatedPassThrough>())
		.sqlite(config);
	create_level(&db);
	create_price_view(&db, "MAP { k, v }");
	create_total(&db);
	put_price(&db, "src", "a", 10);
	db.await_all_flows_advancing(SETTLE);
	insert_level(&db, 1, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	let published = db.engine().current_version().expect("current version");
	assert_eq!(total(&db), Some(10));

	for v in 11..=15 {
		set_price(&db, "src", "a", v);
		db.await_all_flows_advancing(SETTLE);
	}
	insert_level(&db, 2, "a", T0);
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(total(&db), Some(25), "row 2 reads the newest price, 15");

	let cutoff = force_gc_and_flush(&db);
	assert!(cutoff > published, "precondition: gc ran past the read of row 1, got {cutoff:?} vs {published:?}");

	db.command("DELETE app::level FILTER { id == 1 }");
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(
		await_total(&db, 15),
		Some(15),
		"the retraction of row 1 must carry 10, the price it was published with"
	);
}
