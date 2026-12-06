// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{ConfigKey, Value, WithSubsystem, embedded, testing::db::TestDb, value::value::duration::Duration};
use reifydb_test_harness::assert::column_values;

use crate::flow::state::{await_state_keys, state_keys};

const TIMEOUT: Duration = Duration::from_seconds_const(15);

const ANCHORED_KEYS: &str = "from system::metric::flow::state::current
	filter { keyspace == 'JOIN_ROW_FORGET' }";

const LEFT_ROWS: &str = "from system::metric::flow::state::current
	filter { keyspace == 'JOIN_LEFT' }";

const RIGHT_ROWS: &str = "from system::metric::flow::state::current
	filter { keyspace == 'JOIN_RIGHT' }";

const SURFACE: &str = "from system::metric::flow::state::current";

fn setup() -> TestDb {
	TestDb::from(
		embedded::memory()
			.with_flow(|f| f)
			.with_config(ConfigKey::MetricsFlushInterval, Value::duration_milliseconds(10))
			.with_config(ConfigKey::MetricsSampleInterval, Value::duration_milliseconds(20))
			.build()
			.expect("build memory db with flow and a fast metrics cadence"),
	)
}

fn sealing_left_join(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::lhs { id: int32, k: int32, lv: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE TABLE app::rhs { id: int32, k: int32, rv: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::j { k: int32, lv: int32, rv: Option(int32) } AS {
			FROM app::lhs
				| left join { from app::rhs } as r using (k, r.k)
					with { forget: { left: 1s, right: 1s } }
				| map { k: k, lv: lv, rv: r_rv }
		}"#);
}

fn unsealed_left_join(db: &TestDb) {
	db.admin("CREATE NAMESPACE keep");
	db.admin("CREATE TABLE keep::lhs { id: int32, k: int32, lv: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE TABLE keep::rhs { id: int32, k: int32, rv: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW keep::j { k: int32, lv: int32, rv: Option(int32) } AS {
			FROM keep::lhs
				| left join { from keep::rhs } as r using (k, r.k)
				| map { k: k, lv: lv, rv: r_rv }
		}"#);
}

fn fill_one_pair(db: &TestDb) {
	// Each side must hold exactly the one row it was given, so the key count is what a live pair is measured by.
	db.command(r#"INSERT app::lhs [{ id: 1, k: 1, lv: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.command(r#"INSERT app::rhs [{ id: 2, k: 1, rv: 7, ts: "2026-01-01T00:00:00.500Z" }]"#);
	db.await_row_count("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);
	await_state_keys(db, LEFT_ROWS, 1, TIMEOUT);
	await_state_keys(db, RIGHT_ROWS, 1, TIMEOUT);
	await_state_keys(db, ANCHORED_KEYS, 2, TIMEOUT);
}

fn advance_to(db: &TestDb, at: &str) {
	db.admin(&format!("call storage::advance(app::lhs, cast('{at}', datetime))"));
	db.admin(&format!("call storage::advance(app::rhs, cast('{at}', datetime))"));
	db.await_all_flows(TIMEOUT);
}

fn advance_past_the_seal(db: &TestDb) {
	advance_to(db, "2026-01-01T00:01:00Z");
}

fn aggregate_fed_left_join(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::lraw { id: int32, k: int32, lv: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE DEFERRED VIEW app::lhs { k: int32, lv: int32 } AS { FROM app::lraw | aggregate { lv: math::max(lv) } by { k } }");
	db.admin("CREATE TABLE app::rhs { id: int32, k: int32, rv: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::j { k: int32, lv: int32, rv: Option(int32) } AS {
			FROM app::lhs
				| left join { from app::rhs } as r using (k, r.k)
					with { forget: { left: 1s, right: 1s } }
				| map { k: k, lv: lv, rv: r_rv }
		}"#);
}

fn fill_one_aggregate_pair(db: &TestDb) {
	db.command(r#"INSERT app::lraw [{ id: 1, k: 1, lv: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.command(r#"INSERT app::rhs [{ id: 2, k: 1, rv: 7, ts: "2026-01-01T00:00:00.500Z" }]"#);
	db.await_row_count("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);
	await_state_keys(db, LEFT_ROWS, 1, TIMEOUT);
	await_state_keys(db, RIGHT_ROWS, 1, TIMEOUT);
	await_state_keys(db, ANCHORED_KEYS, 2, TIMEOUT);
}

fn advance_aggregate_past_the_seal(db: &TestDb) {
	db.admin("call storage::advance(app::lraw, cast('2026-01-01T00:01:00Z', datetime))");
	db.admin("call storage::advance(app::rhs, cast('2026-01-01T00:01:00Z', datetime))");
	db.await_all_flows(TIMEOUT);
}

fn join_operator(db: &TestDb) -> u64 {
	let rql = "FROM system::flow::operators FILTER { kind == 'Join' } MAP { id }";
	let frames = db.query(rql);
	let values = column_values(frames.first().expect("system::flow::operators returned no frame"), "id");
	match values.as_slice() {
		[Value::Uint64(id)] => *id,
		other => panic!("expected exactly one join operator, found {other:?}"),
	}
}

fn state_of(operator: u64) -> String {
	format!("from system::metric::flow::state::current filter {{ operator_id == {operator} }}")
}

fn per_key_state_of(operator: u64) -> String {
	// The schema and the counters are the operator's own bookkeeping, so every other keyspace is per join key.
	format!(
		"{} filter {{ keyspace != 'JOIN_SCHEMA' and keyspace != 'NODE_COUNTER' and keyspace != 'SEAL_LEDGER' }}",
		state_of(operator)
	)
}

fn assert_only_bounded_bookkeeping_survives(db: &TestDb, operator: u64, schemas: u64) {
	// Each survivor is bounded per operator or per side; anything per row or per key here would grow forever.
	let frames = db.query(&state_of(operator));
	let frame = frames.first().expect("a sealed operator must still report its bookkeeping");

	assert_eq!(
		column_values(frame, "keyspace"),
		vec![
			Value::Utf8("JOIN_SCHEMA".to_string()),
			Value::Utf8("NODE_COUNTER".to_string()),
			Value::Utf8("SEAL_LEDGER".to_string()),
		],
		"the schema names each side's row shape, the counter keeps row numbers unique; surface now: {:?}",
		db.query(&state_of(operator))
	);
	assert_eq!(
		column_values(frame, "keys"),
		vec![Value::Uint64(schemas), Value::Uint64(1), Value::Uint64(1)],
		"one schema per side that saw rows and one row number counter, never a key per row; surface now: {:?}",
		db.query(&state_of(operator))
	);
}

fn view_rv(db: &TestDb, filter: &str) -> Vec<Value> {
	let frames = db.query(&format!("FROM app::j FILTER {{ {filter} }} MAP {{ rv }}"));
	match frames.first() {
		Some(frame) => column_values(frame, "rv"),
		None => Vec::new(),
	}
}

#[test]
fn a_live_pair_reports_both_sides_and_an_anchor_arming_each_of_them() {
	// An anchor is keyed by side and row, so a shared count would hide one side's row never arming at all.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);

	assert_eq!(state_keys(&db, LEFT_ROWS), 1, "the left row must be held; surface now: {:?}", db.query(SURFACE));
	assert_eq!(state_keys(&db, RIGHT_ROWS), 1, "the right row must be held; surface now: {:?}", db.query(SURFACE));
	assert_eq!(
		state_keys(&db, ANCHORED_KEYS),
		2,
		"and each side's row must arm an anchor of its own; surface now: {:?}",
		db.query(SURFACE)
	);
}

#[test]
fn a_sealed_pair_leaves_the_join_operator_holding_nothing_per_key() {
	// Freeing the anchor but keeping the row, the mapping or the group leaks one of each per join key.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);
	let operator = join_operator(&db);
	let per_key = per_key_state_of(operator);
	assert!(
		state_keys(&db, &per_key) > 0,
		"precondition: live rows must report state; surface now: {:?}",
		db.query(SURFACE)
	);

	advance_past_the_seal(&db);

	let remaining = await_state_keys(&db, &per_key, 0, TIMEOUT);
	assert_eq!(
		remaining,
		0,
		"a fully sealed join must hold nothing in any per-key keyspace; surface now: {:?}",
		db.query(&state_of(operator))
	);
	assert_only_bounded_bookkeeping_survives(&db, operator, 2);
}

#[test]
fn the_forgotten_pairs_published_row_survives() {
	// Reclamation must be silent, so freeing state must never retract what the view published.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);

	advance_past_the_seal(&db);
	await_state_keys(&db, ANCHORED_KEYS, 0, TIMEOUT);

	assert_eq!(
		db.row_count("FROM app::j FILTER { rv == 7 }"),
		1,
		"forgetting the state behind a sealed pair must not remove the row it published"
	);
	assert_eq!(db.row_count("FROM app::j"), 1, "and the view holds exactly what the seal left it");
}

#[test]
fn a_row_still_inside_its_forget_keeps_its_state_through_a_forget_pass() {
	// A forget pass that ran on arrival order rather than due time would take live rows with it.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);

	db.command(r#"INSERT app::lhs [{ id: 3, k: 9, lv: 1, ts: "2026-01-01T00:01:00Z" }]"#);
	advance_past_the_seal(&db);

	let survivors = await_state_keys(&db, ANCHORED_KEYS, 1, TIMEOUT);
	assert_eq!(
		survivors,
		1,
		"the two sealed rows must be forgotten and the newest one spared; surface now: {:?}",
		db.query(SURFACE)
	);
}

#[test]
fn an_updated_left_row_pushes_its_seal_out_and_outlives_the_tick_that_sealed_its_partner() {
	// The anchor must follow the row's newest event time, or an actively updated row is forgotten mid-life.
	let db = setup();
	aggregate_fed_left_join(&db);
	fill_one_aggregate_pair(&db);

	db.command(r#"INSERT app::lraw [{ id: 3, k: 1, lv: 50, ts: "2026-01-01T00:02:00Z" }]"#);
	advance_aggregate_past_the_seal(&db);

	assert_eq!(
		await_state_keys(&db, RIGHT_ROWS, 0, TIMEOUT),
		0,
		"precondition: the right row's own seal fell due on this tick; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(
		state_keys(&db, LEFT_ROWS),
		1,
		"the re-armed left row must outlive the tick that sealed the right row; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(
		state_keys(&db, ANCHORED_KEYS),
		1,
		"and the key must keep the anchor the update pushed out; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(db.row_count("FROM app::j FILTER { lv == 50 }"), 1, "and the update must have reached the view");
}

#[test]
fn a_mutation_after_the_seal_leaves_the_published_row_where_the_seal_found_it() {
	// A sealed row's mapping is gone, so the post must land as a fresh row and never overwrite the immutable one.
	let db = setup();
	aggregate_fed_left_join(&db);
	fill_one_aggregate_pair(&db);
	advance_aggregate_past_the_seal(&db);
	await_state_keys(&db, ANCHORED_KEYS, 0, TIMEOUT);

	db.command(r#"INSERT app::lraw [{ id: 3, k: 1, lv: 99, ts: "2026-01-01T00:03:00Z" }]"#);
	db.await_all_flows(TIMEOUT);

	assert_eq!(db.row_count("FROM app::j FILTER { lv == 99 }"), 1, "the post of a sealed row lands as a fresh row");
	assert_eq!(
		db.row_count("FROM app::j FILTER { lv == 5 }"),
		1,
		"and the sealed row keeps the value it was sealed on"
	);
	assert_eq!(db.row_count("FROM app::j"), 2, "the immutable row and the fresh post, nothing more");
}

#[test]
fn a_delete_after_the_seal_cannot_withdraw_the_published_row() {
	// The remove path is lookup-only, so a sealed row's deletion resolves nothing and the view keeps it.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);
	advance_past_the_seal(&db);
	await_state_keys(&db, ANCHORED_KEYS, 0, TIMEOUT);

	db.command("DELETE app::lhs FILTER { id == 1 }");
	db.await_all_flows(TIMEOUT);

	assert_eq!(db.row_count("FROM app::lhs FILTER { id == 1 }"), 0, "precondition: the source row is gone");
	assert_eq!(
		db.row_count("FROM app::j FILTER { rv == 7 }"),
		1,
		"a sealed row cannot be withdrawn: the view outlives the source row it was built from"
	);
	assert_eq!(db.row_count("FROM app::j"), 1, "and the view holds exactly what the seal left it");
}

#[test]
fn a_delete_after_the_seal_frees_no_further_state() {
	// A delete that resolved anything after the seal would be forgetting state the forget pass already took.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);
	let operator = join_operator(&db);
	let per_key = per_key_state_of(operator);
	advance_past_the_seal(&db);
	await_state_keys(&db, &per_key, 0, TIMEOUT);

	db.command("DELETE app::lhs FILTER { id == 1 }");
	db.await_all_flows(TIMEOUT);

	assert_eq!(
		state_keys(&db, &per_key),
		0,
		"a sealed join must stay empty through a delete it cannot translate; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_only_bounded_bookkeeping_survives(&db, operator, 2);
}

#[test]
fn a_row_inserted_after_the_seal_arms_its_own_state_and_publishes_its_own_row() {
	// A fresh source row must never land on a sealed row's output row, which is immutable and unreachable.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);
	advance_past_the_seal(&db);
	await_state_keys(&db, ANCHORED_KEYS, 0, TIMEOUT);

	db.command(r#"INSERT app::lhs [{ id: 9, k: 4, lv: 11, ts: "2026-01-01T00:02:00Z" }]"#);
	db.await_row_count("FROM app::j", 2, TIMEOUT);

	assert_eq!(await_state_keys(&db, ANCHORED_KEYS, 1, TIMEOUT), 1, "the new row arms a seal of its own");
	assert_eq!(db.row_count("FROM app::j FILTER { lv == 11 }"), 1, "and publishes its own row");
	assert_eq!(db.row_count("FROM app::j FILTER { rv == 7 }"), 1, "without disturbing the immutable row");
}

#[test]
fn removing_a_source_row_before_its_seal_takes_its_state_and_its_published_row() {
	// The remove path forgets inline, so the anchor must come down with the row or it outlives it.
	let db = setup();
	sealing_left_join(&db);
	fill_one_pair(&db);

	db.command("DELETE app::lhs FILTER { id == 1 }");
	db.await_all_flows(TIMEOUT);

	assert_eq!(
		await_state_keys(&db, LEFT_ROWS, 0, TIMEOUT),
		0,
		"the removed left row must take its own state with it; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(
		state_keys(&db, RIGHT_ROWS),
		1,
		"only the surviving right row may still be held; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(db.row_count("FROM app::j"), 0, "and the removed left row must take the joined row with it");
}

#[test]
fn a_right_side_match_never_extends_the_left_rows_anchor() {
	// A match is not a write to the left row, so a match that re-armed it would keep a joined row alive forever.
	let db = setup();
	sealing_left_join(&db);
	db.command(r#"INSERT app::lhs [{ id: 1, k: 1, lv: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.command(r#"INSERT app::rhs [{ id: 2, k: 1, rv: 7, ts: "2026-01-01T00:00:10.000Z" }]"#);
	db.await_row_count("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);
	await_state_keys(&db, LEFT_ROWS, 1, TIMEOUT);
	await_state_keys(&db, RIGHT_ROWS, 1, TIMEOUT);

	advance_to(&db, "2026-01-01T00:00:05Z");

	assert_eq!(
		await_state_keys(&db, LEFT_ROWS, 0, TIMEOUT),
		0,
		"the left anchor must still name the left row's own write one second in; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(
		state_keys(&db, RIGHT_ROWS),
		1,
		"and the right row, armed ten seconds in, must be untouched; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(db.row_count("FROM app::j FILTER { rv == 7 }"), 1, "and the joined row it published is immutable");
}

#[test]
fn an_unmatched_left_row_publishes_none_on_the_right_and_seals_like_any_other() {
	// A left join's unmatched row is a published row like any other, so it must arm and forget the same way.
	let db = setup();
	sealing_left_join(&db);
	db.command(r#"INSERT app::lhs [{ id: 1, k: 1, lv: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.await_row_count("FROM app::j", 1, TIMEOUT);
	await_state_keys(&db, LEFT_ROWS, 1, TIMEOUT);
	await_state_keys(&db, ANCHORED_KEYS, 1, TIMEOUT);
	let operator = join_operator(&db);
	assert!(
		matches!(view_rv(&db, "lv == 5").as_slice(), [Value::None { .. }]),
		"precondition: an unmatched left row publishes none on the right, found {:?}",
		view_rv(&db, "lv == 5")
	);

	advance_past_the_seal(&db);

	assert_eq!(
		await_state_keys(&db, &per_key_state_of(operator), 0, TIMEOUT),
		0,
		"an unmatched left row must be forgotten exactly like a matched one; surface now: {:?}",
		db.query(&state_of(operator))
	);
	assert_eq!(
		db.row_count("FROM app::j FILTER { lv == 5 }"),
		1,
		"and the row it published must survive the forget pass"
	);
	assert_only_bounded_bookkeeping_survives(&db, operator, 1);
}

#[test]
fn a_right_row_arriving_after_the_left_seal_cannot_fill_in_the_published_none() {
	// The sealed left row is gone from state, so a late match has nothing to join against and must publish nothing.
	let db = setup();
	sealing_left_join(&db);
	db.command(r#"INSERT app::lhs [{ id: 1, k: 1, lv: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.await_row_count("FROM app::j", 1, TIMEOUT);
	await_state_keys(&db, ANCHORED_KEYS, 1, TIMEOUT);
	advance_past_the_seal(&db);
	await_state_keys(&db, ANCHORED_KEYS, 0, TIMEOUT);

	db.command(r#"INSERT app::rhs [{ id: 2, k: 1, rv: 7, ts: "2026-01-01T00:02:00Z" }]"#);
	db.await_all_flows(TIMEOUT);

	assert!(
		matches!(view_rv(&db, "lv == 5").as_slice(), [Value::None { .. }]),
		"the sealed row is immutable with none on the right and a late match must not fill it in, found {:?}",
		view_rv(&db, "lv == 5")
	);
	assert_eq!(db.row_count("FROM app::j"), 1, "and a late right row alone must publish nothing of its own");
}

#[test]
fn a_left_join_without_a_seal_keeps_every_row_addressable_forever() {
	// Arming unconditionally would forget joins that never asked to seal, silently making their rows immutable.
	let db = setup();
	unsealed_left_join(&db);
	db.command(r#"INSERT keep::lhs [{ id: 1, k: 1, lv: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.command(r#"INSERT keep::rhs [{ id: 2, k: 1, rv: 7, ts: "2026-01-01T00:00:00.500Z" }]"#);
	db.await_row_count("FROM keep::j FILTER { rv == 7 }", 1, TIMEOUT);

	db.admin("call storage::advance(keep::lhs, cast('2026-01-01T00:01:00Z', datetime))");
	db.admin("call storage::advance(keep::rhs, cast('2026-01-01T00:01:00Z', datetime))");
	db.await_all_flows(TIMEOUT);
	db.command(r#"UPDATE keep::lhs { lv: 50 } FILTER { id == 1 }"#);
	db.await_all_flows(TIMEOUT);

	assert_eq!(
		await_state_keys(&db, LEFT_ROWS, 1, TIMEOUT),
		1,
		"an unsealed join must keep its left row addressable; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(
		state_keys(&db, ANCHORED_KEYS),
		0,
		"an unsealed join arms nothing; surface now: {:?}",
		db.query(SURFACE)
	);
	assert_eq!(db.row_count("FROM keep::j FILTER { lv == 50 }"), 1, "and its rows stay updatable indefinitely");
}
