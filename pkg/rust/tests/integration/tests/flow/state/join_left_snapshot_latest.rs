// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{Value, model::key::operator::state::KeyspaceId, value::value::duration::Duration};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*};

use crate::flow::state::{State, await_state_keys, state_keys, surface, surface_of};

const TIMEOUT: Duration = Duration::from_seconds_const(15);

const LEFT: State = State::Everywhere(KeyspaceId::JOIN_LEFT);

const PUBLISHED: State = State::Everywhere(KeyspaceId::JOIN_PUBLISHED);

const PIN: State = State::Everywhere(KeyspaceId::JOIN_PIN);

const RIGHT: State = State::Everywhere(KeyspaceId::JOIN_RIGHT);

const PUBLISHED_VERSION_ONLY: &str = "| filter { rv == 7 }";

fn setup() -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f).memory()
}

fn snapshot_latest_left_join(db: &TestDb, tail: &str) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::lhs { id: int32, k: int32, lv: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE TABLE app::rhs { id: int32, k: int32, rv: int32, ts: datetime } with { time: event(ts) }");
	db.admin(&format!(r#"CREATE DEFERRED VIEW app::j {{ k: int32, lv: int32, rv: Option(int32) }} AS {{
			FROM app::lhs
				| left join {{ from app::rhs }} as r using (k, r.k)
					with {{ forget: {{ left: 1s }}, emit: false, latest: true }}
				| map {{ k: k, lv: lv, rv: r_rv }}
				{tail}
		}}"#));
}

fn snapshot_latest_left_join_with_right_forget(db: &TestDb, tail: &str) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::lhs { id: int32, k: int32, lv: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE TABLE app::rhs { id: int32, k: int32, rv: int32, ts: datetime } with { time: event(ts) }");
	db.admin(&format!(r#"CREATE DEFERRED VIEW app::j {{ k: int32, lv: int32, rv: Option(int32) }} AS {{
			FROM app::lhs
				| left join {{ from app::rhs }} as r using (k, r.k)
					with {{ forget: {{ left: 1h, right: 2s }}, emit: false, latest: true }}
				| map {{ k: k, lv: lv, rv: r_rv }}
				{tail}
		}}"#));
}

fn insert_left(db: &TestDb) {
	db.command(r#"INSERT app::lhs [{ id: 1, k: 1, lv: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
}

fn insert_right_a(db: &TestDb) {
	db.command(r#"INSERT app::rhs [{ id: 2, k: 1, rv: 7, ts: "2026-01-01T00:00:00.100Z" }]"#);
}

fn insert_right_b(db: &TestDb) {
	db.command(r#"INSERT app::rhs [{ id: 3, k: 1, rv: 8, ts: "2026-01-01T00:00:00.200Z" }]"#);
}

fn insert_right_b_later(db: &TestDb) {
	db.command(r#"INSERT app::rhs [{ id: 3, k: 1, rv: 8, ts: "2026-01-01T00:00:04.000Z" }]"#);
}

fn advance_past_both_right_seals(db: &TestDb) {
	db.admin("call storage::advance(app::lhs, cast('2026-01-01T00:00:10Z', datetime))");
	db.admin("call storage::advance(app::rhs, cast('2026-01-01T00:00:10Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);
}

fn advance_past_the_seal(db: &TestDb) {
	db.admin("call storage::advance(app::lhs, cast('2026-01-01T00:01:00Z', datetime))");
	db.admin("call storage::advance(app::rhs, cast('2026-01-01T00:01:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);
}

fn join_operator(db: &TestDb) -> u64 {
	let rql = "FROM system::flow::operators FILTER { kind == 'Join' } MAP { id }";
	let result_sets = db.query(rql);
	let values = column_values(result_sets.first().expect("system::flow::operators returned no result set"), "id");
	match values.as_slice() {
		[Value::Uint64(id)] => *id,
		other => panic!("expected exactly one join operator, found {other:?}"),
	}
}

fn view_rv(db: &TestDb) -> Vec<Value> {
	let result_sets = db.query("FROM app::j MAP { rv }");
	match result_sets.first() {
		Some(result_set) => column_values(result_set, "rv"),
		None => Vec::new(),
	}
}

#[test]
fn the_left_side_is_never_stored() {
	// Nothing ever reads a left row back here, so holding one would cost a copy of the whole left input.
	let db = setup();
	snapshot_latest_left_join(&db, "");
	insert_right_a(&db);
	db.await_all_flows_advancing(TIMEOUT);
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);

	assert_eq!(
		await_state_keys(&db, PUBLISHED, 1, TIMEOUT),
		1,
		"precondition: the pair must be recorded; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(
		state_keys(&db, LEFT),
		0,
		"a snapshot latest join must keep no left state at all; surface now: {:?}",
		surface(&db)
	);
}

#[test]
fn a_left_row_joins_only_the_newest_right_row_and_keeps_it_through_the_seal() {
	// A sealed right row stashes its bytes into the pin, so the pair it published must outlive the row itself.
	let db = setup();
	snapshot_latest_left_join_with_right_forget(&db, "");
	insert_right_a(&db);
	insert_right_b_later(&db);
	db.await_all_flows_advancing(TIMEOUT);
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j", 1, TIMEOUT);

	assert!(
		matches!(view_rv(&db).as_slice(), [Value::Int32(8)]),
		"the left row must read the newest right row, not every one, found {:?}",
		view_rv(&db)
	);
	assert_eq!(
		await_state_keys(&db, RIGHT, 1, TIMEOUT),
		1,
		"only the row the left side read may be kept, or the right side grows per arrival; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(
		await_state_keys(&db, PUBLISHED, 1, TIMEOUT),
		1,
		"and the ledger must record the one pair, never one per right row"
	);
	assert_eq!(await_state_keys(&db, PIN, 1, TIMEOUT), 1, "pinning the single version it was published against");

	advance_past_both_right_seals(&db);

	assert_eq!(
		await_state_keys(&db, RIGHT, 0, TIMEOUT),
		0,
		"the sealed rows must be freed, or a snapshot join grows without bound; surface now: {:?}",
		surface(&db)
	);
	assert!(
		matches!(view_rv(&db).as_slice(), [Value::Int32(8)]),
		"while the pair keeps the bytes it published against, found {:?}",
		view_rv(&db)
	);
	assert_eq!(await_state_keys(&db, PIN, 1, TIMEOUT), 1, "which is exactly what the pin must still hold");
}

#[test]
fn a_right_row_arriving_after_the_left_row_never_reaches_it() {
	// A snapshot join pins the left row's view of the slot, so a later arrival must not revise it.
	let db = setup();
	snapshot_latest_left_join(&db, "");
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j", 1, TIMEOUT);
	assert!(
		matches!(view_rv(&db).as_slice(), [Value::None { .. }]),
		"precondition: a left row that saw an empty slot publishes none, found {:?}",
		view_rv(&db)
	);

	insert_right_a(&db);
	insert_right_b(&db);
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(db.row_count("FROM app::j"), 1, "filling the slot later must not add a row to a pinned left row");
	assert!(
		matches!(view_rv(&db).as_slice(), [Value::None { .. }]),
		"and must not fill in the none it was published with, found {:?}",
		view_rv(&db)
	);
}

#[test]
fn withdrawing_a_left_row_retracts_the_slot_version_it_published_against() {
	// The filter drops a remove whose own content fails it, so retracting the overwritten slot strands the row.
	let db = setup();
	snapshot_latest_left_join(&db, PUBLISHED_VERSION_ONLY);
	insert_right_a(&db);
	db.await_all_flows_advancing(TIMEOUT);
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);
	assert_eq!(await_state_keys(&db, PUBLISHED, 1, TIMEOUT), 1, "precondition: the live pair must be recorded");

	insert_right_b(&db);
	db.await_all_flows_advancing(TIMEOUT);
	assert_eq!(
		db.row_count("FROM app::j FILTER { rv == 7 }"),
		1,
		"precondition: the published row is still pinned"
	);

	db.command("DELETE app::lhs FILTER { id == 1 }");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(db.row_count("FROM app::j"), 0, "the withdrawal must match the overwritten version it published");
	assert_eq!(
		await_state_keys(&db, PIN, 0, TIMEOUT),
		0,
		"and the last reference must take the stashed copy with it; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(state_keys(&db, PUBLISHED), 0, "along with the ledger entry naming it");
}

#[test]
fn a_sealed_left_row_takes_its_ledger_entry_and_spares_the_unsealed_slot() {
	// The ledger is per left row, so a seal that spared it would trade a row leak for a bookkeeping leak.
	let db = setup();
	snapshot_latest_left_join(&db, "");
	insert_right_a(&db);
	db.await_all_flows_advancing(TIMEOUT);
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);
	let operator = join_operator(&db);
	assert_eq!(await_state_keys(&db, PUBLISHED, 1, TIMEOUT), 1, "precondition: the live pair must be recorded");

	advance_past_the_seal(&db);

	assert_eq!(
		await_state_keys(&db, PUBLISHED, 0, TIMEOUT),
		0,
		"the ledger entry is all the left row ever was, so the seal must take it; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(state_keys(&db, PIN), 0, "and release the version it pinned");
	assert_eq!(state_keys(&db, LEFT), 0, "with still no left row anywhere");
	assert_eq!(
		await_state_keys(&db, RIGHT, 1, TIMEOUT),
		1,
		"while the slot, which neither flag allows sealing, stays addressable; surface now: {:?}",
		surface(&db)
	);
	assert!(
		state_keys(&db, State::PerGroup(operator)) > 0,
		"so the key's group must outlive the left side that armed it; surface now: {:?}",
		surface_of(&db, operator)
	);
	assert_eq!(db.row_count("FROM app::j FILTER { rv == 7 }"), 1, "and its published row is immutable in the view");
}
