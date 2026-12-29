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

fn snapshot_left_join(db: &TestDb, tail: &str) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::lhs { id: int32, k: int32, lv: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE TABLE app::rhs { id: int32, k: int32, rv: int32, ts: datetime } with { time: event(ts) }");
	db.admin(&format!(r#"CREATE DEFERRED VIEW app::j {{ k: int32, lv: int32, rv: Option(int32) }} AS {{
			FROM app::lhs
				| left join {{ from app::rhs }} as r using (k, r.k)
					with {{ forget: {{ left: 1s }}, emit: false }}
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
fn a_left_row_publishes_against_every_right_row_that_was_already_there() {
	// The snapshot is taken at the left row's write, so it must see the whole right side as it stood then.
	let db = setup();
	snapshot_left_join(&db, "");
	insert_right_a(&db);
	insert_right_b(&db);
	db.await_all_flows_advancing(TIMEOUT);
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j", 2, TIMEOUT);

	assert_eq!(db.row_count("FROM app::j FILTER { rv == 7 }"), 1, "the older right row must be joined");
	assert_eq!(db.row_count("FROM app::j FILTER { rv == 8 }"), 1, "and so must the newer one");
	assert_eq!(
		await_state_keys(&db, PUBLISHED, 1, TIMEOUT),
		1,
		"the ledger holds one key per left row, whatever that row published; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(
		await_state_keys(&db, PIN, 2, TIMEOUT),
		2,
		"and pin the version each pair was published against; surface now: {:?}",
		surface(&db)
	);
}

#[test]
fn a_right_row_arriving_after_the_left_row_never_reaches_it() {
	// A snapshot join pins the left row's view of the right side, so a later arrival must not revise it.
	let db = setup();
	snapshot_left_join(&db, "");
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j", 1, TIMEOUT);
	assert!(
		matches!(view_rv(&db).as_slice(), [Value::None { .. }]),
		"precondition: a left row that saw an empty right side publishes none, found {:?}",
		view_rv(&db)
	);

	insert_right_a(&db);
	insert_right_b(&db);
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(db.row_count("FROM app::j"), 1, "a later right row must not add a row to a pinned left row");
	assert!(
		matches!(view_rv(&db).as_slice(), [Value::None { .. }]),
		"and must not fill in the none it was published with, found {:?}",
		view_rv(&db)
	);
}

#[test]
fn changing_a_right_row_after_publication_leaves_the_published_row_alone() {
	// The published row names a version, so following the right side's later edits would break the snapshot.
	let db = setup();
	snapshot_left_join(&db, "");
	insert_right_a(&db);
	db.await_all_flows_advancing(TIMEOUT);
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);

	db.command(r#"UPDATE app::rhs { rv: 70 } FILTER { id == 2 }"#);
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(db.row_count("FROM app::rhs FILTER { rv == 70 }"), 1, "precondition: the source row did change");
	assert_eq!(
		db.row_count("FROM app::j FILTER { rv == 70 }"),
		0,
		"the new value must not reach the published row"
	);
	assert_eq!(db.row_count("FROM app::j FILTER { rv == 7 }"), 1, "which must still carry the version it read");
	assert_eq!(db.row_count("FROM app::j"), 1, "and the edit must not add a row either");
}

#[test]
fn withdrawing_a_left_row_retracts_what_it_published_not_what_the_right_side_holds_now() {
	// The filter drops a remove whose own content fails it, so retracting the wrong version strands the row
	// forever.
	let db = setup();
	snapshot_left_join(&db, PUBLISHED_VERSION_ONLY);
	insert_right_a(&db);
	db.await_all_flows_advancing(TIMEOUT);
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j FILTER { rv == 7 }", 1, TIMEOUT);
	assert_eq!(await_state_keys(&db, PUBLISHED, 1, TIMEOUT), 1, "precondition: the live pair must be recorded");

	db.command(r#"UPDATE app::rhs { rv: 70 } FILTER { id == 2 }"#);
	db.await_all_flows_advancing(TIMEOUT);
	db.command("DELETE app::lhs FILTER { id == 1 }");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.row_count("FROM app::j"),
		0,
		"the stashed version must let the withdrawal match the row that was published, leaving nothing behind"
	);
	assert_eq!(
		await_state_keys(&db, PIN, 0, TIMEOUT),
		0,
		"and the last reference must take the stashed copy with it; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(state_keys(&db, PUBLISHED), 0, "along with the ledger entry naming it");
}

#[test]
fn an_unmatched_left_row_is_recorded_without_pinning_anything() {
	// A none published against an empty right side has no version to hold, so pinning one would leak a copy per
	// row.
	let db = setup();
	snapshot_left_join(&db, "");
	insert_left(&db);
	db.await_row_count_advancing("FROM app::j", 1, TIMEOUT);

	assert_eq!(
		await_state_keys(&db, PUBLISHED, 1, TIMEOUT),
		1,
		"the unmatched row must still be recorded so it can be withdrawn; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(state_keys(&db, PIN), 0, "but nothing was read, so nothing may be pinned");
}

#[test]
fn a_sealed_left_row_takes_its_ledger_entry_and_spares_the_unsealed_right_side() {
	// The ledger is per left row, so a seal that spared it would trade a row leak for a bookkeeping leak.
	let db = setup();
	snapshot_left_join(&db, "");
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
		"the sealed left row must take its ledger entry with it; surface now: {:?}",
		surface(&db)
	);
	assert_eq!(state_keys(&db, PIN), 0, "and release the version it pinned");
	assert_eq!(state_keys(&db, LEFT), 0, "along with the left row itself");
	assert_eq!(
		await_state_keys(&db, RIGHT, 1, TIMEOUT),
		1,
		"while the right side, which snapshot forbids sealing, stays addressable; surface now: {:?}",
		surface(&db)
	);
	assert!(
		state_keys(&db, State::PerGroup(operator)) > 0,
		"so the key's group must outlive the left side that armed it; surface now: {:?}",
		surface_of(&db, operator)
	);
	assert_eq!(db.row_count("FROM app::j FILTER { rv == 7 }"), 1, "and its published row is immutable in the view");
}
