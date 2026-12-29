// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{Value, model::key::operator::state::KeyspaceId, value::value::duration::Duration};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*};

use crate::flow::state::{State, await_state_keys, state_keys, surface, surface_of};

const TIMEOUT: Duration = Duration::from_seconds_const(15);

const ACCUMULATORS: State = State::Everywhere(KeyspaceId::ACCUMULATOR);

fn setup() -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f).memory()
}

fn window_operator(db: &TestDb) -> u64 {
	let rql = "FROM system::flow::operators FILTER { kind == 'Window' } MAP { id }";
	let result_sets = db.query(rql);
	let values = column_values(result_sets.first().expect("system::flow::operators returned no result set"), "id");
	match values.as_slice() {
		[Value::Uint64(id)] => *id,
		other => panic!("expected exactly one window operator, found {other:?}"),
	}
}

fn assert_only_bounded_bookkeeping_survives(db: &TestDb, operator: u64) {
	// Each of these is bounded per operator or per partition; anything per-window here would grow without end.
	assert_eq!(
		surface_of(db, operator),
		vec![("NODE_COUNTER", 1), ("SEAL_LEDGER", 1)],
		"one row number counter and one ledger row, but never a key per window"
	);
}

fn tumbling_window(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, total: int64 } AS {
			FROM app::t
				| window tumbling { total: math::sum(v) }
					with { duration: 1s, drop: 1s }
					by { g }
		}"#);
}

fn fill_first_window(db: &TestDb) {
	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
	db.command(r#"INSERT app::t [{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:00.500Z" }]"#);
	db.await_row_count_advancing("FROM app::w", 2, TIMEOUT);
	await_state_keys(db, ACCUMULATORS, 2, TIMEOUT);
}

fn advance_past_the_forget_pass(db: &TestDb) {
	db.admin("call storage::advance(app::t, cast('2026-01-01T00:01:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);
}

#[test]
fn a_live_window_reports_the_accumulator_holding_its_aggregate() {
	// Without a surface that sees live state, no later assertion about forgetting can mean anything.
	let db = setup();
	tumbling_window(&db);
	fill_first_window(&db);

	let live = state_keys(&db, ACCUMULATORS);

	assert_eq!(live, 2, "two open groups must each report an accumulator; surface now: {:?}", surface(&db));
}

#[test]
fn a_sealed_window_has_both_its_data_and_its_identity_forgotten() {
	// A sealed window is closed to everything, so sparing its identity would leave a reachable address per window.
	let db = setup();
	tumbling_window(&db);
	fill_first_window(&db);
	let operator = window_operator(&db);
	let per_window = State::PerGroup(operator);
	assert!(
		state_keys(&db, per_window) > 0,
		"precondition: open windows must report state; surface now: {:?}",
		surface(&db)
	);

	advance_past_the_forget_pass(&db);

	let remaining = await_state_keys(&db, ACCUMULATORS, 0, TIMEOUT);
	assert_eq!(
		remaining,
		0,
		"a sealed window's accumulator must not outlive the forget pass; surface now: {:?}",
		surface(&db)
	);

	let remaining = await_state_keys(&db, per_window, 0, TIMEOUT);
	assert_eq!(
		remaining,
		0,
		"a sealed window must keep neither its accumulator nor the mapping addressing it; surface now: {:?}",
		surface_of(&db, operator)
	);
	assert_only_bounded_bookkeeping_survives(&db, operator);
}

#[test]
fn the_sealed_windows_published_rows_survive_the_forget_pass() {
	// Reclamation must be silent, so freeing state must never retract what the view published.
	let db = setup();
	tumbling_window(&db);
	fill_first_window(&db);

	advance_past_the_forget_pass(&db);
	await_state_keys(&db, ACCUMULATORS, 0, TIMEOUT);

	assert_eq!(
		db.row_count("FROM app::w FILTER { total == 5 }"),
		1,
		"forgetting the state behind a sealed window must not remove the row it published"
	);
	assert_eq!(db.row_count("FROM app::w FILTER { total == 7 }"), 1);
}

#[test]
fn a_window_that_is_still_open_keeps_its_accumulator_through_a_forget_pass() {
	// A forget pass that ran on seal order rather than per group would take live state with it.
	let db = setup();
	tumbling_window(&db);
	fill_first_window(&db);

	db.command(r#"INSERT app::t [{ id: 3, g: 9, v: 1, ts: "2026-01-01T00:01:00Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);

	let survivors = await_state_keys(&db, ACCUMULATORS, 1, TIMEOUT);
	assert_eq!(
		survivors,
		1,
		"the two sealed groups must be forgotten and the open one spared; surface now: {:?}",
		surface(&db)
	);
}
