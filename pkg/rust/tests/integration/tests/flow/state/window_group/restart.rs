// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};

use crate::flow::state::window_group::{
	Kind, MEMBERS, SINGLES, SIZES, TIMEOUT, create_group, create_input, create_singles, group_dag, sink_view_below,
	sqlite_at, view_id, view_rows, window_nodes,
};

fn assert_members_equal_singles(db: &TestDb, kind: Kind, step: &str) {
	db.await_all_flows_advancing(TIMEOUT);
	for (member, single) in MEMBERS.iter().zip(SINGLES) {
		assert_eq!(
			view_rows(db, member),
			view_rows(db, single),
			"{kind:?} {step}: member {member} against single view {single}"
		);
	}
}

fn assert_child_order(db: &TestDb, kind: Kind, step: &str) {
	let dag = group_dag(db);
	let nodes = window_nodes(&dag);
	assert_eq!(nodes.len(), 1, "{kind:?} {step}: one window node");
	assert_eq!(nodes[0].outputs.len(), 3, "{kind:?} {step}: one child per member");
	for (i, child) in nodes[0].outputs.iter().enumerate() {
		assert_eq!(sink_view_below(&dag, *child), view_id(db, MEMBERS[i]), "{kind:?} {step}: child {i}");
	}
}

fn a_group_survives_a_restart(kind: Kind, tag: &str) -> Vec<String> {
	let mut four = Vec::new();
	temp_dir(|dir| {
		let path = dir.join(format!("{tag}.reifydb"));
		{
			let mut db = sqlite_at(&path);
			create_input(&db);
			create_singles(&db, kind, "");
			create_group(&db, kind, &SIZES, "");
			db.command(
				r#"INSERT app::t [
				{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
				{ id: 2, g: 1, v: 3, ts: "2026-01-01T00:00:01.200Z" },
				{ id: 3, g: 1, v: 2, ts: "2026-01-01T00:00:02.500Z" }
			]"#,
			);
			db.await_row_count_advancing("FROM app::g1", 3, TIMEOUT);
			db.await_row_count_advancing("FROM app::s1", 3, TIMEOUT);
			assert_members_equal_singles(&db, kind, "before the restart");
			assert_child_order(&db, kind, "before the restart");
			db.stop();
		}

		let mut db = sqlite_at(&path);
		assert_child_order(&db, kind, "after the restart");
		db.command(
			r#"INSERT app::t [
			{ id: 4, g: 1, v: 10, ts: "2026-01-01T00:00:04.100Z" },
			{ id: 5, g: 1, v: 20, ts: "2026-01-01T00:00:08.100Z" }
		]"#,
		);
		db.await_row_count_advancing("FROM app::g1", 5, TIMEOUT);
		db.await_row_count_advancing("FROM app::s1", 5, TIMEOUT);
		db.await_row_count_advancing("FROM app::g4", 3, TIMEOUT);
		db.await_row_count_advancing("FROM app::s4", 3, TIMEOUT);
		assert_members_equal_singles(&db, kind, "after the restart");
		let (one, two, rows) = (view_rows(&db, "g1"), view_rows(&db, "g2"), view_rows(&db, "g4"));
		assert_eq!(
			(one.len(), two.len(), rows.len()),
			(5, 4, 3),
			"{kind:?}: each member holds its own windows"
		);
		db.stop();
		four = rows;
		Ok(())
	})
	.unwrap();
	four
}

#[test]
fn a_built_in_group_survives_a_restart_with_each_child_fed_by_its_member() {
	// Members loaded in reverse order feed the 4s windows to the 1s view after a restart.
	a_group_survives_a_restart(Kind::BuiltIn, "group_restart_built_in");
}

#[test]
fn a_plain_sdk_group_survives_a_restart_with_each_child_fed_by_its_member() {
	// A member store rebuilt on the node id after a restart loses every window opened before it.
	a_group_survives_a_restart(Kind::Plain, "group_restart_plain");
}

#[test]
fn a_carry_group_still_carries_each_members_value_after_a_restart() {
	// A carry read back from another member's state id hands the 4s view the 1s running total.
	let four = a_group_survives_a_restart(Kind::Carry, "group_restart_carry");
	let carries = |total: i64, carried_in: i64| {
		let wanted = format!(r#"("total", Int64({total})), ("carried_in", Int64({carried_in}))"#);
		four.iter().filter(|row| row.contains(&wanted)).count()
	};
	assert_eq!(carries(10, 0), 1, "the 4s member opens [0s, 4s) with nothing carried in: {four:?}");
	assert_eq!(carries(10, 10), 1, "the 4s member carries 10 into [4s, 8s) across the restart: {four:?}");
	assert_eq!(carries(20, 20), 1, "the 4s member carries 10 + 10 into [8s, 12s): {four:?}");
}
