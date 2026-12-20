// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{db::TestDb, prelude::*};

use crate::flow::state::window_group::{
	Kind, MEMBERS, SINGLES, SIZES, TIMEOUT, create_group, create_input, create_singles, memory, view_rows,
};

fn assert_members_equal_singles(db: &TestDb, kind: Kind, step: &str) {
	db.await_all_flows_advancing(TIMEOUT);
	for (member, single) in MEMBERS.iter().zip(SINGLES) {
		assert_eq!(
			view_rows(db, member),
			view_rows(db, single),
			"{kind:?} after {step}: member {member} against single view {single}"
		);
	}
}

fn members_equal_singles_through_every_step(kind: Kind, tail: &str) {
	let db = memory();
	create_input(&db);
	create_singles(&db, kind, tail);
	create_group(&db, kind, &SIZES, tail);

	db.command(
		r#"INSERT app::t [
			{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
			{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:00.500Z" },
			{ id: 3, g: 1, v: 3, ts: "2026-01-01T00:00:01.200Z" },
			{ id: 4, g: 1, v: 2, ts: "2026-01-01T00:00:02.500Z" },
			{ id: 5, g: 2, v: 1, ts: "2026-01-01T00:00:05.100Z" }
		]"#,
	);
	db.await_row_count_advancing("FROM app::g1", 5, TIMEOUT);
	db.await_row_count_advancing("FROM app::s1", 5, TIMEOUT);
	assert_members_equal_singles(&db, kind, "open");
	let (one, two, four) = (view_rows(&db, "g1"), view_rows(&db, "g2"), view_rows(&db, "g4"));
	assert_eq!(
		(one.len(), two.len(), four.len()),
		(5, 4, 3),
		"{kind:?}: each member holds the windows of its size"
	);

	db.command(r#"UPDATE app::t { v: 50 } FILTER { id == 1 }"#);
	assert_members_equal_singles(&db, kind, "update");
	assert_ne!(view_rows(&db, "g4"), four, "{kind:?}: the update reached the widest member");

	db.command("DELETE app::t FILTER { id == 2 }");
	assert_members_equal_singles(&db, kind, "remove");

	db.command(r#"INSERT app::t [{ id: 6, g: 2, v: 9, ts: "2026-01-01T00:00:00.700Z" }]"#);
	assert_members_equal_singles(&db, kind, "reopen");

	db.command(r#"INSERT app::t [{ id: 7, g: 3, v: 4, ts: "2026-01-01T00:00:12.500Z" }]"#);
	assert_members_equal_singles(&db, kind, "advance");
	db.command(r#"INSERT app::t [{ id: 8, g: 1, v: 100, ts: "2026-01-01T00:00:01.500Z" }]"#);
	assert_members_equal_singles(&db, kind, "late row");

	db.admin("call storage::advance(app::t, cast('2026-01-01T00:01:00Z', datetime))");
	assert_members_equal_singles(&db, kind, "seal");
	db.command(r#"INSERT app::t [{ id: 9, g: 1, v: 1, ts: "2026-01-01T00:01:01.000Z" }]"#);
	db.await_row_count_advancing("FROM app::s4", view_rows(&db, "s4").len().max(1), TIMEOUT);
	assert_members_equal_singles(&db, kind, "a row after the seal");

	let (one, two, four) = (view_rows(&db, "g1"), view_rows(&db, "g2"), view_rows(&db, "g4"));
	assert!(one != two && two != four && one != four, "{kind:?}: the three members hold different rows");
	assert!(!four.is_empty(), "{kind:?}: the widest member published rows");
}

#[test]
fn a_plain_sdk_group_gives_each_member_the_rows_and_row_numbers_of_a_single_view() {
	// One row number counter for the group, or member 0's rows in every view, differs from three single views.
	members_equal_singles_through_every_step(Kind::Plain, "");
}

#[test]
fn a_carry_sdk_group_gives_each_member_the_rows_and_row_numbers_of_a_single_view() {
	// Carry engines that share one state id carry member 0's running total into the other members.
	members_equal_singles_through_every_step(Kind::Carry, "");
}

#[test]
fn a_built_in_window_group_gives_each_member_the_rows_and_row_numbers_of_a_single_view() {
	// One tumbling engine for all members folds every size into the 1s windows.
	members_equal_singles_through_every_step(Kind::BuiltIn, "");
}

#[test]
fn a_group_with_a_tail_gives_each_member_the_tail_rows_of_a_single_view() {
	// Tails hung under child 0 give the 1s view every member's rows and leave the other views empty.
	members_equal_singles_through_every_step(Kind::BuiltIn, "| map { g: g, total: total * 2 }");
}
