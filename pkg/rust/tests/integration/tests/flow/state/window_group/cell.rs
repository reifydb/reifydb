// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::model::{interface::catalog::flow::OperatorId, key::operator::state::KeyspaceId};
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};

use crate::flow::state::{
	State, await_state_keys, state_keys, surface,
	window_group::{
		Kind, MEMBERS, SINGLES, SIZES, TIMEOUT, create_group, create_input, create_singles, group_dag, memory,
		sqlite_at, view_rows, window_nodes,
	},
};

const CELL_KINDS: [Kind; 2] = [Kind::Plain, Kind::BuiltIn];

fn cell_keyspace(kind: Kind) -> KeyspaceId {
	match kind {
		Kind::BuiltIn => KeyspaceId::WINDOW_CELL,
		Kind::Plain | Kind::Carry => KeyspaceId::GUEST_WINDOW_CELL,
	}
}

fn slot_keyspace(kind: Kind) -> KeyspaceId {
	match kind {
		Kind::BuiltIn => KeyspaceId::ACCUMULATOR,
		Kind::Plain | Kind::Carry => KeyspaceId::GUEST_ACCUMULATOR,
	}
}

fn state_ids(db: &TestDb) -> (OperatorId, Vec<OperatorId>) {
	let dag = group_dag(db);
	let nodes = window_nodes(&dag);
	assert_eq!(nodes.len(), 1, "one window node feeds the group");
	(nodes[0].id, nodes[0].ty.members().iter().map(|member| member.state).collect())
}

fn cells(db: &TestDb, kind: Kind, operator: OperatorId) -> u64 {
	db.state_keys(operator, Some(cell_keyspace(kind)))
}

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

#[test]
fn a_group_writes_one_cell_row_per_pair_under_the_node_id_and_no_plain_slot_row() {
	// A group home that falls back to plain rows writes one slot row per member and window again.
	for kind in CELL_KINDS {
		let db = memory();
		create_input(&db);
		create_group(&db, kind, &SIZES, "");
		let (node, members) = state_ids(&db);
		assert_eq!(members.len(), 3, "{kind:?}: three member state ids");

		db.command(
			r#"INSERT app::t [
				{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
				{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:00.500Z" },
				{ id: 3, g: 1, v: 3, ts: "2026-01-01T00:00:00.700Z" },
				{ id: 4, g: 3, v: 2, ts: "2026-01-01T00:00:00.900Z" }
			]"#,
		);
		assert_eq!(
			db.await_row_count_advancing("FROM app::g1", 3, TIMEOUT),
			3,
			"{kind:?}: three groups in the first 1s window"
		);
		db.await_all_flows_advancing(TIMEOUT);

		assert_eq!(cells(&db, kind, node), 3, "{kind:?}: one cell row per pair; surface: {:?}", surface(&db));
		for state in members.iter().chain([&node]) {
			assert_eq!(
				db.state_keys(*state, Some(slot_keyspace(kind))),
				0,
				"{kind:?}: state id {} holds a plain slot row; surface: {:?}",
				state.0,
				surface(&db)
			);
		}
		for state in &members {
			assert_eq!(cells(&db, kind, *state), 0, "{kind:?}: a cell lives under the node id only");
		}
	}
}

#[test]
fn a_cell_group_equals_its_single_views_through_lazy_drop_cell_delete_and_return() {
	// A section shared by two members, or a dropped window reopened by a late row, differs from the single views.
	for kind in CELL_KINDS {
		let db = memory();
		create_input(&db);
		create_singles(&db, kind, "");
		create_group(&db, kind, &SIZES, "");
		let (node, _) = state_ids(&db);

		db.command(
			r#"INSERT app::t [
				{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
				{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:00.500Z" },
				{ id: 3, g: 1, v: 3, ts: "2026-01-01T00:00:01.200Z" },
				{ id: 4, g: 1, v: 2, ts: "2026-01-01T00:00:02.500Z" }
			]"#,
		);
		db.await_row_count_advancing("FROM app::g1", 4, TIMEOUT);
		db.await_row_count_advancing("FROM app::s1", 4, TIMEOUT);
		assert_members_equal_singles(&db, kind, "open");
		assert_eq!(cells(&db, kind, node), 2, "{kind:?}: one cell per pair");

		db.command(r#"UPDATE app::t { v: 50 } FILTER { id == 1 }"#);
		assert_members_equal_singles(&db, kind, "update");
		db.command("DELETE app::t FILTER { id == 2 }");
		assert_members_equal_singles(&db, kind, "remove");
		db.command(r#"INSERT app::t [{ id: 5, g: 2, v: 9, ts: "2026-01-01T00:00:00.700Z" }]"#);
		assert_members_equal_singles(&db, kind, "reopen");

		db.admin("call storage::advance(app::t, cast('2026-01-01T00:00:13Z', datetime))");
		assert_members_equal_singles(&db, kind, "the 1s and 2s members seal");
		db.command(r#"INSERT app::t [{ id: 6, g: 1, v: 100, ts: "2026-01-01T00:00:01.500Z" }]"#);
		assert_members_equal_singles(&db, kind, "a late row that drops the sealed sections");
		db.command(r#"INSERT app::t [{ id: 7, g: 1, v: 1000, ts: "2026-01-01T00:00:01.600Z" }]"#);
		assert_members_equal_singles(&db, kind, "a late row after the sections were dropped");
		let four = view_rows(&db, "g4");
		assert!(
			four.iter().any(|row| row.contains("Int64(1155)")),
			"{kind:?}: the 4s member took both: {four:?}"
		);

		db.admin("call storage::advance(app::t, cast('2026-01-01T00:01:00Z', datetime))");
		assert_members_equal_singles(&db, kind, "the 4s member seals");
		assert_eq!(
			await_state_keys(&db, State::Everywhere(cell_keyspace(kind)), 0, TIMEOUT),
			0,
			"{kind:?}: every window sealed, no cell row is left; surface: {:?}",
			surface(&db)
		);
		db.command(r#"INSERT app::t [{ id: 8, g: 1, v: 1, ts: "2026-01-01T00:00:01.700Z" }]"#);
		assert_members_equal_singles(&db, kind, "a late row after the cell was deleted");
		assert_eq!(view_rows(&db, "g4"), four, "{kind:?}: the deleted cell's window was not reopened");

		db.command(r#"INSERT app::t [{ id: 9, g: 1, v: 4, ts: "2026-01-01T00:01:01.000Z" }]"#);
		db.await_row_count_advancing("FROM app::s4", four.len() + 1, TIMEOUT);
		db.await_row_count_advancing("FROM app::g4", four.len() + 1, TIMEOUT);
		assert_members_equal_singles(&db, kind, "the pair returns");
		assert_eq!(cells(&db, kind, node), 1, "{kind:?}: the returning pair has one cell again");
	}
}

#[test]
fn a_cell_group_keeps_every_open_window_of_every_member_across_a_restart() {
	// A cell written under an id the boot sweep does not own loses every open window at the restart.
	for kind in CELL_KINDS {
		temp_dir(|dir| {
			let path = dir.join("group_cell_restart.reifydb");
			let (node, members, before) = {
				let mut db = sqlite_at(&path);
				create_input(&db);
				create_singles(&db, kind, "");
				create_group(&db, kind, &SIZES, "");
				let (node, members) = state_ids(&db);
				db.command(
					r#"INSERT app::t [
					{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
					{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:02.100Z" }
				]"#,
				);
				db.await_row_count_advancing("FROM app::g4", 2, TIMEOUT);
				db.await_row_count_advancing("FROM app::s4", 2, TIMEOUT);
				assert_members_equal_singles(&db, kind, "before the restart");
				let before = cells(&db, kind, node);
				assert_eq!(
					before, 2,
					"{kind:?}: one cell per pair under the node id before the restart"
				);
				db.stop();
				(node, members, before)
			};

			let mut db = sqlite_at(&path);
			db.await_all_flows_advancing(TIMEOUT);
			assert_eq!(
				cells(&db, kind, node),
				before,
				"{kind:?}: the restart kept the cells; {:?}",
				surface(&db)
			);
			for state in &members {
				assert_eq!(cells(&db, kind, *state), 0, "{kind:?}: no cell under a member state id");
			}
			db.command(
				r#"INSERT app::t [
				{ id: 3, g: 1, v: 10, ts: "2026-01-01T00:00:00.300Z" },
				{ id: 4, g: 1, v: 20, ts: "2026-01-01T00:00:01.300Z" },
				{ id: 5, g: 2, v: 30, ts: "2026-01-01T00:00:03.300Z" }
			]"#,
			);
			db.await_row_count_advancing("FROM app::g1", 4, TIMEOUT);
			db.await_row_count_advancing("FROM app::s1", 4, TIMEOUT);
			assert_members_equal_singles(&db, kind, "after the restart");
			let (one, two, four) = (view_rows(&db, "g1"), view_rows(&db, "g2"), view_rows(&db, "g4"));
			assert!(
				one.iter().any(|row| row.contains("Int64(15)")),
				"{kind:?}: the 1s window kept its 5: {one:?}"
			);
			assert!(
				two.iter().any(|row| row.contains("Int64(35)")),
				"{kind:?}: the 2s window kept its 5: {two:?}"
			);
			assert!(
				four.iter().any(|row| row.contains("Int64(37)")),
				"{kind:?}: the 4s window kept its 7: {four:?}"
			);
			assert_eq!(cells(&db, kind, node), 2, "{kind:?}: still one cell per pair");
			db.stop();
			Ok(())
		})
		.unwrap();
	}
}

#[test]
fn dropping_a_cell_group_leaves_no_cell_row_anywhere() {
	// A drop that leaves the cell keyspace out keeps one row per pair behind for good.
	for kind in CELL_KINDS {
		temp_dir(|dir| {
			let path = dir.join("group_cell_drop.reifydb");
			{
				let mut db = sqlite_at(&path);
				create_input(&db);
				create_group(&db, kind, &SIZES, "");
				let (node, _) = state_ids(&db);
				db.command(
					r#"INSERT app::t [
					{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
					{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:05.500Z" }
				]"#,
				);
				db.await_row_count_advancing("FROM app::g4", 2, TIMEOUT);
				db.await_all_flows_advancing(TIMEOUT);
				assert_eq!(
					cells(&db, kind, node),
					2,
					"{kind:?}: precondition, the node holds one cell per pair"
				);

				db.admin("drop windowed view group app::grp");
				db.stop();
			}

			let mut db = sqlite_at(&path);
			db.await_all_flows_advancing(TIMEOUT);
			assert_eq!(
				state_keys(&db, State::Everywhere(cell_keyspace(kind))),
				0,
				"{kind:?}: a cell row outlived its group; surface now: {:?}",
				surface(&db)
			);
			db.stop();
			Ok(())
		})
		.unwrap();
	}
}

#[test]
fn a_rollover_moves_the_older_window_out_of_the_cell_into_a_plain_row_under_its_member() {
	// A cell that keeps every unsealed window is rewritten whole on each trade of a busy pair.
	for kind in CELL_KINDS {
		let db = memory();
		create_input(&db);
		create_singles(&db, kind, "");
		create_group(&db, kind, &SIZES, "");
		let (node, members) = state_ids(&db);

		db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" }]"#);
		db.await_row_count_advancing("FROM app::g1", 1, TIMEOUT);
		db.command(r#"INSERT app::t [{ id: 2, g: 1, v: 3, ts: "2026-01-01T00:00:01.200Z" }]"#);
		db.await_row_count_advancing("FROM app::g1", 2, TIMEOUT);
		db.await_row_count_advancing("FROM app::s1", 2, TIMEOUT);
		db.await_all_flows_advancing(TIMEOUT);

		assert_eq!(cells(&db, kind, node), 1, "{kind:?}: the pair keeps its one cell row");
		let moved: Vec<u64> =
			members.iter().map(|state| db.state_keys(*state, Some(slot_keyspace(kind)))).collect();
		assert_eq!(
			moved,
			[1, 0, 0],
			"{kind:?}: only the one second member rolled over; surface: {:?}",
			surface(&db)
		);

		db.command(r#"INSERT app::t [{ id: 3, g: 1, v: 100, ts: "2026-01-01T00:00:00.500Z" }]"#);
		assert_members_equal_singles(&db, kind, "a late row into the moved window");
		let after: Vec<u64> =
			members.iter().map(|state| db.state_keys(*state, Some(slot_keyspace(kind)))).collect();
		assert_eq!(after, [1, 0, 0], "{kind:?}: the late row lands in the plain row and opens no other");
	}
}
