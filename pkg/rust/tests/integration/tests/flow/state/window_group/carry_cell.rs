// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	IdentityId,
	model::{interface::catalog::flow::OperatorId, key::operator::state::KeyspaceId},
	transaction::transaction::Transaction,
};
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};

use crate::flow::state::{
	State, await_state_keys, state_keys, surface, surface_of,
	window_group::{
		Kind, MEMBERS, SINGLES, SIZES, TIMEOUT, create_group, create_input, create_singles, group_dag, memory,
		sqlite_at, view_id, view_rows, window_nodes,
	},
};

const CELL: KeyspaceId = KeyspaceId::GUEST_WINDOW_CELL;

const SLOT: KeyspaceId = KeyspaceId::GUEST_ACCUMULATOR;

const SOLO: &str = SINGLES[0];

fn create_carry_views(db: &TestDb) {
	create_input(db);
	create_singles(db, Kind::Carry, "");
	create_group(db, Kind::Carry, &SIZES, "");
}

fn solo_node(db: &TestDb) -> OperatorId {
	let solo = view_id(db, SOLO);
	let mut txn = db.engine().begin_query(IdentityId::system()).expect("a query transaction");
	let dags = db
		.engine()
		.catalog()
		.list_flow_dags_asc(&mut Transaction::Query(&mut txn))
		.expect("the catalog lists its flow dags");
	let dag = dags
		.into_iter()
		.find(|dag| dag.sink_views().any(|sink| sink == solo))
		.expect("one flow feeds the view");
	let nodes = window_nodes(&dag);
	assert_eq!(nodes.len(), 1, "one window node feeds the single carry view");
	assert!(nodes[0].ty.members().is_empty(), "a single carry view has no member state id");
	nodes[0].id
}

fn group_ids(db: &TestDb) -> (OperatorId, Vec<OperatorId>) {
	let dag = group_dag(db);
	let nodes = window_nodes(&dag);
	assert_eq!(nodes.len(), 1, "one window node feeds the carry group");
	(nodes[0].id, nodes[0].ty.members().iter().map(|member| member.state).collect())
}

fn held(db: &TestDb, operator: OperatorId) -> Vec<&'static str> {
	surface_of(db, operator.0).into_iter().map(|(name, _)| name).collect()
}

fn keys(db: &TestDb, operator: OperatorId, keyspace: KeyspaceId) -> u64 {
	db.state_keys(operator, Some(keyspace))
}

fn carried(db: &TestDb, view: &str, group: i32, total: i64, carried_in: i64) -> usize {
	let wanted =
		format!(r#"("g", Int32({group})), ("total", Int64({total})), ("carried_in", Int64({carried_in}))"#);
	view_rows(db, view).iter().filter(|row| row.contains(&wanted)).count()
}

fn assert_every_view_carried(db: &TestDb, group: i32, total: i64, carried_in: i64, step: &str) {
	db.await_all_flows_advancing(TIMEOUT);
	for view in SINGLES.iter().chain(MEMBERS.iter()) {
		assert_eq!(
			carried(db, view, group, total, carried_in),
			1,
			"{step}: view {view} must hold g {group} with total {total} and carried_in {carried_in}: {:?}",
			view_rows(db, view)
		);
	}
}

#[test]
fn a_carry_view_and_a_carry_group_hold_one_cell_row_per_pair() {
	// A builder that mounts the old carry driver writes a window row and a meta row per pair and member again.
	let db = memory();
	create_carry_views(&db);
	let solo = solo_node(&db);
	let (node, members) = group_ids(&db);
	assert_eq!(members.len(), 3, "three member state ids");

	db.command(
		r#"INSERT app::t [
			{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
			{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:00.500Z" },
			{ id: 3, g: 1, v: 3, ts: "2026-01-01T00:00:00.700Z" }
		]"#,
	);
	db.await_row_count_advancing(&format!("FROM app::{SOLO}"), 2, TIMEOUT);
	db.await_row_count_advancing("FROM app::g4", 2, TIMEOUT);
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(keys(&db, solo, CELL), 2, "the single view holds one cell row per pair: {:?}", surface(&db));
	assert_eq!(keys(&db, node, CELL), 2, "the group holds one cell row per pair: {:?}", surface(&db));
	for state in members.iter().chain([&solo, &node]) {
		assert_eq!(keys(&db, *state, SLOT), 0, "id {} holds a plain slot row: {:?}", state.0, surface(&db));
	}
	for state in &members {
		assert_eq!(keys(&db, *state, CELL), 0, "a cell lives under the node id only");
	}
	assert_eq!(
		held(&db, solo),
		["GUEST_WINDOW_CELL", "NODE_COUNTER", "OPERATOR_QUEUE_TIMER_WHEEL", "OPERATOR_QUEUE_TUMBLING_SEAL"],
		"a carry view keeps nothing per pair outside its cell: {:?}",
		surface(&db)
	);
	assert_eq!(
		held(&db, node),
		["GUEST_WINDOW_CELL", "OPERATOR_QUEUE_TIMER_WHEEL"],
		"a carry group node: {:?}",
		surface(&db)
	);
	for state in &members {
		assert_eq!(
			held(&db, *state),
			["NODE_COUNTER", "OPERATOR_QUEUE_TUMBLING_SEAL"],
			"member {}: {:?}",
			state.0,
			surface(&db)
		);
	}
}

#[test]
fn a_carry_view_and_a_carry_group_keep_their_carry_and_their_state_rows_across_a_restart() {
	// A header kept under an id the boot sweep does not own is wiped, so the next window carries nothing in.
	temp_dir(|dir| {
		let path = dir.join("carry_cell_restart.reifydb");
		let (solo, node, members) = {
			let mut db = sqlite_at(&path);
			create_carry_views(&db);
			let solo = solo_node(&db);
			let (node, members) = group_ids(&db);
			db.command(
				r#"INSERT app::t [
				{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
				{ id: 2, g: 1, v: 3, ts: "2026-01-01T00:00:01.200Z" }
			]"#,
			);
			db.await_row_count_advancing(&format!("FROM app::{SOLO}"), 2, TIMEOUT);
			db.await_row_count_advancing("FROM app::g1", 2, TIMEOUT);
			db.await_all_flows_advancing(TIMEOUT);
			assert_eq!(
				(keys(&db, solo, CELL), keys(&db, solo, SLOT)),
				(1, 1),
				"precondition: {:?}",
				surface(&db)
			);
			db.stop();
			(solo, node, members)
		};

		let mut db = sqlite_at(&path);
		db.await_all_flows_advancing(TIMEOUT);
		assert_eq!(
			(keys(&db, solo, CELL), keys(&db, solo, SLOT)),
			(1, 1),
			"the single view: {:?}",
			surface(&db)
		);
		assert_eq!(keys(&db, node, CELL), 1, "the group cell survived under the node id: {:?}", surface(&db));
		let moved: Vec<u64> = members.iter().map(|state| keys(&db, *state, SLOT)).collect();
		assert_eq!(moved, [1, 0, 0], "the rolled over window stays under its member: {:?}", surface(&db));
		assert_eq!(
			held(&db, solo),
			[
				"GUEST_ACCUMULATOR",
				"GUEST_WINDOW_CELL",
				"NODE_COUNTER",
				"OPERATOR_QUEUE_TIMER_WHEEL",
				"OPERATOR_QUEUE_TUMBLING_SEAL"
			],
			"after a restart a carry view keeps only its cell and its rolled over window: {:?}",
			surface(&db)
		);
		assert_eq!(
			held(&db, node),
			["GUEST_WINDOW_CELL", "OPERATOR_QUEUE_TIMER_WHEEL"],
			"a carry group node: {:?}",
			surface(&db)
		);
		let member_sets: Vec<Vec<&str>> = members.iter().map(|state| held(&db, *state)).collect();
		assert_eq!(
			member_sets,
			[
				vec!["GUEST_ACCUMULATOR", "NODE_COUNTER", "OPERATOR_QUEUE_TUMBLING_SEAL"],
				vec!["NODE_COUNTER", "OPERATOR_QUEUE_TUMBLING_SEAL"],
				vec!["NODE_COUNTER", "OPERATOR_QUEUE_TUMBLING_SEAL"]
			],
			"members keep only their rolled over window and bookkeeping: {:?}",
			surface(&db)
		);

		db.command(r#"INSERT app::t [{ id: 3, g: 1, v: 2, ts: "2026-01-01T00:00:02.500Z" }]"#);
		db.await_row_count_advancing(&format!("FROM app::{SOLO}"), 3, TIMEOUT);
		db.await_row_count_advancing("FROM app::g1", 3, TIMEOUT);
		db.await_all_flows_advancing(TIMEOUT);
		for view in [SOLO, MEMBERS[0]] {
			assert_eq!(
				carried(&db, view, 1, 2, 8),
				1,
				"{view} carries 5 + 3 in: {:?}",
				view_rows(&db, view)
			);
		}
		assert_eq!(carried(&db, MEMBERS[1], 1, 2, 8), 1, "the 2s member: {:?}", view_rows(&db, MEMBERS[1]));
		assert_eq!(carried(&db, MEMBERS[2], 1, 10, 0), 1, "the 4s member: {:?}", view_rows(&db, MEMBERS[2]));
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn dropping_a_carry_view_and_a_carry_group_leaves_no_state_key_behind() {
	// A drop that misses the cell or a rolled over window row keeps one row per pair behind for good.
	temp_dir(|dir| {
		let path = dir.join("carry_cell_drop.reifydb");
		let ids: Vec<OperatorId> = {
			let mut db = sqlite_at(&path);
			create_carry_views(&db);
			let solo = solo_node(&db);
			let (node, members) = group_ids(&db);
			db.command(
				r#"INSERT app::t [
				{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
				{ id: 2, g: 1, v: 3, ts: "2026-01-01T00:00:01.200Z" },
				{ id: 3, g: 2, v: 7, ts: "2026-01-01T00:00:05.500Z" }
			]"#,
			);
			db.await_row_count_advancing(&format!("FROM app::{SOLO}"), 3, TIMEOUT);
			db.await_row_count_advancing("FROM app::g4", 2, TIMEOUT);
			db.await_all_flows_advancing(TIMEOUT);
			assert_eq!(
				(keys(&db, solo, CELL), keys(&db, solo, SLOT)),
				(2, 1),
				"precondition: {:?}",
				surface(&db)
			);
			assert_eq!(keys(&db, node, CELL), 2, "precondition: {:?}", surface(&db));
			assert_eq!(keys(&db, members[0], SLOT), 1, "precondition: {:?}", surface(&db));

			db.admin(&format!("DROP VIEW app::{SOLO}"));
			db.admin("drop windowed view group app::grp");
			db.stop();
			members.into_iter().chain([solo, node]).collect()
		};

		let mut db = sqlite_at(&path);
		db.await_all_flows_advancing(TIMEOUT);
		for id in ids {
			assert_eq!(
				state_keys(&db, State::Operator(id.0)),
				0,
				"id {} keeps keys after the drop; surface now: {:?}",
				id.0,
				surface(&db)
			);
		}
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_pair_paused_past_window_and_drop_starts_fresh_while_a_shorter_pause_keeps_its_carry() {
	// A header that outlives its cell hands a returning pair the total it had before the pause.
	let db = memory();
	create_carry_views(&db);

	db.command(
		r#"INSERT app::t [
			{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
			{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:00.200Z" }
		]"#,
	);
	db.await_row_count_advancing("FROM app::s4", 2, TIMEOUT);
	db.await_row_count_advancing("FROM app::g4", 2, TIMEOUT);
	assert_every_view_carried(&db, 1, 5, 0, "open");

	db.command(r#"INSERT app::t [{ id: 3, g: 2, v: 1, ts: "2026-01-01T00:00:08.000Z" }]"#);
	db.await_row_count_advancing("FROM app::s4", 3, TIMEOUT);
	db.await_row_count_advancing("FROM app::g4", 3, TIMEOUT);
	assert_every_view_carried(&db, 2, 1, 7, "a pause shorter than window plus drop");

	db.admin("call storage::advance(app::t, cast('2026-01-01T00:01:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);
	assert_eq!(
		await_state_keys(&db, State::Everywhere(CELL), 0, TIMEOUT),
		0,
		"every window sealed, no cell row is left; surface: {:?}",
		surface(&db)
	);

	db.command(r#"INSERT app::t [{ id: 4, g: 1, v: 9, ts: "2026-01-01T00:01:01.000Z" }]"#);
	db.await_row_count_advancing("FROM app::s4", 4, TIMEOUT);
	db.await_row_count_advancing("FROM app::g4", 4, TIMEOUT);
	assert_every_view_carried(&db, 1, 9, 0, "the pair returns after the pause");
}
