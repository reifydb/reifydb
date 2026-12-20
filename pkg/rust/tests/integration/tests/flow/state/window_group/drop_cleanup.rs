// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{prelude::*, tempdir::temp_dir};

use crate::flow::state::{
	State, state_keys, surface,
	window_group::{Kind, SIZES, TIMEOUT, create_group, create_input, group_dag, sqlite_at, window_nodes},
};

#[test]
fn dropping_a_group_leaves_no_state_key_under_the_node_or_any_member_state_id() {
	// A cleanup that walks node ids only leaves every member's windows, counters and ledger behind for good.
	for kind in Kind::ALL {
		temp_dir(|dir| {
			let path = dir.join("group_drop_cleanup.reifydb");
			let ids: Vec<u64> = {
				let mut db = sqlite_at(&path);
				create_input(&db);
				create_group(&db, kind, &SIZES, "");
				let dag = group_dag(&db);
				let nodes = window_nodes(&dag);
				let window = nodes[0];
				let states: Vec<u64> =
					window.ty.members().iter().map(|member| member.state.0).collect();
				assert_eq!(states.len(), 3, "{kind:?}: three member state ids");

				db.command(
					r#"INSERT app::t [
					{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.000Z" },
					{ id: 2, g: 2, v: 7, ts: "2026-01-01T00:00:05.500Z" }
				]"#,
				);
				db.await_row_count_advancing("FROM app::g4", 2, TIMEOUT);
				db.await_all_flows_advancing(TIMEOUT);
				for state in &states {
					assert!(
						state_keys(&db, State::Operator(*state)) > 0,
						"{kind:?}: precondition, member state id {state} holds keys; surface now: {:?}",
						surface(&db)
					);
				}

				db.admin("drop windowed view group app::grp");
				db.stop();
				states.into_iter().chain([window.id.0]).collect()
			};

			let mut db = sqlite_at(&path);
			db.await_all_flows_advancing(TIMEOUT);
			for id in ids {
				assert_eq!(
					state_keys(&db, State::Operator(id)),
					0,
					"{kind:?}: id {id} keeps keys after the drop; surface now: {:?}",
					surface(&db)
				);
			}
			db.stop();
			Ok(())
		})
		.unwrap();
	}
}
