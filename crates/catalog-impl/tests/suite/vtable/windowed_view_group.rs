// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::windowed_view_group::WindowedViewGroupToCreate;
use reifydb_codec::result_set::ResultSet;
use reifydb_model::interface::catalog::{flow::FlowId, id::object::ViewId};
use reifydb_testing::{engine::TestEngine, flow::rows::normalized_columns};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{Value, identity::IdentityId},
};

#[test]
fn vtables_list_one_group_row_and_one_row_per_member_in_declaration_order() {
	// A group must surface once in the group table and once per member, members in declaration order.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE wvg_vtable_a");
	let catalog = t.catalog();

	let group = {
		let mut txn = t.begin_admin(IdentityId::system()).unwrap();
		let namespace = catalog
			.find_namespace_by_name(&mut Transaction::Admin(&mut txn), "wvg_vtable_a")
			.unwrap()
			.unwrap()
			.id();
		let group = catalog
			.create_windowed_view_group(
				&mut txn,
				WindowedViewGroupToCreate {
					name: Fragment::internal("ohlcv"),
					namespace,
					flow: FlowId(42),
					members: vec![ViewId(30), ViewId(10), ViewId(20)],
				},
			)
			.unwrap();
		txn.commit().unwrap();
		group
	};

	let result_sets = t.query("from system::windowed_view_groups");
	let result_set = result_sets.first().expect("expected at least one result set");
	assert_eq!(column(result_set, "id").len(), 1, "expected exactly one group row");
	assert_eq!(column(result_set, "id")[0].to_string(), group.id.0.to_string());
	assert_eq!(column(result_set, "namespace_id")[0].to_string(), group.namespace.0.to_string());
	assert_eq!(column(result_set, "name")[0].to_string(), "ohlcv");
	assert_eq!(column(result_set, "flow_id")[0].to_string(), "42");

	let result_sets = t.query("from system::windowed_view_group::members");
	let result_set = result_sets.first().expect("expected at least one result set");
	let group_ids = column(result_set, "group_id");
	let view_ids = column(result_set, "view_id");
	assert_eq!(view_ids.len(), 3, "expected one row per member");
	for i in 0..3 {
		assert_eq!(group_ids[i].to_string(), group.id.0.to_string());
	}
	let members: Vec<String> = (0..3).map(|i| view_ids[i].to_string()).collect();
	assert_eq!(members, vec!["30", "10", "20"]);
}

fn column(result_set: &ResultSet, name: &str) -> Vec<Value> {
	result_set_try_column(result_set, name).unwrap_or_else(|e| panic!("missing column {name}: {e:?}"))
}

fn result_set_try_column(result_set: &ResultSet, name: &str) -> Result<Vec<Value>, String> {
	normalized_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _)| column == name)
		.map(|(_, values)| values)
		.ok_or_else(|| format!("column not found: {name}"))
}
