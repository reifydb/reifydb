// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::{ChangeKind, EphemeralSubscribeItem, EphemeralSubscriptionConfig, Value};
use reifydb_codec::{result_set::ResultSet, row::layout::rows_layout};
use reifydb_value::error::ValueError;

use super::{EphemeralSubscriptionTestHarness, recv_with_timeout};

#[test]
fn an_ephemeral_subscription_entry_reports_per_result_set_changes() {
	// Without the op riding the result set, a user column named `_op` would be read as the op.
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("batch", "id: int32, name: utf8").await?;

		let rql = format!("from test::{}", table);
		let mut sub = ctx
			.client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await?
			.remove(0);
		let ephemeral_subscription_id = sub.ephemeral_subscription_id().to_string();

		ctx.insert(&table, "{ id: 1, name: 'a' }").await?;

		let entry = recv_with_timeout(&mut sub, 5000).await.expect("should receive a change before timeout");
		assert_eq!(
			entry.ephemeral_subscription_id, ephemeral_subscription_id,
			"subscription entry should be present"
		);

		assert!(!entry.changes.is_empty(), "subscription entry should carry at least one result set change");
		let insert = entry
			.changes
			.iter()
			.find(|c| c.kind == ChangeKind::Insert)
			.expect("the insert should be reported with an Insert kind");

		let id = result_set_column(&insert.result_set, "id")
			.expect("the id column reads")
			.expect("id column should exist");
		assert_eq!(id[0].clone(), Value::Int32(1));
		assert!(
			result_set_column(&insert.result_set, "_op").expect("the _op lookup reads").is_none(),
			"the op must ride the result set, so it must never appear as a column"
		);

		Ok(())
	});
}

fn result_set_column(result_set: &ResultSet, name: &str) -> Result<Option<Vec<Value>>, ValueError> {
	let layout = rows_layout(&result_set.layout, &result_set.rows)?;
	let Some(column) = layout.columns().iter().find(|column| column.name == name) else {
		return Ok(None);
	};
	Ok(Some(result_set.rows.iter().map(|row| row.value(column.slot)).collect()))
}
