// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::{ChangeKind, EphemeralSubscribeItem, EphemeralSubscriptionConfig};

use super::{EphemeralSubscriptionTestHarness, TestContext, find_column};

#[test]
fn an_ephemeral_subscription_entry_reports_per_result_set_changes() {
	// The op must be derived from the result set itself, never surfaced as a column a user `_op` could shadow.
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

		ctx.insert(&table, "{ id: 1, name: 'a' }").await?;

		let entry = TestContext::recv(&mut sub).await.expect("should receive a change before timeout");

		assert!(!entry.changes.is_empty(), "subscription entry should carry at least one result set change");
		let insert = entry
			.changes
			.iter()
			.find(|c| c.kind == ChangeKind::Insert)
			.expect("the insert should be reported with an Insert kind");

		let id = find_column(&insert.result_set, "id").expect("id column should exist");
		assert_eq!(id.1[0].clone(), reifydb_client::Value::Int32(1));
		assert!(
			find_column(&insert.result_set, "_op").is_none(),
			"the op must ride the result set, so it must never appear as a column"
		);

		Ok(())
	});
}
