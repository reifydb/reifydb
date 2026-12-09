// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::EphemeralSubscriptionConfig;

use super::{EphemeralSubscriptionTestHarness, find_column, get_op_value};

#[test]
fn test_recv_insert_notification() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("insert", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'test' }").await?;

		let change = ctx.recv().await.expect("Should receive insert notification");
		assert_eq!(change.ephemeral_subscription_id, sub_id);

		let op = get_op_value(&change.body, 0);
		assert_eq!(op, Some(1), "op should be 1 for INSERT");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload[0], "1");

		let name_col = find_column(&change.body, "name").expect("name column should exist");
		assert_eq!(name_col.payload[0], "test");

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_recv_update_notification() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("update", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }").await?;

		let insert_change = ctx.recv().await.expect("Should receive insert notification");
		let insert_op = get_op_value(&insert_change.body, 0);
		assert_eq!(insert_op, Some(1), "op should be 1 for INSERT");

		ctx.update(&table, "id == 1", "id: id, name: 'alice_updated'").await?;

		let update_change = ctx.recv().await.expect("Should receive update notification");
		assert_eq!(update_change.ephemeral_subscription_id, sub_id);

		let op = get_op_value(&update_change.body, 0);
		assert_eq!(op, Some(2), "op should be 2 for UPDATE");

		let name_col = find_column(&update_change.body, "name").expect("name column should exist");
		assert_eq!(name_col.payload[0], "alice_updated");

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_recv_delete_notification() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("delete", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }").await?;

		let insert_change = ctx.recv().await.expect("Should receive insert notification");
		let insert_op = get_op_value(&insert_change.body, 0);
		assert_eq!(insert_op, Some(1), "op should be 1 for INSERT");

		ctx.delete(&table, "id == 1").await?;

		let delete_change = ctx.recv().await.expect("Should receive delete notification");
		assert_eq!(delete_change.ephemeral_subscription_id, sub_id);

		let op = get_op_value(&delete_change.body, 0);
		assert_eq!(op, Some(3), "op should be 3 for DELETE");

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_recv_multiple_rows() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("multi_rows", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }, { id: 3, name: 'charlie' }")
			.await?;

		let change = ctx.recv().await.expect("Should receive batch notification");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload.len(), 3, "Should have 3 rows");

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_recv_preserves_data_types() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("types", "id: int32, value: int64, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 42, value: 9999999999, name: 'test' }").await?;

		let change = ctx.recv().await.expect("Should receive notification");

		let id_col = find_column(&change.body, "id").unwrap();
		assert_eq!(id_col.payload[0], "42");
		assert_eq!(id_col.r#type, "Int32", "id should be Int32");

		let value_col = find_column(&change.body, "value").unwrap();
		assert_eq!(value_col.payload[0], "9999999999");
		assert_eq!(value_col.r#type, "Int64", "value should be Int64");

		let name_col = find_column(&change.body, "name").unwrap();
		assert_eq!(name_col.payload[0], "test");
		assert_eq!(name_col.r#type, "Utf8", "name should be Utf8");

		ctx.close(&sub_id).await
	});
}
