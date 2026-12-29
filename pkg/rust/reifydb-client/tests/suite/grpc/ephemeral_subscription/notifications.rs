// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::{ChangeKind, EphemeralSubscriptionConfig, Value, ValueType};
use reifydb_value::value::value_type::type_spec::TypeSpec;

use super::{EphemeralSubscriptionTestHarness, TestContext, find_column};

#[test]
fn test_recv_insert_notification() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("insert", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'test' }").await?;

		let change = TestContext::recv(&mut sub).await.expect("Should receive insert notification");
		let result_set = &change.changes[0].result_set;

		assert_eq!(change.changes[0].kind, ChangeKind::Insert, "kind should be Insert");

		let id_col = find_column(result_set, "id").expect("id column should exist");
		assert_eq!(id_col.1[0].clone(), Value::Int32(1));

		let name_col = find_column(result_set, "name").expect("name column should exist");
		assert_eq!(name_col.1[0].clone(), Value::Utf8("test".to_string()));

		Ok(())
	});
}

#[test]
fn test_recv_update_notification() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("update", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }").await?;

		let insert_change = TestContext::recv(&mut sub).await.expect("Should receive insert notification");
		assert_eq!(insert_change.changes[0].kind, ChangeKind::Insert, "kind should be Insert");

		ctx.update(&table, "id == 1", "id: id, name: 'alice_updated'").await?;

		let update_change = TestContext::recv(&mut sub).await.expect("Should receive update notification");
		let result_set = &update_change.changes[0].result_set;
		assert_eq!(update_change.changes[0].kind, ChangeKind::Update, "kind should be Update");

		let name_col = find_column(result_set, "name").expect("name column should exist");
		assert_eq!(name_col.1[0].clone(), Value::Utf8("alice_updated".to_string()));

		Ok(())
	});
}

#[test]
fn test_recv_delete_notification() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("delete", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }").await?;

		let insert_change = TestContext::recv(&mut sub).await.expect("Should receive insert notification");
		assert_eq!(insert_change.changes[0].kind, ChangeKind::Insert, "kind should be Insert");

		ctx.delete(&table, "id == 1").await?;

		let delete_change = TestContext::recv(&mut sub).await.expect("Should receive delete notification");
		assert_eq!(delete_change.changes[0].kind, ChangeKind::Remove, "kind should be Remove");

		Ok(())
	});
}

#[test]
fn test_recv_multiple_rows() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("multi_rows", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }, { id: 3, name: 'charlie' }")
			.await?;

		let change = TestContext::recv(&mut sub).await.expect("Should receive batch notification");

		let id_col = find_column(&change.changes[0].result_set, "id").expect("id column should exist");
		assert_eq!(id_col.1.len(), 3, "Should have 3 rows");

		Ok(())
	});
}

#[test]
fn test_recv_preserves_data_types() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("types", "id: int32, value: int64, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 42, value: 9999999999, name: 'test' }").await?;

		let change = TestContext::recv(&mut sub).await.expect("Should receive notification");
		let result_set = &change.changes[0].result_set;

		let id_col = find_column(result_set, "id").unwrap();
		assert_eq!(id_col.1[0].clone(), Value::Int32(42));
		assert_eq!(id_col.0.clone(), TypeSpec::bare(ValueType::Int32), "id should be Int32");

		let value_col = find_column(result_set, "value").unwrap();
		assert_eq!(value_col.1[0].clone(), Value::Int64(9999999999));
		assert_eq!(value_col.0.clone(), TypeSpec::bare(ValueType::Int64), "value should be Int64");

		let name_col = find_column(result_set, "name").unwrap();
		assert_eq!(name_col.1[0].clone(), Value::Utf8("test".to_string()));
		assert_eq!(name_col.0.clone(), TypeSpec::bare(ValueType::Utf8), "name should be Utf8");

		Ok(())
	});
}
