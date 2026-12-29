// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	error::Error,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
};

use reifydb::runtime::context::clock::Clock;
use reifydb_client::{EphemeralSubscribeItem, EphemeralSubscriptionConfig, WireFormat, WsClient};
use reifydb_value::value::{duration::Duration, ephemeral_subscription::rows_max::RowsMax};
use tokio::{runtime::Runtime, time::sleep};

use crate::{
	common::{cleanup_server, create_server_instance, start_server_and_get_ws_port},
	ws::ephemeral_subscription::{
		EphemeralSubscriptionTestHarness, create_test_table, find_column, get_op_value, get_row_numbers,
		recv_multiple_with_timeout, recv_with_timeout, unique_table_name,
	},
};

const NUM_TABLES: usize = 5;
const NUM_TASKS: usize = 10;
const ITERATIONS_PER_TASK: usize = 5;
const RETRIES_MAX: usize = 3;
const NUM_CONNECTIONS: usize = 50;

const NUM_CLIENTS_MANY: usize = 20;
const NUM_CYCLES_RAPID: usize = 100;
const NUM_CLIENTS_DISCONNECT: usize = 10;
const NUM_CYCLES_CONNECT: usize = 30;

#[test]
fn test_basic_ephemeral_subscribe_to_query() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_basic", "id: int32, name: utf8, value: int32").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		assert!(!sub_id.is_empty(), "Ephemeral subscription ID should be defined");
		assert!(!sub_id.is_empty(), "Ephemeral subscription ID should have length > 0");

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_basic_ephemeral_unsubscribe_success() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_unsub", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		assert!(!sub_id.is_empty(), "Ephemeral subscription ID should be defined");

		ctx.client.ephemeral_unsubscribe(&[sub_id.as_str()]).await?;
		ctx.client.close().await?;
		Ok(())
	});
}

#[test]
fn test_basic_receive_insert_notifications() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_insert", "id: int32, name: utf8, value: int32").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'test', value: 100 }").await?;

		let change = ctx.recv().await.expect("Should receive insert notification");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload[0], "1");

		let name_col = find_column(&change.body, "name").expect("name column should exist");
		assert_eq!(name_col.payload[0], "test");

		let value_col = find_column(&change.body, "value").expect("value column should exist");
		assert_eq!(value_col.payload[0], "100");

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_op_insert_callback() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_op_insert", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }").await?;

		let change = ctx.recv().await.expect("Should receive insert notification");
		assert_eq!(change.ephemeral_subscription_id, sub_id);

		let op = get_op_value(&change.body, 0);
		assert_eq!(op, Some(1), "op should be 1 for INSERT");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload.len(), 2, "Should have 2 rows");

		let name_col = find_column(&change.body, "name").expect("name column should exist");
		assert!(name_col.payload.contains(&"alice".to_string()));
		assert!(name_col.payload.contains(&"bob".to_string()));

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_op_update_callback() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_op_update", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }").await?;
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
fn test_op_remove_callback() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_op_remove", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }").await?;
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
fn test_op_multiple_types_in_sequence() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_op_multi", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }").await?;
		let insert_change = ctx.recv().await.expect("Should receive insert");
		assert_eq!(get_op_value(&insert_change.body, 0), Some(1));

		ctx.update(&table, "id == 1", "id: id, name: 'alice_updated'").await?;
		let update_change = ctx.recv().await.expect("Should receive update");
		assert_eq!(get_op_value(&update_change.body, 0), Some(2));

		ctx.delete(&table, "id == 1").await?;
		let delete_change = ctx.recv().await.expect("Should receive delete");
		assert_eq!(get_op_value(&delete_change.body, 0), Some(3));

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_op_batch_consecutive_rows() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_op_batch", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		let rows: Vec<String> = (1..=10).map(|i| format!("{{ id: {}, name: 'user{}' }}", i, i)).collect();
		ctx.insert(&table, &rows.join(", ")).await?;

		// One command must arrive as one notification carrying all ten rows, not ten pushes.
		let change = ctx.recv().await.expect("Should receive batch notification");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload.len(), 10, "Should have 10 rows");

		let name_col = find_column(&change.body, "name").expect("name column should exist");
		for i in 1..=10 {
			assert!(name_col.payload.contains(&format!("user{}", i)), "Should contain user{}", i);
		}

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_concurrent_multiple_ephemeral_subscriptions() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table1 = unique_table_name("sub_conc_1");
		let table2 = unique_table_name("sub_conc_2");

		create_test_table(&client, &table1, &[("id", "int32"), ("name", "utf8")]).await.unwrap();
		create_test_table(&client, &table2, &[("id", "int32"), ("value", "int32")]).await.unwrap();

		let rql = format!("from test::{}", table1);
		let mut sub1 = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		let rql = format!("from test::{}", table2);
		let mut sub2 = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(&format!("INSERT test::{} [{{ id: 1, name: 'alice' }}]", table1), None).await.unwrap();

		let change1 = recv_with_timeout(&mut sub1, 5000).await.expect("Should receive change from table1");
		assert_eq!(change1.ephemeral_subscription_id, sub1.ephemeral_subscription_id());
		assert!(recv_with_timeout(&mut sub2, 500).await.is_none(), "table1 must reach only its own handle");

		client.command(&format!("INSERT test::{} [{{ id: 2, value: 200 }}]", table2), None).await.unwrap();

		let change2 = recv_with_timeout(&mut sub2, 5000).await.expect("Should receive change from table2");
		assert_eq!(change2.ephemeral_subscription_id, sub2.ephemeral_subscription_id());
		assert!(recv_with_timeout(&mut sub1, 500).await.is_none(), "table2 must reach only its own handle");

		client.ephemeral_unsubscribe(&[sub1.ephemeral_subscription_id()]).await.unwrap();
		client.ephemeral_unsubscribe(&[sub2.ephemeral_subscription_id()]).await.unwrap();
		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_concurrent_5_plus_ephemeral_subscriptions() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let mut tables = Vec::new();
		let mut subs = Vec::new();

		for i in 0..NUM_TABLES {
			let table = unique_table_name(&format!("sub_conc_{}", i));
			create_test_table(&client, &table, &[("id", "int32"), ("value", "int32")]).await.unwrap();
			tables.push(table);
		}
		for table in &tables {
			let rql = format!("from test::{}", table);
			let sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&rql,
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);
			subs.push(sub);
		}

		for (i, table) in tables.iter().enumerate() {
			client.command(&format!("INSERT test::{} [{{ id: {}, value: {} }}]", table, i, i * 100), None)
				.await
				.unwrap();
		}

		let mut changes = Vec::new();
		for sub in &mut subs {
			changes.extend(recv_multiple_with_timeout(sub, 1, 15000).await);
		}
		assert_eq!(changes.len(), NUM_TABLES, "Should receive {} notifications", NUM_TABLES);

		let received_sub_ids: HashSet<_> =
			changes.iter().map(|c| c.ephemeral_subscription_id.as_str()).collect();
		for sub in &subs {
			assert!(
				received_sub_ids.contains(sub.ephemeral_subscription_id()),
				"Missing notification for {}",
				sub.ephemeral_subscription_id()
			);
		}

		for sub in &subs {
			client.ephemeral_unsubscribe(&[sub.ephemeral_subscription_id()]).await.unwrap();
		}
		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_reconnection_ephemeral_resubscribe_after_disconnect() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table = unique_table_name("sub_reconn");
		create_test_table(&client, &table, &[("id", "int32"), ("name", "utf8")]).await.unwrap();

		let rql = format!("from test::{}", table);
		let sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(!sub.ephemeral_subscription_id().is_empty(), "Ephemeral subscription ID should be defined");

		client.close().await.unwrap();

		let mut client2 =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client2.authenticate("mysecrettoken").await.unwrap();

		let rql = format!("from test::{}", table);
		let mut sub2 = client2
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client2.command(&format!("INSERT test::{} [{{ id: 1, name: 'after_reconnect' }}]", table), None)
			.await
			.unwrap();

		let change =
			recv_with_timeout(&mut sub2, 5000).await.expect("Should receive notification after reconnect");
		assert_eq!(change.ephemeral_subscription_id, sub2.ephemeral_subscription_id());

		let name_col = find_column(&change.body, "name").expect("name column should exist");
		assert_eq!(name_col.payload[0], "after_reconnect");

		client2.ephemeral_unsubscribe(&[sub2.ephemeral_subscription_id()]).await.unwrap();
		client2.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_reconnection_multiple_ephemeral_subscriptions() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let tables: Vec<String> = (0..3).map(|i| unique_table_name(&format!("sub_reconn_m{}", i))).collect();

		for table in &tables {
			create_test_table(&client, table, &[("id", "int32"), ("value", "int32")]).await.unwrap();
		}

		let mut subs = Vec::new();
		for table in &tables {
			let rql = format!("from test::{}", table);
			let sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&rql,
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);
			subs.push(sub);
		}

		client.close().await.unwrap();

		let mut client2 =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client2.authenticate("mysecrettoken").await.unwrap();

		let mut subs2 = Vec::new();
		for table in &tables {
			let rql = format!("from test::{}", table);
			let sub = client2
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&rql,
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);
			subs2.push(sub);
		}

		for (i, table) in tables.iter().enumerate() {
			client2.command(&format!("INSERT test::{} [{{ id: {}, value: {} }}]", table, i, i * 100), None)
				.await
				.unwrap();
		}

		let mut changes = Vec::new();
		for sub in &mut subs2 {
			changes.extend(recv_multiple_with_timeout(sub, 1, 10000).await);
		}
		assert_eq!(changes.len(), 3, "Should receive 3 notifications");

		let received_sub_ids: HashSet<_> =
			changes.iter().map(|c| c.ephemeral_subscription_id.as_str()).collect();
		for sub in &subs2 {
			assert!(received_sub_ids.contains(sub.ephemeral_subscription_id()));
		}

		for sub in &subs2 {
			client2.ephemeral_unsubscribe(&[sub.ephemeral_subscription_id()]).await.unwrap();
		}
		client2.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_error_invalid_query() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let rql = "INVALID RQL SYNTAX HERE";
		let result = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await;
		assert!(result.is_err(), "Should reject subscription with invalid query");

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_error_nonexistent_table() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let non_existent_table = format!("table_that_does_not_exist_{}", Clock::Real.now().to_epoch_millis());

		let rql = format!("from {}", non_existent_table);
		let result = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await;
		assert!(result.is_err(), "Should reject subscription to non-existent table");

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_error_invalid_ephemeral_subscription_id() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let fake_id = format!("fake-subscription-id-{}", Clock::Real.now().to_epoch_millis());

		// An unknown id may or may not error server-side; this only pins that it never panics.
		let _ = client.ephemeral_unsubscribe(&[fake_id.as_str()]).await;

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_cleanup_on_disconnect() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table = unique_table_name("sub_cleanup");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();

		let rql = format!("from test::{}", table);
		let _sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_no_callbacks_after_ephemeral_unsubscribe() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_no_cb", "id: int32, value: int32").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.client.ephemeral_unsubscribe(&[sub_id.as_str()]).await?;

		ctx.insert(&table, "{ id: 1, value: 100 }").await?;

		sleep(Duration::from_milliseconds(100).unwrap().to_std()).await;

		let change = ctx.recv_within(500).await;
		assert!(change.is_none(), "Should NOT receive callbacks after unsubscribe");

		ctx.client.close().await?;
		Ok(())
	});
}

#[test]
fn test_edge_empty_result_sets() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_empty", "id: int32, value: int32").await?;

		let rql = format!("from test::{} filter {{ id > 1000 }}", table);
		let mut sub = ctx
			.client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await?
			.remove(0);

		ctx.insert(&table, "{ id: 1, value: 100 }").await?;

		sleep(Duration::from_milliseconds(100).unwrap().to_std()).await;

		let change = recv_with_timeout(&mut sub, 500).await;
		assert!(change.is_none(), "Should not trigger callback for non-matching data");

		ctx.insert(&table, "{ id: 1001, value: 200 }").await?;

		let change = recv_with_timeout(&mut sub, 5000).await.expect("Should receive matching data");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload[0], "1001");

		let value_col = find_column(&change.body, "value").expect("value column should exist");
		assert_eq!(value_col.payload[0], "200");

		ctx.client.ephemeral_unsubscribe(&[sub.ephemeral_subscription_id()]).await?;
		ctx.client.close().await?;
		Ok(())
	});
}

#[test]
fn test_edge_large_batch_of_changes() {
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_large", "id: int32, value: int32").await?;
		let sub_id = ctx
			.ephemeral_subscribe(
				&table,
				EphemeralSubscriptionConfig {
					rows_max: Some(RowsMax::new(100)),
					..Default::default()
				},
			)
			.await?;

		let rows: Vec<String> = (0..100).map(|i| format!("{{ id: {}, value: {} }}", i, i * 10)).collect();
		ctx.insert(&table, &rows.join(", ")).await?;

		let change = ctx.recv().await.expect("Should receive batch notification");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload.len(), 100, "Should have 100 rows");

		assert!(id_col.payload.contains(&"0".to_string()));
		assert!(id_col.payload.contains(&"49".to_string()));
		assert!(id_col.payload.contains(&"99".to_string()));

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_stress_many_concurrent_clients() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut setup_client =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		setup_client.authenticate("mysecrettoken").await.unwrap();

		let shared_table = unique_table_name("stress_concurrent");
		create_test_table(&setup_client, &shared_table, &[("id", "int32")]).await.unwrap();
		setup_client.close().await.unwrap();

		let received_count = Arc::new(AtomicUsize::new(0));

		let mut handles = Vec::new();
		for client_idx in 0..NUM_CLIENTS_MANY {
			let table = shared_table.clone();
			let counter = Arc::clone(&received_count);

			let handle = tokio::spawn(async move {
				let mut client =
					WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await?;
				client.authenticate("mysecrettoken").await?;

				let rql = format!("from test::{}", table);
				let mut sub = client
					.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
						&rql,
						EphemeralSubscriptionConfig::default(),
					)])
					.await?
					.remove(0);

				let change = recv_with_timeout(&mut sub, 10000).await;
				if change.is_some() {
					counter.fetch_add(1, Ordering::SeqCst);
				}

				client.close().await?;
				Ok::<_, Box<dyn Error + Send + Sync>>(())
			});
			handles.push((client_idx, handle));
		}

		sleep(Duration::from_milliseconds(500).unwrap().to_std()).await;

		let mut trigger_client =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		trigger_client.authenticate("mysecrettoken").await.unwrap();
		trigger_client.command(&format!("INSERT test::{} [{{ id: 999 }}]", shared_table), None).await.unwrap();
		trigger_client.close().await.unwrap();

		for (idx, handle) in handles {
			match handle.await {
				Ok(Ok(())) => {}
				Ok(Err(e)) => eprintln!("Client {} failed: {}", idx, e),
				Err(e) => eprintln!("Client {} task panicked: {}", idx, e),
			}
		}

		let count = received_count.load(Ordering::SeqCst);
		assert_eq!(
			count, NUM_CLIENTS_MANY,
			"All {} clients should receive notification, got {}",
			NUM_CLIENTS_MANY, count
		);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_rapid_ephemeral_subscribe_unsubscribe() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();

		let table = unique_table_name("stress_rapid");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();

		for i in 0..NUM_CYCLES_RAPID {
			let rql = format!("from test::{}", table);
			let sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&rql,
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);
			client.ephemeral_unsubscribe(&[sub.ephemeral_subscription_id()]).await.unwrap();

			if (i + 1) % 25 == 0 {
				eprintln!("Completed {} rapid cycles", i + 1);
			}
		}

		let rql = format!("from test::{}", table);
		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(
			!sub.ephemeral_subscription_id().is_empty(),
			"Should get valid subscription after rapid cycles"
		);

		client.command(&format!("INSERT test::{} [{{ id: 999 }}]", table), None).await.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some(), "Should still receive changes after {} rapid cycles", NUM_CYCLES_RAPID);

		client.ephemeral_unsubscribe(&[sub.ephemeral_subscription_id()]).await.unwrap();
		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_client_disconnect_without_ephemeral_unsubscribe() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut setup_client =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		setup_client.authenticate("mysecrettoken").await.unwrap();

		let shared_table = unique_table_name("stress_disconnect");
		create_test_table(&setup_client, &shared_table, &[("id", "int32")]).await.unwrap();
		setup_client.close().await.unwrap();

		for i in 0..NUM_CLIENTS_DISCONNECT {
			let mut client =
				WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
			client.authenticate("mysecrettoken").await.unwrap();
			let rql = format!("from test::{}", shared_table);
			let _sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&rql,
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);

			// Dropping without unsubscribe simulates an abrupt disconnect.
			drop(client);

			if (i + 1) % 5 == 0 {
				eprintln!("Dropped {} clients abruptly", i + 1);
			}
		}

		// Give server time to clean up
		sleep(Duration::from_milliseconds(500).unwrap().to_std()).await;

		let mut new_client =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		new_client.authenticate("mysecrettoken").await.unwrap();

		let rql = format!("from test::{}", shared_table);
		let mut sub = new_client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(
			!sub.ephemeral_subscription_id().is_empty(),
			"New client should be able to subscribe after abrupt disconnects"
		);

		new_client.command(&format!("INSERT test::{} [{{ id: 1 }}]", shared_table), None).await.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some(), "New client should receive notification");

		new_client.ephemeral_unsubscribe(&[sub.ephemeral_subscription_id()]).await.unwrap();
		new_client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_concurrent_connect_disconnect() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut setup_client =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		setup_client.authenticate("mysecrettoken").await.unwrap();

		let mut tables = Vec::new();
		for i in 0..NUM_TASKS {
			let table = unique_table_name(&format!("stress_concurrent_{}", i));
			create_test_table(&setup_client, &table, &[("id", "int32")]).await.unwrap();
			tables.push(table);
		}
		setup_client.close().await.unwrap();

		let success_count = Arc::new(AtomicUsize::new(0));

		let mut handles = Vec::new();
		for (task_idx, table) in tables.iter().enumerate() {
			let table = table.clone();
			let counter = Arc::clone(&success_count);

			let handle = tokio::spawn(async move {
				for iter in 0..ITERATIONS_PER_TASK {
					let mut retries = 0;

					loop {
						let mut client = WsClient::connect(
							&format!("ws://[::1]:{}", port),
							WireFormat::Results,
						)
						.await?;
						client.authenticate("mysecrettoken").await?;

						let rql = format!("from test::{}", table);
						match client
							.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
								&rql,
								EphemeralSubscriptionConfig::default(),
							)])
							.await
						{
							Ok(subs) => {
								sleep(Duration::from_milliseconds(10)
									.unwrap()
									.to_std())
								.await;
								client.ephemeral_unsubscribe(&[
									subs[0].ephemeral_subscription_id()
								])
								.await?;
								client.close().await?;
								counter.fetch_add(1, Ordering::SeqCst);
								break;
							}
							Err(e) if retries < RETRIES_MAX
								&& e.to_string().contains("TXN_001") =>
							{
								retries += 1;
								client.close().await?;
								sleep(Duration::from_milliseconds(10 * retries as i64)
									.unwrap()
									.to_std())
								.await;
								continue;
							}
							Err(e) => {
								client.close().await?;
								return Err(e.into());
							}
						}
					}

					if iter == ITERATIONS_PER_TASK - 1 {
						eprintln!(
							"Task {} completed all {} iterations",
							task_idx, ITERATIONS_PER_TASK
						);
					}
				}
				Ok::<_, Box<dyn Error + Send + Sync>>(())
			});
			handles.push((task_idx, handle));
		}

		for (idx, handle) in handles {
			match handle.await {
				Ok(Ok(())) => {}
				Ok(Err(e)) => eprintln!("Task {} failed: {}", idx, e),
				Err(e) => eprintln!("Task {} panicked: {}", idx, e),
			}
		}

		let count = success_count.load(Ordering::SeqCst);
		let expected = NUM_TASKS * ITERATIONS_PER_TASK;
		assert_eq!(count, expected, "All {} connect/disconnect cycles should succeed, got {}", expected, count);

		let mut final_client =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		final_client.authenticate("mysecrettoken").await.unwrap();

		let rql = format!("from test::{}", tables[0]);
		let mut sub = final_client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&rql,
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(!sub.ephemeral_subscription_id().is_empty(), "Server should still accept new subscriptions");

		final_client.command(&format!("INSERT test::{} [{{ id: 1 }}]", tables[0]), None).await.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some(), "Server should still deliver notifications after stress test");

		final_client.ephemeral_unsubscribe(&[sub.ephemeral_subscription_id()]).await.unwrap();
		final_client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_connection_churn() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		for i in 0..NUM_CONNECTIONS {
			let mut client =
				WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
			client.authenticate("mysecrettoken").await.unwrap();
			client.close().await.unwrap();

			if (i + 1) % 10 == 0 {
				eprintln!("Rapid connect/disconnect: {} completed", i + 1);
			}
		}

		let mut final_client =
			WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
		final_client.authenticate("mysecrettoken").await.unwrap();

		let _ = final_client.command("create namespace stress_test_ns", None).await;

		final_client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_connect_query_disconnect_cycles() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		for i in 0..NUM_CYCLES_CONNECT {
			let mut client =
				WsClient::connect(&format!("ws://[::1]:{}", port), WireFormat::Results).await.unwrap();
			client.authenticate("mysecrettoken").await.unwrap();

			let _ = client.command("create namespace stress_test_ns", None).await;

			client.close().await.unwrap();

			if (i + 1) % 10 == 0 {
				eprintln!("Connect/query/disconnect: {} completed", i + 1);
			}
		}
	});

	cleanup_server(Some(server));
}

#[test]
fn test_row_number_is_stable_across_insert_update_remove() {
	// A subscriber keys its local state on the row number, so the identity it inserts under must
	// be the identity it later updates and finally removes; if it drifted, the client would leak
	// the stale row and delete one it never saw.
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_rownum_life", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'a' }").await?;
		let insert = ctx.recv().await.expect("insert change");
		let inserted = get_row_numbers(&insert.body);
		assert_eq!(inserted.len(), 1, "the insert must carry exactly one row number");
		assert_eq!(get_op_value(&insert.body, 0), Some(1));

		ctx.update(&table, "id == 1", "name: 'b'").await?;
		let update = ctx.recv().await.expect("update change");
		assert_eq!(get_op_value(&update.body, 0), Some(2));
		assert_eq!(get_row_numbers(&update.body), inserted, "an update must not mint a new identity");

		ctx.delete(&table, "id == 1").await?;
		let remove = ctx.recv().await.expect("remove change");
		assert_eq!(get_op_value(&remove.body, 0), Some(3));
		assert_eq!(get_row_numbers(&remove.body), inserted, "a remove must name the row that was inserted");

		ctx.close(&sub_id).await
	});
}

#[test]
fn test_user_id_column_is_independent_of_the_row_number() {
	// `id` is an ordinary user column: it may repeat and it carries no identity. Keying on it
	// would make two rows sharing an `id` indistinguishable, which is exactly what the row number
	// exists to prevent.
	EphemeralSubscriptionTestHarness::run(|mut ctx| async move {
		let table = ctx.create_table("sub_rownum_vs_id", "id: int32, name: utf8").await?;
		let sub_id = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 5, name: 'a' }, { id: 5, name: 'b' }").await?;
		let change = ctx.recv().await.expect("insert change");

		let id_col = find_column(&change.body, "id").expect("id column should exist");
		assert_eq!(id_col.payload, vec!["5".to_string(), "5".to_string()], "both rows share one user id");

		let row_numbers = get_row_numbers(&change.body);
		assert_eq!(row_numbers.len(), 2, "every row must carry its own row number");
		assert_ne!(row_numbers[0], row_numbers[1], "two rows sharing a user id must still be distinguishable");

		assert!(
			!id_col.payload.iter().any(|v| row_numbers.iter().any(|rn| rn.to_string() == *v)),
			"the row number must not be sourced from the user id column"
		);

		ctx.close(&sub_id).await
	});
}
