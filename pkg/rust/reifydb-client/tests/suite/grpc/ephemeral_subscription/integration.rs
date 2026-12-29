// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error::Error,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
};

use reifydb::runtime::context::clock::Clock;
use reifydb_client::{ChangeKind, EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, Value, WireFormat};
use reifydb_value::value::{duration::Duration, ephemeral_subscription::rows_max::RowsMax};
use tokio::{runtime::Runtime, time::sleep};

use crate::{
	common::{cleanup_server, create_server_instance, start_server_and_get_grpc_port},
	grpc::ephemeral_subscription::{
		EphemeralSubscriptionTestHarness, TestContext, create_test_table, find_column, recv_with_timeout,
		unique_table_name,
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
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_basic", "id: int32, name: utf8, value: int32").await?;
		let sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		assert!(!sub.ephemeral_subscription_id().is_empty(), "Ephemeral subscription ID should be > 0");

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_basic_drop_ephemeral_subscription_success() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_unsub", "id: int32, name: utf8").await?;
		let sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		assert!(!sub.ephemeral_subscription_id().is_empty(), "Ephemeral subscription ID should be > 0");

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_basic_receive_insert_notifications() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_insert", "id: int32, name: utf8, value: int32").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'test', value: 100 }").await?;

		let change = TestContext::recv(&mut sub).await.expect("Should receive insert notification");
		let result_set = &change.changes[0].result_set;

		let id_col = find_column(result_set, "id").expect("id column should exist");
		assert_eq!(id_col.1[0].clone(), Value::Int32(1));

		let name_col = find_column(result_set, "name").expect("name column should exist");
		assert_eq!(name_col.1[0].clone(), Value::Utf8("test".to_string()));

		let value_col = find_column(result_set, "value").expect("value column should exist");
		assert_eq!(value_col.1[0].clone(), Value::Int32(100));

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_op_insert_callback() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_op_insert", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }").await?;

		let change = TestContext::recv(&mut sub).await.expect("Should receive insert notification");
		let result_set = &change.changes[0].result_set;

		assert_eq!(change.changes[0].kind, ChangeKind::Insert, "kind should be Insert");

		let id_col = find_column(result_set, "id").expect("id column should exist");
		assert_eq!(id_col.1.len(), 2, "Should have 2 rows");

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_op_update_callback() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_op_update", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }").await?;
		let insert_change = TestContext::recv(&mut sub).await.expect("Should receive insert notification");
		assert_eq!(insert_change.changes[0].kind, ChangeKind::Insert, "kind should be Insert");

		ctx.update(&table, "id == 1", "id: id, name: 'alice_updated'").await?;

		let update_change = TestContext::recv(&mut sub).await.expect("Should receive update notification");
		let result_set = &update_change.changes[0].result_set;
		assert_eq!(update_change.changes[0].kind, ChangeKind::Update, "kind should be Update");

		let name_col = find_column(result_set, "name").expect("name column should exist");
		assert_eq!(name_col.1[0].clone(), Value::Utf8("alice_updated".to_string()));

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_op_remove_callback() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_op_remove", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }, { id: 2, name: 'bob' }").await?;
		let insert_change = TestContext::recv(&mut sub).await.expect("Should receive insert notification");
		assert_eq!(insert_change.changes[0].kind, ChangeKind::Insert, "kind should be Insert");

		ctx.delete(&table, "id == 1").await?;

		let delete_change = TestContext::recv(&mut sub).await.expect("Should receive delete notification");
		let _result_set = &delete_change.changes[0].result_set;
		assert_eq!(delete_change.changes[0].kind, ChangeKind::Remove, "kind should be Remove");

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_op_multiple_types_in_sequence() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_op_multi", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		ctx.insert(&table, "{ id: 1, name: 'alice' }").await?;
		let insert_change = TestContext::recv(&mut sub).await.expect("Should receive insert");
		assert_eq!(insert_change.changes[0].kind, ChangeKind::Insert);

		ctx.update(&table, "id == 1", "id: id, name: 'alice_updated'").await?;
		let update_change = TestContext::recv(&mut sub).await.expect("Should receive update");
		assert_eq!(update_change.changes[0].kind, ChangeKind::Update);

		ctx.delete(&table, "id == 1").await?;
		let delete_change = TestContext::recv(&mut sub).await.expect("Should receive delete");
		assert_eq!(delete_change.changes[0].kind, ChangeKind::Remove);

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_op_batch_consecutive_rows() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_op_batch", "id: int32, name: utf8").await?;
		let mut sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		let rows: Vec<String> = (1..=10).map(|i| format!("{{ id: {}, name: 'user{}' }}", i, i)).collect();
		ctx.insert(&table, &rows.join(", ")).await?;

		let change = TestContext::recv(&mut sub).await.expect("Should receive batch notification");
		let result_set = &change.changes[0].result_set;

		// One command must arrive as one notification carrying all ten rows, not ten pushes.
		let id_col = find_column(result_set, "id").expect("id column should exist");
		assert_eq!(id_col.1.len(), 10, "Should have 10 rows");

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_concurrent_multiple_ephemeral_subscriptions() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table1 = unique_table_name("sub_conc_1");
		let table2 = unique_table_name("sub_conc_2");

		create_test_table(&client, &table1, &[("id", "int32"), ("name", "utf8")]).await.unwrap();
		create_test_table(&client, &table2, &[("id", "int32"), ("value", "int32")]).await.unwrap();

		let mut sub1 = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table1),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		let mut sub2 = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table2),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(&format!("INSERT test::{} [{{ id: 1, name: 'alice' }}]", table1), None).await.unwrap();

		recv_with_timeout(&mut sub1, 5000).await.expect("Should receive change from table1");

		client.command(&format!("INSERT test::{} [{{ id: 2, value: 200 }}]", table2), None).await.unwrap();

		recv_with_timeout(&mut sub2, 5000).await.expect("Should receive change from table2");

		drop(sub1);
		drop(sub2);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_concurrent_5_plus_ephemeral_subscriptions() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let mut tables = Vec::new();
		let mut subs = Vec::new();

		for i in 0..NUM_TABLES {
			let table = unique_table_name(&format!("sub_conc_{}", i));
			create_test_table(&client, &table, &[("id", "int32"), ("value", "int32")]).await.unwrap();
			tables.push(table);
		}
		for table in &tables {
			let sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&format!("from test::{}", table),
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

		// Each gRPC subscription is its own stream, so each is drained separately.
		let mut received = 0;
		for sub in &mut subs {
			let change = recv_with_timeout(sub, 15000).await;
			if change.is_some() {
				received += 1;
			}
		}
		assert_eq!(received, NUM_TABLES, "Should receive {} notifications", NUM_TABLES);

		drop(subs);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_reconnection_ephemeral_resubscribe_after_disconnect() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_reconn");
		create_test_table(&client, &table, &[("id", "int32"), ("name", "utf8")]).await.unwrap();

		let sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(!sub.ephemeral_subscription_id().is_empty(), "Ephemeral subscription ID should be > 0");

		drop(sub);
		drop(client);

		let mut client2 =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client2.authenticate("mysecrettoken");

		let mut sub2 = client2
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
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
		let result_set = &change.changes[0].result_set;

		let name_col = find_column(result_set, "name").expect("name column should exist");
		assert_eq!(name_col.1[0].clone(), Value::Utf8("after_reconnect".to_string()));

		drop(sub2);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_reconnection_multiple_ephemeral_subscriptions() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let tables: Vec<String> = (0..3).map(|i| unique_table_name(&format!("sub_reconn_m{}", i))).collect();

		for table in &tables {
			create_test_table(&client, table, &[("id", "int32"), ("value", "int32")]).await.unwrap();
		}

		let mut subs = Vec::new();
		for table in &tables {
			let sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&format!("from test::{}", table),
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);
			subs.push(sub);
		}

		drop(subs);
		drop(client);

		let mut client2 =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client2.authenticate("mysecrettoken");

		let mut subs2 = Vec::new();
		for table in &tables {
			let sub = client2
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&format!("from test::{}", table),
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

		let mut received = 0;
		for sub in &mut subs2 {
			let change = recv_with_timeout(sub, 10000).await;
			if change.is_some() {
				received += 1;
			}
		}
		assert_eq!(received, 3, "Should receive 3 notifications");

		drop(subs2);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_error_invalid_query() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let result = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				"INVALID RQL SYNTAX HERE",
				EphemeralSubscriptionConfig::default(),
			)])
			.await;
		assert!(result.is_err(), "Should reject subscription with invalid query");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_error_nonexistent_table() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let non_existent_table = format!("table_that_does_not_exist_{}", Clock::Real.now().to_epoch_millis());

		let result = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from {}", non_existent_table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await;
		assert!(result.is_err(), "Should reject subscription to non-existent table");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_cleanup_on_disconnect() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_cleanup");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();

		let _sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		drop(_sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_no_callbacks_after_drop() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_no_cb", "id: int32, value: int32").await?;
		let sub = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		drop(sub);

		ctx.insert(&table, "{ id: 1, value: 100 }").await?;

		sleep(Duration::from_milliseconds(100).unwrap().to_std()).await;

		// Without hydrate a new subscription must not replay an earlier insert.
		let mut sub2 = ctx.ephemeral_subscribe(&table, EphemeralSubscriptionConfig::default()).await?;

		let change = recv_with_timeout(&mut sub2, 500).await;
		assert!(change.is_none(), "a fresh subscription must start empty");

		drop(sub2);
		Ok(())
	});
}

#[test]
fn test_edge_empty_result_sets() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_empty", "id: int32, value: int32").await?;

		let mut sub = ctx
			.client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{} filter {{ id > 1000 }}", table),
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
		let result_set = &change.changes[0].result_set;

		let id_col = find_column(result_set, "id").expect("id column should exist");
		assert_eq!(id_col.1[0].clone(), Value::Int32(1001));

		let value_col = find_column(result_set, "value").expect("value column should exist");
		assert_eq!(value_col.1[0].clone(), Value::Int32(200));

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_edge_large_batch_of_changes() {
	EphemeralSubscriptionTestHarness::run(|ctx| async move {
		let table = ctx.create_table("sub_large", "id: int32, value: int32").await?;
		let mut sub = ctx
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

		let change = TestContext::recv(&mut sub).await.expect("Should receive batch notification");
		let result_set = &change.changes[0].result_set;

		let id_col = find_column(result_set, "id").expect("id column should exist");
		assert_eq!(id_col.1.len(), 100, "Should have 100 rows");

		drop(sub);
		Ok(())
	});
}

#[test]
fn test_stress_many_concurrent_clients() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut setup_client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		setup_client.authenticate("mysecrettoken");

		let shared_table = unique_table_name("stress_concurrent");
		create_test_table(&setup_client, &shared_table, &[("id", "int32")]).await.unwrap();
		drop(setup_client);

		let received_count = Arc::new(AtomicUsize::new(0));

		let mut handles = Vec::new();
		for client_idx in 0..NUM_CLIENTS_MANY {
			let table = shared_table.clone();
			let counter = Arc::clone(&received_count);

			let handle = tokio::spawn(async move {
				let mut client =
					GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf)
						.await?;
				client.authenticate("mysecrettoken");

				let mut sub = client
					.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
						&format!("from test::{}", table),
						EphemeralSubscriptionConfig::default(),
					)])
					.await?
					.remove(0);

				let change = recv_with_timeout(&mut sub, 10000).await;
				if change.is_some() {
					counter.fetch_add(1, Ordering::SeqCst);
				}

				drop(sub);
				drop(client);
				Ok::<_, Box<dyn Error + Send + Sync>>(())
			});
			handles.push((client_idx, handle));
		}

		sleep(Duration::from_milliseconds(500).unwrap().to_std()).await;

		let mut trigger_client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		trigger_client.authenticate("mysecrettoken");
		trigger_client.command(&format!("INSERT test::{} [{{ id: 999 }}]", shared_table), None).await.unwrap();
		drop(trigger_client);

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
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("stress_rapid");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();

		for i in 0..NUM_CYCLES_RAPID {
			let sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&format!("from test::{}", table),
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);
			drop(sub);

			if (i + 1) % 25 == 0 {
				eprintln!("Completed {} rapid cycles", i + 1);
			}
		}

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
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

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_client_disconnect_without_ephemeral_unsubscribe() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut setup_client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		setup_client.authenticate("mysecrettoken");

		let shared_table = unique_table_name("stress_disconnect");
		create_test_table(&setup_client, &shared_table, &[("id", "int32")]).await.unwrap();
		drop(setup_client);

		for i in 0..NUM_CLIENTS_DISCONNECT {
			let mut client =
				GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
			client.authenticate("mysecrettoken");
			let sub = client
				.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
					&format!("from test::{}", shared_table),
					EphemeralSubscriptionConfig::default(),
				)])
				.await
				.unwrap()
				.remove(0);

			// Dropping both without cleanup simulates an abrupt disconnect.
			drop(sub);
			drop(client);

			if (i + 1) % 5 == 0 {
				eprintln!("Dropped {} clients abruptly", i + 1);
			}
		}

		sleep(Duration::from_milliseconds(500).unwrap().to_std()).await;

		let mut new_client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		new_client.authenticate("mysecrettoken");

		let mut sub = new_client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", shared_table),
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

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_concurrent_connect_disconnect() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut setup_client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		setup_client.authenticate("mysecrettoken");

		let mut tables = Vec::new();
		for i in 0..NUM_TASKS {
			let table = unique_table_name(&format!("stress_concurrent_{}", i));
			create_test_table(&setup_client, &table, &[("id", "int32")]).await.unwrap();
			tables.push(table);
		}
		drop(setup_client);

		let success_count = Arc::new(AtomicUsize::new(0));

		let mut handles = Vec::new();
		for (task_idx, table) in tables.iter().enumerate() {
			let table = table.clone();
			let counter = Arc::clone(&success_count);

			let handle = tokio::spawn(async move {
				for iter in 0..ITERATIONS_PER_TASK {
					let mut retries = 0;

					loop {
						let mut client = GrpcClient::connect(
							&format!("http://[::1]:{}", port),
							WireFormat::Rbcf,
						)
						.await?;
						client.authenticate("mysecrettoken");

						match client
							.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
								&format!("from test::{}", table),
								EphemeralSubscriptionConfig::default(),
							)])
							.await
						{
							Ok(sub) => {
								sleep(Duration::from_milliseconds(10)
									.unwrap()
									.to_std())
								.await;
								drop(sub);
								drop(client);
								counter.fetch_add(1, Ordering::SeqCst);
								break;
							}
							Err(e) if retries < RETRIES_MAX
								&& e.to_string().contains("TXN_001") =>
							{
								retries += 1;
								drop(client);
								sleep(Duration::from_milliseconds(10 * retries as i64)
									.unwrap()
									.to_std())
								.await;
								continue;
							}
							Err(e) => {
								drop(client);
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
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		final_client.authenticate("mysecrettoken");

		let mut sub = final_client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", tables[0]),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(!sub.ephemeral_subscription_id().is_empty(), "Server should still accept new subscriptions");

		final_client.command(&format!("INSERT test::{} [{{ id: 1 }}]", tables[0]), None).await.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some(), "Server should still deliver notifications after stress test");

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_connection_churn() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		for i in 0..NUM_CONNECTIONS {
			let mut client =
				GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
			client.authenticate("mysecrettoken");
			drop(client);

			if (i + 1) % 10 == 0 {
				eprintln!("Rapid connect/disconnect: {} completed", i + 1);
			}
		}

		let mut final_client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		final_client.authenticate("mysecrettoken");

		let _ = final_client.command("create namespace stress_test_ns", None).await;

		drop(final_client);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_stress_connect_query_disconnect_cycles() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		for i in 0..NUM_CYCLES_CONNECT {
			let mut client =
				GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
			client.authenticate("mysecrettoken");

			let _ = client.command("create namespace stress_test_ns", None).await;

			drop(client);

			if (i + 1) % 10 == 0 {
				eprintln!("Connect/query/disconnect: {} completed", i + 1);
			}
		}
	});

	cleanup_server(Some(server));
}
