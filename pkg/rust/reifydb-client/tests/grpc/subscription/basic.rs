// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_client::{GrpcClient, SubscribeItem, SubscriptionConfig, WireFormat};
use tokio::runtime::Runtime;

use crate::{
	common::{cleanup_server, create_server_instance, start_server_and_get_grpc_port},
	grpc::subscription::{create_test_table, recv_with_timeout, unique_table_name},
};

#[test]
fn test_subscribe_returns_subscription_id() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_basic");
		create_test_table(&client, &table, &[("id", "int32"), ("name", "utf8")]).await.unwrap();

		let sub = client
			.subscribe(&[SubscribeItem::new(
				&format!("from test::{}", table),
				SubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(!sub.subscription_id().is_empty(), "Subscription ID should be > 0");

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_drop_subscription_cleans_up() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_unsub");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();

		let sub = client
			.subscribe(&[SubscribeItem::new(
				&format!("from test::{}", table),
				SubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_subscribe_invalid_query() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let result = client
			.subscribe(&[SubscribeItem::new("INVALID RQL SYNTAX HERE", SubscriptionConfig::default())])
			.await;
		assert!(result.is_err(), "Invalid query should return error");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_subscribe_nonexistent_table() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let result = client
			.subscribe(&[SubscribeItem::new(
				"from nonexistent_table_xyz_12345",
				SubscriptionConfig::default(),
			)])
			.await;
		assert!(result.is_err(), "Non-existent table should return error");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_recv_with_timeout_returns_none_when_empty() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_try_recv");
		create_test_table(&client, &table, &[("id", "int32")]).await.unwrap();

		let mut sub = client
			.subscribe(&[SubscribeItem::new(
				&format!("from test::{}", table),
				SubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		let result = recv_with_timeout(&mut sub, 500).await;
		assert!(result.is_none(), "recv should return None when no changes pending");

		drop(sub);
	});

	cleanup_server(Some(server));
}
