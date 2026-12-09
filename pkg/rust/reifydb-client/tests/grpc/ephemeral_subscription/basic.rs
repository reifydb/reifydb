// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_client::{EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, WireFormat};
use tokio::runtime::Runtime;

use crate::{
	common::{cleanup_server, create_server_instance, start_server_and_get_grpc_port},
	grpc::ephemeral_subscription::{create_test_table, recv_with_timeout, unique_table_name},
};

#[test]
fn test_ephemeral_subscribe_returns_subscription_id() {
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
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);
		assert!(!sub.ephemeral_subscription_id().is_empty(), "Ephemeral subscription ID should be > 0");

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_drop_ephemeral_subscription_cleans_up() {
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
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_ephemeral_subscribe_invalid_query() {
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
		assert!(result.is_err(), "Invalid query should return error");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_ephemeral_subscribe_nonexistent_table() {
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
				"from nonexistent_table_xyz_12345",
				EphemeralSubscriptionConfig::default(),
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
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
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
