// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_client::{EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, Value, WireFormat};
use tokio::runtime::Runtime;

use crate::{
	common::{cleanup_server, create_server_instance, start_server_and_get_grpc_port},
	grpc::ephemeral_subscription::{create_test_table, find_column, recv_with_timeout, unique_table_name},
};

#[test]
fn test_filtered_ephemeral_subscription() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_filter");
		create_test_table(&client, &table, &[("id", "int32"), ("value", "int32")]).await.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{} filter {{ id > 10 }}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(&format!("INSERT test::{} [{{ id: 15, value: 150 }}]", table), None).await.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some(), "Should receive matching insert");

		let change = change.unwrap();
		let id_col = find_column(&change.changes[0].result_set, "id").unwrap();
		assert_eq!(id_col.1[0].clone(), Value::Int32(15));

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_no_callback_for_non_matching() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_no_match");
		create_test_table(&client, &table, &[("id", "int32"), ("value", "int32")]).await.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{} filter {{ id > 100 }}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(&format!("INSERT test::{} [{{ id: 5, value: 50 }}]", table), None).await.unwrap();

		let result_sets = recv_with_timeout(&mut sub, 500).await;
		assert!(result_sets.is_none(), "Should NOT receive notification for non-matching insert");

		drop(sub);
	});

	cleanup_server(Some(server));
}
