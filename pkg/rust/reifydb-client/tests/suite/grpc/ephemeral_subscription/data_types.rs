// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{f32::consts::PI, f64::consts::E, sync::Arc};

use reifydb_client::{EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, Value, WireFormat};
use tokio::runtime::Runtime;

use super::{create_test_table, find_column, recv_with_timeout, unique_table_name};
use crate::common::{cleanup_server, create_server_instance, start_server_and_get_grpc_port};

#[test]
fn test_ephemeral_subscription_int_types() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_int_types");
		create_test_table(
			&client,
			&table,
			&[("i1", "int8"), ("i2", "int16"), ("i4", "int32"), ("i8", "int64")],
		)
		.await
		.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(
			&format!(
				"INSERT test::{} [{{ i1: 127, i2: 32767, i4: 2147483647, i8: 9223372036854775807 }}]",
				table
			),
			None,
		)
		.await
		.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some());

		let result_set = &change.unwrap().changes[0].result_set;
		assert_eq!(find_column(result_set, "i1").unwrap().1[0].clone(), Value::Int8(127));
		assert_eq!(find_column(result_set, "i2").unwrap().1[0].clone(), Value::Int16(32767));
		assert_eq!(find_column(result_set, "i4").unwrap().1[0].clone(), Value::Int32(2147483647));
		assert_eq!(find_column(result_set, "i8").unwrap().1[0].clone(), Value::Int64(9223372036854775807));

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_ephemeral_subscription_uint_types() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_uint_types");
		create_test_table(
			&client,
			&table,
			&[("u1", "uint8"), ("u2", "uint16"), ("u4", "uint32"), ("u8", "uint64")],
		)
		.await
		.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(
			&format!(
				"INSERT test::{} [{{ u1: 255, u2: 65535, u4: 4294967295, u8: 18446744073709551615 }}]",
				table
			),
			None,
		)
		.await
		.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some());

		let result_set = &change.unwrap().changes[0].result_set;
		assert_eq!(find_column(result_set, "u1").unwrap().1[0].clone(), Value::Uint8(255));
		assert_eq!(find_column(result_set, "u2").unwrap().1[0].clone(), Value::Uint16(65535));
		assert_eq!(find_column(result_set, "u4").unwrap().1[0].clone(), Value::Uint32(4294967295));
		assert_eq!(find_column(result_set, "u8").unwrap().1[0].clone(), Value::Uint64(18446744073709551615));

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_ephemeral_subscription_float_types() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_float_types");
		create_test_table(&client, &table, &[("f4", "float32"), ("f8", "float64")]).await.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(&format!("INSERT test::{} [{{ f4: {}, f8: {} }}]", table, PI, E), None).await.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some());

		let result_set = &change.unwrap().changes[0].result_set;
		let f4_val = match find_column(result_set, "f4").unwrap().1[0].clone() {
			Value::Float32(v) => *v,
			other => panic!("Expected Float32, got {:?}", other),
		};
		let f8_val = match find_column(result_set, "f8").unwrap().1[0].clone() {
			Value::Float64(v) => *v,
			other => panic!("Expected Float64, got {:?}", other),
		};

		assert!((f4_val - PI).abs() < 0.01);
		assert!((f8_val - E).abs() < 0.0001);

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_ephemeral_subscription_string_types() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_string");
		create_test_table(&client, &table, &[("s", "utf8"), ("s2", "utf8")]).await.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(&format!("INSERT test::{} [{{ s: 'hello world', s2: 'test data' }}]", table), None)
			.await
			.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some());

		let result_set = &change.unwrap().changes[0].result_set;
		assert_eq!(find_column(result_set, "s").unwrap().1[0].clone(), Value::Utf8("hello world".to_string()));
		assert_eq!(find_column(result_set, "s2").unwrap().1[0].clone(), Value::Utf8("test data".to_string()));

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_ephemeral_subscription_temporal() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_temporal");
		create_test_table(&client, &table, &[("d", "date"), ("t", "time"), ("dt", "datetime")]).await.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		// Use quoted strings for temporal values (will be cast to temporal types)
		client.command(
			&format!(
				"INSERT test::{} [{{ d: '2025-01-15', t: '14:30:00', dt: '2025-01-15T14:30:00Z' }}]",
				table
			),
			None,
		)
		.await
		.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some());

		let result_set = &change.unwrap().changes[0].result_set;
		let d_val = find_column(result_set, "d").unwrap().1[0].clone();
		assert!(matches!(d_val, Value::Date(_)), "Expected Date value, got {:?}", d_val);

		let t_val = find_column(result_set, "t").unwrap().1[0].clone();
		assert!(matches!(t_val, Value::Time(_)), "Expected Time value, got {:?}", t_val);

		drop(sub);
	});

	cleanup_server(Some(server));
}

#[test]
fn test_ephemeral_subscription_uuid() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_grpc_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			GrpcClient::connect(&format!("http://[::1]:{}", port), WireFormat::Rbcf).await.unwrap();
		client.authenticate("mysecrettoken");

		let table = unique_table_name("sub_uuid");
		create_test_table(&client, &table, &[("u4", "uuid4"), ("u7", "uuid7")]).await.unwrap();

		let mut sub = client
			.ephemeral_subscribe(&[EphemeralSubscribeItem::new(
				&format!("from test::{}", table),
				EphemeralSubscriptionConfig::default(),
			)])
			.await
			.unwrap()
			.remove(0);

		client.command(
			&format!(
				"INSERT test::{} [{{ u4: 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', u7: '019478f0-d3af-7e22-9d7a-f8d7c7a3b3c4' }}]",
				table
			),
			None,
		)
		.await
		.unwrap();

		let change = recv_with_timeout(&mut sub, 5000).await;
		assert!(change.is_some());

		let result_set = &change.unwrap().changes[0].result_set;
		let u4_val = find_column(result_set, "u4").unwrap().1[0].clone();
		let u7_val = find_column(result_set, "u7").unwrap().1[0].clone();

		assert!(matches!(u4_val, Value::Uuid4(_)), "Expected Uuid4 value, got {:?}", u4_val);
		assert!(matches!(u7_val, Value::Uuid7(_)), "Expected Uuid7 value, got {:?}", u7_val);

		let u4_str = format!("{}", u4_val);
		let u7_str = format!("{}", u7_val);
		assert!(u4_str.contains("-"), "UUID4 should contain hyphens");
		assert!(u7_str.contains("-"), "UUID7 should contain hyphens");

		drop(sub);
	});

	cleanup_server(Some(server));
}
