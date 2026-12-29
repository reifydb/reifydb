// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_client::{WireFormat, WsClient};
use tokio::runtime::Runtime;

use super::assert_duration;
use crate::common::{cleanup_server, create_server_instance, start_server_and_get_ws_port};

fn run_with_format<F, Fut>(format: WireFormat, test_fn: F)
where
	F: FnOnce(WsClient) -> Fut,
	Fut: std::future::Future<Output = ()>,
{
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), format).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();
		test_fn(client).await;
	});

	cleanup_server(Some(server));
}

#[test]
fn admin_with_meta_json() {
	run_with_format(WireFormat::Results, |client| async move {
		let result = client.admin_with_meta(";", None).await.unwrap();
		let meta = result.meta.expect("meta should be populated");
		assert_eq!(meta.fingerprint, "0x99aa06d3014798d86001c324468d497f");
		assert_duration(&meta.duration);
		client.close().await.unwrap();
	});
}

#[test]
fn command_with_meta_json() {
	run_with_format(WireFormat::Results, |client| async move {
		let result = client.command_with_meta(";", None).await.unwrap();
		let meta = result.meta.expect("meta should be populated");
		assert_eq!(meta.fingerprint, "0x99aa06d3014798d86001c324468d497f");
		assert_duration(&meta.duration);
		client.close().await.unwrap();
	});
}

#[test]
fn query_with_meta_json() {
	run_with_format(WireFormat::Results, |client| async move {
		let result = client.query_with_meta("MAP {v: 1}", None).await.unwrap();
		let meta = result.meta.expect("meta should be populated");
		assert_eq!(meta.fingerprint, "0xa5d375fb051630c832babaf34650804a");
		assert_duration(&meta.duration);
		assert_eq!(result.result_sets.len(), 1);
		client.close().await.unwrap();
	});
}

#[test]
fn admin_with_meta_rbcf() {
	run_with_format(WireFormat::Rbcf, |client| async move {
		let result = client.admin_with_meta(";", None).await.unwrap();
		let meta = result.meta.expect("meta should be populated");
		assert_eq!(meta.fingerprint, "0x99aa06d3014798d86001c324468d497f");
		assert_duration(&meta.duration);
		client.close().await.unwrap();
	});
}

#[test]
fn command_with_meta_rbcf() {
	run_with_format(WireFormat::Rbcf, |client| async move {
		let result = client.command_with_meta(";", None).await.unwrap();
		let meta = result.meta.expect("meta should be populated");
		assert_eq!(meta.fingerprint, "0x99aa06d3014798d86001c324468d497f");
		assert_duration(&meta.duration);
		client.close().await.unwrap();
	});
}

#[test]
fn query_with_meta_rbcf() {
	run_with_format(WireFormat::Rbcf, |client| async move {
		let result = client.query_with_meta("MAP {v: 1}", None).await.unwrap();
		let meta = result.meta.expect("meta should be populated");
		assert_eq!(meta.fingerprint, "0xa5d375fb051630c832babaf34650804a");
		assert_duration(&meta.duration);
		assert_eq!(result.result_sets.len(), 1);
		client.close().await.unwrap();
	});
}

#[test]
fn bare_query_drops_meta() {
	run_with_format(WireFormat::Results, |client| async move {
		let result_sets = client.query("MAP {v: 1}", None).await.unwrap();
		assert_eq!(result_sets.len(), 1);
		client.close().await.unwrap();
	});
}
