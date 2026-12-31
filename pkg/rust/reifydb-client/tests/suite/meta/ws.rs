// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb::{ServerRuntimeConfig, WalMode, WithSubsystem, server};
use reifydb_client::{WireFormat, WsClient};
use reifydb_value::value::duration::Duration;
use tokio::{runtime::Runtime, time::sleep};

use super::assert_duration;
use crate::common::{cleanup_server, create_server_instance, start_server_and_get_ws_port};

const VERSIONS_SETUP: &str = "CREATE NAMESPACE meta_versions; CREATE TABLE meta_versions::t { id: int32 }";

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

fn run_with_sync_wal<F, Fut>(format: WireFormat, test_fn: F)
where
	F: FnOnce(WsClient) -> Fut,
	Fut: std::future::Future<Output = ()>,
{
	// The log must sync before a commit returns, otherwise the durable bound below cannot hold.
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let _ = rustls::crypto::ring::default_provider().install_default();
	let mut server = server::memory()
		.with_runtime_config(ServerRuntimeConfig::default().seeded(0))
		.with_wal(|wal| wal.mode(WalMode::Sync))
		.with_flow(|f| f)
		.with_grpc(|grpc| grpc.admin_bind_addr("[::1]:0"))
		.with_http(|http| http.admin_bind_addr("::1:0"))
		.with_ws(|ws| ws.admin_bind_addr("::1:0"))
		.build()
		.unwrap();
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), format).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();
		test_fn(client).await;
	});

	cleanup_server(Some(server));
}

fn run_with_async_wal<F, Fut>(format: WireFormat, test_fn: F)
where
	F: FnOnce(WsClient) -> Fut,
	Fut: std::future::Future<Output = ()>,
{
	// The interval must outlast the test, otherwise a timer sync makes the commit durable before the check.
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let _ = rustls::crypto::ring::default_provider().install_default();
	let mut server = server::memory()
		.with_runtime_config(ServerRuntimeConfig::default().seeded(0))
		.with_wal(|wal| {
			wal.mode(WalMode::Async {
				interval: Duration::from_seconds_const(3_600),
			})
		})
		.with_flow(|f| f)
		.with_grpc(|grpc| grpc.admin_bind_addr("[::1]:0"))
		.with_http(|http| http.admin_bind_addr("::1:0"))
		.with_ws(|ws| ws.admin_bind_addr("::1:0"))
		.build()
		.unwrap();
	let port = start_server_and_get_ws_port(&runtime, &mut server).unwrap();

	runtime.block_on(async {
		let mut client = WsClient::connect(&format!("ws://[::1]:{}", port), format).await.unwrap();
		client.authenticate("mysecrettoken").await.unwrap();
		test_fn(client).await;
	});

	cleanup_server(Some(server));
}

async fn assert_write_reports_commit_version(client: &WsClient) {
	// A write must report its own commit version, otherwise a caller cannot wait for it to become durable.
	client.admin(VERSIONS_SETUP, None).await.unwrap();
	let result = client.command_with_meta("INSERT meta_versions::t [{ id: 1 }]", None).await.unwrap();
	let meta = result.meta.expect("meta should be populated");
	let commit_version = meta.commit_version.expect("a write must carry its commit version");
	assert!(commit_version > 0, "a commit never has version 0, got {}", commit_version);
	assert!(
		meta.durable_version <= meta.written_version,
		"durable {} must never pass written {}",
		meta.durable_version,
		meta.written_version
	);
}

async fn assert_query_reports_no_commit_version(client: &WsClient) {
	// A query commits nothing, so it must never report a commit version a caller would then wait on.
	client.admin(VERSIONS_SETUP, None).await.unwrap();
	client.command("INSERT meta_versions::t [{ id: 1 }]", None).await.unwrap();
	let result = client.query_with_meta("FROM meta_versions::t", None).await.unwrap();
	let meta = result.meta.expect("meta should be populated");
	assert_eq!(meta.commit_version, None);
	assert!(
		meta.durable_version <= meta.written_version,
		"durable {} must never pass written {}",
		meta.durable_version,
		meta.written_version
	);
	assert_eq!(result.result_sets.len(), 1);
}

async fn assert_versions_never_go_back(client: &WsClient) {
	// Each later response must carry versions at or above the earlier ones, otherwise a caller sees time run back.
	let setup = client.admin_with_meta(VERSIONS_SETUP, None).await.unwrap().meta.expect("meta should be populated");
	let first = client
		.command_with_meta("INSERT meta_versions::t [{ id: 1 }]", None)
		.await
		.unwrap()
		.meta
		.expect("meta should be populated");
	let second = client
		.command_with_meta("INSERT meta_versions::t [{ id: 2 }]", None)
		.await
		.unwrap()
		.meta
		.expect("meta should be populated");
	let read = client
		.query_with_meta("FROM meta_versions::t", None)
		.await
		.unwrap()
		.meta
		.expect("meta should be populated");

	let setup_commit = setup.commit_version.expect("an admin write must carry its commit version");
	let first_commit = first.commit_version.expect("a write must carry its commit version");
	let second_commit = second.commit_version.expect("a write must carry its commit version");
	assert!(setup_commit < first_commit, "commit {} must be above {}", first_commit, setup_commit);
	assert!(first_commit < second_commit, "commit {} must be above {}", second_commit, first_commit);
	assert_eq!(read.commit_version, None);

	let metas = [setup, first, second, read];
	for pair in metas.windows(2) {
		assert!(
			pair[0].written_version <= pair[1].written_version,
			"written went back from {} to {}",
			pair[0].written_version,
			pair[1].written_version
		);
		assert!(
			pair[0].durable_version <= pair[1].durable_version,
			"durable went back from {} to {}",
			pair[0].durable_version,
			pair[1].durable_version
		);
		assert!(
			pair[1].durable_version <= pair[1].written_version,
			"durable {} must never pass written {}",
			pair[1].durable_version,
			pair[1].written_version
		);
	}
}

async fn assert_sync_wal_commit_is_durable(client: &WsClient) {
	// With a synced log a returned commit must already be on disk, otherwise an acknowledged write can be lost.
	client.admin(VERSIONS_SETUP, None).await.unwrap();
	let write = client
		.command_with_meta("INSERT meta_versions::t [{ id: 1 }]", None)
		.await
		.unwrap()
		.meta
		.expect("meta should be populated");
	let commit_version = write.commit_version.expect("a write must carry its commit version");
	assert!(
		write.durable_version >= commit_version,
		"durable {} must cover the returned commit {}",
		write.durable_version,
		commit_version
	);
	assert!(
		write.durable_version <= write.written_version,
		"durable {} must never pass written {}",
		write.durable_version,
		write.written_version
	);

	let read = client
		.query_with_meta("FROM meta_versions::t", None)
		.await
		.unwrap()
		.meta
		.expect("meta should be populated");
	assert_eq!(read.commit_version, None);
	assert!(
		read.durable_version >= commit_version,
		"a later query must never report durable {} below the synced commit {}",
		read.durable_version,
		commit_version
	);
	assert!(
		read.durable_version <= read.written_version,
		"durable {} must never pass written {}",
		read.durable_version,
		read.written_version
	);
}

async fn assert_async_wal_commit_is_not_durable_yet(client: &WsClient) {
	// A commit no sync has covered must never be reported durable, otherwise a caller drops its only safe copy.
	client.admin(VERSIONS_SETUP, None).await.unwrap();
	let write = client
		.command_with_meta("INSERT meta_versions::t [{ id: 1 }]", None)
		.await
		.unwrap()
		.meta
		.expect("meta should be populated");
	let commit_version = write.commit_version.expect("a write must carry its commit version");
	assert!(
		write.durable_version < commit_version,
		"durable {} must stay below the unsynced commit {}",
		write.durable_version,
		commit_version
	);

	let mut written_version = write.written_version;
	for _ in 0..500 {
		let read = client
			.query_with_meta("FROM meta_versions::t", None)
			.await
			.unwrap()
			.meta
			.expect("meta should be populated");
		assert!(
			read.durable_version < commit_version,
			"durable {} must stay below the unsynced commit {}",
			read.durable_version,
			commit_version
		);
		written_version = read.written_version;
		if written_version >= commit_version {
			break;
		}
		sleep(Duration::from_milliseconds_const(10).to_std()).await;
	}
	assert!(
		written_version >= commit_version,
		"written {} must reach the commit {} without a sync",
		written_version,
		commit_version
	);
}

#[test]
fn write_reports_commit_version_json() {
	run_with_format(WireFormat::Results, |client| async move {
		assert_write_reports_commit_version(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn write_reports_commit_version_rbcf() {
	run_with_format(WireFormat::Rbcf, |client| async move {
		assert_write_reports_commit_version(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn query_reports_no_commit_version_json() {
	run_with_format(WireFormat::Results, |client| async move {
		assert_query_reports_no_commit_version(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn query_reports_no_commit_version_rbcf() {
	run_with_format(WireFormat::Rbcf, |client| async move {
		assert_query_reports_no_commit_version(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn versions_never_go_back_json() {
	run_with_format(WireFormat::Results, |client| async move {
		assert_versions_never_go_back(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn versions_never_go_back_rbcf() {
	run_with_format(WireFormat::Rbcf, |client| async move {
		assert_versions_never_go_back(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn sync_wal_commit_is_durable_json() {
	run_with_sync_wal(WireFormat::Results, |client| async move {
		assert_sync_wal_commit_is_durable(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn sync_wal_commit_is_durable_rbcf() {
	run_with_sync_wal(WireFormat::Rbcf, |client| async move {
		assert_sync_wal_commit_is_durable(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn async_wal_commit_is_not_durable_yet_json() {
	run_with_async_wal(WireFormat::Results, |client| async move {
		assert_async_wal_commit_is_not_durable_yet(&client).await;
		client.close().await.unwrap();
	});
}

#[test]
fn async_wal_commit_is_not_durable_yet_rbcf() {
	run_with_async_wal(WireFormat::Rbcf, |client| async move {
		assert_async_wal_commit_is_not_durable_yet(&client).await;
		client.close().await.unwrap();
	});
}
