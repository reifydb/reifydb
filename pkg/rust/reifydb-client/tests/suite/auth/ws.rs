// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_client::{WireFormat, WsClient};
use tokio::runtime::Runtime;

use crate::{
	auth::start_server_with_auth_users,
	common::{cleanup_server, create_server_instance},
};

#[test]
fn test_password_login_success() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let result = client.login_with_password("alice", "alice-pass").await.unwrap();

		assert!(!result.token.is_empty(), "Token should not be empty");
		assert!(!result.identity.is_empty(), "Identity should not be empty");

		let query_result = client.query("MAP {v: 42}", None).await.unwrap();
		assert_eq!(query_result.len(), 1);

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_password_login_wrong_password() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let result = client.login_with_password("alice", "wrong-password").await;
		assert!(result.is_err(), "Should fail with wrong password");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_password_login_unknown_user() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let result = client.login_with_password("nonexistent", "password").await;
		assert!(result.is_err(), "Should fail with unknown user");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_token_login_success() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let result = client.login_with_token("bob-secret-token").await.unwrap();

		assert!(!result.token.is_empty(), "Token should not be empty");
		assert!(!result.identity.is_empty(), "Identity should not be empty");

		let query_result = client.query("MAP {v: 42}", None).await.unwrap();
		assert_eq!(query_result.len(), 1);

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_token_login_wrong_token() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let result = client.login_with_token("wrong-token").await;
		assert!(result.is_err(), "Should fail with wrong token");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_sequential_logins() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();

		let result_a = client.login_with_password("alice", "alice-pass").await.unwrap();
		assert!(!result_a.token.is_empty());

		let query_result = client.query("MAP {v: 1}", None).await.unwrap();
		assert_eq!(query_result.len(), 1);

		let result_b = client.login_with_token("bob-secret-token").await.unwrap();
		assert!(!result_b.token.is_empty());
		assert_ne!(result_a.token, result_b.token);

		let query_result = client.query("MAP {v: 2}", None).await.unwrap();
		assert_eq!(query_result.len(), 1);

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_logout_success() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let result = client.login_with_password("alice", "alice-pass").await.unwrap();
		let old_token = result.token.clone();

		let query_result = client.query("MAP {v: 1}", None).await.unwrap();
		assert_eq!(query_result.len(), 1);

		client.logout().await.unwrap();
		client.close().await.unwrap();

		let mut client2 =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let auth_result = client2.authenticate(&old_token).await;
		assert!(auth_result.is_err(), "Old token should be revoked after logout");
	});

	cleanup_server(Some(server));
}

#[test]
fn test_logout_twice() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		client.login_with_password("alice", "alice-pass").await.unwrap();

		client.logout().await.unwrap();

		client.logout().await.unwrap();

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_logout_without_token() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();

		client.logout().await.unwrap();

		client.close().await.unwrap();
	});

	cleanup_server(Some(server));
}

#[test]
fn test_logout_independent_sessions() {
	let runtime = Arc::new(Runtime::new().unwrap());
	let _guard = runtime.enter();
	let mut server = create_server_instance(&runtime);
	let (ws_port, _, _) = start_server_with_auth_users(&mut server).unwrap();

	runtime.block_on(async {
		let mut client_a =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();
		let mut client_b =
			WsClient::connect(&format!("ws://[::1]:{}", ws_port), WireFormat::Results).await.unwrap();

		client_a.login_with_password("alice", "alice-pass").await.unwrap();
		client_b.login_with_password("alice", "alice-pass").await.unwrap();

		client_a.logout().await.unwrap();

		let query_result = client_b.query("MAP {v: 42}", None).await.unwrap();
		assert_eq!(query_result.len(), 1);

		client_b.close().await.unwrap();
	});

	cleanup_server(Some(server));
}
