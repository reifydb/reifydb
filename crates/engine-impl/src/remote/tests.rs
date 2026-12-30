// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::{Runtime, pool::PoolConfig};
use reifydb_testing::run::TestRuntimeConfig;
use reifydb_value::{error::Diagnostic, fragment::Fragment};

use super::*;

fn make_remote_error(address: &str) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: "REMOTE_001".to_string(),
		message: format!("Remote namespace 'remote_ns': source 'users' is on remote instance at {}", address),
		notes: vec![
			"Namespace 'remote_ns' is configured as a remote namespace".to_string(),
			format!("Remote gRPC address: {}", address),
		],
		fragment: Fragment::None,
		..Default::default()
	}))
}

#[test]
fn test_is_remote_query_true() {
	let err = make_remote_error("http://localhost:50051");
	assert!(is_remote_query(&err));
}

#[test]
fn test_is_remote_query_false() {
	let err = ValueError(Box::new(Diagnostic {
		code: "CATALOG_001".to_string(),
		message: "Table not found".to_string(),
		fragment: Fragment::None,
		..Default::default()
	}));
	assert!(!is_remote_query(&err));
}

#[test]
fn test_is_transport_error() {
	let transport_err = ValueError(Box::new(Diagnostic {
		code: "CONNECTION_LOST".to_string(),
		message: "channel closed".to_string(),
		..Default::default()
	}));
	assert!(is_transport_error(&transport_err));

	let app_err = ValueError(Box::new(Diagnostic {
		code: "CATALOG_001".to_string(),
		message: "Table not found".to_string(),
		..Default::default()
	}));
	assert!(!is_transport_error(&app_err));
}

#[test]
fn test_cache_key_distinguishes_tokens() {
	assert_ne!(cache_key("addr", Some("a")), cache_key("addr", Some("b")));
	assert_ne!(cache_key("addr", None), cache_key("addr", Some("a")));
	assert_eq!(cache_key("addr", Some("a")), cache_key("addr", Some("a")));
}

#[test]
fn test_connect_failure_does_not_pollute_cache() {
	let runtime = Runtime::from_config(TestRuntimeConfig::default(), PoolConfig::default());
	let registry = RemoteRegistry::new(runtime.tokio());

	let err = registry.forward_query("http://127.0.0.1:1", "FROM x", Params::None, None).unwrap_err();
	assert!(err.0.code == "TRANSPORT" || err.0.code == "REMOTE_003");
	assert_eq!(registry.cache_len(), 0);
}

#[test]
fn test_evict_missing_key_is_noop() {
	let runtime = Runtime::from_config(TestRuntimeConfig::default(), PoolConfig::default());
	let registry = RemoteRegistry::new(runtime.tokio());
	registry.evict("http://127.0.0.1:1", None);
	registry.evict("http://127.0.0.1:1", Some("tok"));
	assert_eq!(registry.cache_len(), 0);
}

impl RemoteRegistry {
	fn cache_len(&self) -> usize {
		self.clients.lock().len()
	}
}
