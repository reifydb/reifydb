// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};
use serde_json::from_str;

use super::*;
use crate::handlers::binding::{coerce_str_to_value, match_http_path};

#[test]
fn test_match_http_path_static() {
	assert_eq!(match_http_path("/users", "/users"), Some(HashMap::new()));
	assert_eq!(match_http_path("/users", "/other"), None);
}

#[test]
fn test_match_http_path_capture() {
	let caps = match_http_path("/users/{id}", "/users/42").unwrap();
	assert_eq!(caps.get("id"), Some(&"42".to_string()));
}

#[test]
fn test_match_http_path_mismatch_length() {
	assert!(match_http_path("/users/{id}", "/users").is_none());
	assert!(match_http_path("/users/{id}", "/users/42/extra").is_none());
}

#[test]
fn test_coerce_numeric() {
	assert_eq!(coerce_str_to_value("42", ValueType::Int64).unwrap(), Value::Int64(42));
	assert!(coerce_str_to_value("xx", ValueType::Int64).is_err());
}

#[test]
fn test_coerce_bool() {
	assert_eq!(coerce_str_to_value("true", ValueType::Boolean).unwrap(), Value::Boolean(true));
	assert!(coerce_str_to_value("maybe", ValueType::Boolean).is_err());
}

#[test]
fn test_statement_request_deserialization() {
	let json = r#"{"rql": "SELECT 1"}"#;
	let request: StatementRequest = from_str(json).unwrap();
	assert_eq!(request.rql, "SELECT 1");
	assert!(request.params.is_none());
}

#[test]
fn test_query_response_serialization() {
	let response = QueryResponse {
		frames: Vec::new(),
	};
	let json = to_string(&response).unwrap();
	assert!(json.contains("frames"));
}

#[test]
fn test_health_response_serialization() {
	let response = HealthResponse {
		status: "ok",
	};
	let json = to_string(&response).unwrap();
	assert_eq!(json, r#"{"status":"ok"}"#);
}
