// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reqwest::Client as ReqwestClient;
use rustls::crypto::ring::default_provider;

use super::HttpClient;
use crate::WireFormat;

#[test]
fn an_unparsable_response_body_is_a_decode_error_not_a_panic() {
	// A results body that fails to decode lands here, so it must fail the request, never the process.
	let _ = default_provider().install_default();
	let client = HttpClient::with_client(ReqwestClient::new(), "http://localhost", WireFormat::Results).unwrap();
	let body = format!(r#"{{"results":[{{"columns":"{}"}}]}}"#, "x".repeat(10_000));

	let error = client.parse_error_response(&body);

	assert_eq!(error.0.code, "DECODE");
	assert!(error.0.message.len() < 400, "body not truncated, {} bytes", error.0.message.len());
}
