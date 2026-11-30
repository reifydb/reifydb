// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde_json::to_string;

use super::*;

#[test]
fn test_error_response_serialization() {
	let resp = ErrorResponse::new("TEST_CODE", "Test error message");
	let json = to_string(&resp).unwrap();
	assert!(json.contains("TEST_CODE"));
	assert!(json.contains("Test error message"));
}

#[test]
fn test_app_error_display() {
	let err = SubServerHttpError::BadRequest("Invalid JSON".to_string());
	assert_eq!(err.to_string(), "Bad request: Invalid JSON");
}

#[test]
fn storage_failure_answers_500_while_a_bad_token_answers_401() {
	assert_eq!(
		SubServerHttpError::Auth(AuthError::InvalidToken).into_response().status(),
		StatusCode::UNAUTHORIZED,
		"a token that was never issued is the client's fault"
	);
	assert_eq!(
		SubServerHttpError::Auth(AuthError::Expired).into_response().status(),
		StatusCode::UNAUTHORIZED,
		"an expired token is the client's fault"
	);
	assert_eq!(
		SubServerHttpError::Auth(AuthError::Internal).into_response().status(),
		StatusCode::INTERNAL_SERVER_ERROR,
		"authentication that could not reach storage is the server's fault"
	);
}
