// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn storage_failure_answers_internal_while_a_bad_token_answers_unauthenticated() {
	assert_eq!(
		Status::from(SubServerGrpcError::from(AuthError::InvalidToken)).code(),
		Code::Unauthenticated,
		"a token that was never issued is the client's fault"
	);
	assert_eq!(
		Status::from(SubServerGrpcError::from(AuthError::Expired)).code(),
		Code::Unauthenticated,
		"an expired token is the client's fault"
	);
	assert_eq!(
		Status::from(SubServerGrpcError::from(AuthError::Internal)).code(),
		Code::Internal,
		"authentication that could not reach storage is the server's fault"
	);
}

#[test]
fn a_bad_option_names_its_item_in_a_header() {
	let status = Status::from(SubServerGrpcError::InvalidEphemeralSubscribeOptions {
		index: 1,
		message: "subscription 1: bad linger".to_string(),
	});

	assert_eq!(status.code(), Code::InvalidArgument);
	assert_eq!(status.metadata().get(EPHEMERAL_SUBSCRIBE_INDEX_HEADER).map(|v| v.to_str().unwrap()), Some("1"));
	assert!(status.message().contains("subscription 1: bad linger"), "{}", status.message());
}
