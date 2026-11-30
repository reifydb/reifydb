// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_auth_error_display() {
	assert_eq!(AuthError::InvalidHeader.to_string(), "Invalid authorization header");
	assert_eq!(AuthError::MissingCredentials.to_string(), "Authentication required");
	assert_eq!(AuthError::InvalidToken.to_string(), "Invalid authentication token");
	assert_eq!(AuthError::Expired.to_string(), "Authentication token expired");
}

#[test]
fn test_anonymous_identity() {
	let identity = IdentityId::anonymous();
	assert!(identity.is_anonymous());
}

#[test]
fn test_root_identity() {
	let identity = IdentityId::root();
	assert!(identity.is_root());
}

#[test]
fn internal_does_not_read_as_a_client_mistake() {
	let message = AuthError::Internal.to_string();
	assert_eq!(message, "Authentication could not be completed");
	assert!(!message.contains("token"), "a storage failure must not point the client at its token");
}
