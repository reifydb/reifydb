// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error::Error as StdError, fmt};

use reifydb_auth::service::AuthService;
use reifydb_value::{error::ValueError, value::identity::IdentityId};
use tracing::error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthError {
	InvalidHeader,

	MissingCredentials,

	InvalidToken,

	Expired,

	InsufficientPermissions,

	Internal,
}

impl fmt::Display for AuthError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			AuthError::InvalidHeader => write!(f, "Invalid authorization header"),
			AuthError::MissingCredentials => write!(f, "Authentication required"),
			AuthError::InvalidToken => write!(f, "Invalid authentication token"),
			AuthError::Expired => write!(f, "Authentication token expired"),
			AuthError::InsufficientPermissions => write!(f, "Insufficient permissions"),
			AuthError::Internal => write!(f, "Authentication could not be completed"),
		}
	}
}

impl StdError for AuthError {}

pub fn extract_identity_from_auth_header(
	auth_service: &AuthService,
	auth_header: &str,
) -> Result<IdentityId, AuthError> {
	match auth_header.strip_prefix("Bearer ") {
		Some(token) => validate_bearer_token(auth_service, token.trim()),
		None => Err(AuthError::InvalidHeader),
	}
}

pub fn extract_identity_from_ws_auth(auth_service: &AuthService, token: Option<&str>) -> Result<IdentityId, AuthError> {
	match token {
		Some(t) if !t.is_empty() => validate_bearer_token(auth_service, t),
		_ => Ok(IdentityId::anonymous()),
	}
}

pub fn is_token_revoked(auth_service: &AuthService, token: Option<&str>) -> Result<bool, ValueError> {
	match token {
		Some(token) => Ok(auth_service.validate_token(token)?.is_none()),
		None => Ok(false),
	}
}

fn validate_bearer_token(auth_service: &AuthService, token: &str) -> Result<IdentityId, AuthError> {
	if token.is_empty() {
		return Err(AuthError::InvalidToken);
	}

	match auth_service.validate_token(token) {
		Ok(Some(session)) => Ok(session.identity),
		Ok(None) => Err(AuthError::InvalidToken),
		Err(e) => {
			error!("token validation could not reach storage, rejecting the request: {e}");
			Err(AuthError::Internal)
		}
	}
}

#[cfg(test)]
pub mod tests;
