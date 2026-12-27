// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error::Error as StdError, fmt};

use axum::http::{HeaderMap, StatusCode};
use reifydb_auth::service::AuthService;
use reifydb_value::{error::ValueError, value::identity::IdentityId};
use tracing::error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthError {
	InvalidHeader,

	MissingCredentials,

	InvalidToken,

	Expired,

	InsufficientPermissions,

	Internal,
}

pub struct AuthRefusal {
	pub status: StatusCode,
	pub code: &'static str,
	pub message: &'static str,
}

impl AuthError {
	pub fn refusal(&self) -> AuthRefusal {
		match self {
			AuthError::MissingCredentials => AuthRefusal {
				status: StatusCode::UNAUTHORIZED,
				code: "AUTH_REQUIRED",
				message: "Authentication required",
			},
			AuthError::InvalidToken => AuthRefusal {
				status: StatusCode::UNAUTHORIZED,
				code: "INVALID_TOKEN",
				message: "Invalid authentication token",
			},
			AuthError::Expired => AuthRefusal {
				status: StatusCode::UNAUTHORIZED,
				code: "TOKEN_EXPIRED",
				message: "Authentication token expired",
			},
			AuthError::InvalidHeader => AuthRefusal {
				status: StatusCode::BAD_REQUEST,
				code: "INVALID_HEADER",
				message: "Malformed authorization header",
			},
			AuthError::InsufficientPermissions => AuthRefusal {
				status: StatusCode::FORBIDDEN,
				code: "FORBIDDEN",
				message: "Insufficient permissions for this operation",
			},
			AuthError::Internal => AuthRefusal {
				status: StatusCode::INTERNAL_SERVER_ERROR,
				code: "INTERNAL_ERROR",
				message: "Internal server error",
			},
		}
	}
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

pub fn extract_identity(auth_service: &AuthService, headers: &HeaderMap) -> Result<IdentityId, AuthError> {
	let Some(header) = headers.get("authorization") else {
		return Ok(IdentityId::anonymous());
	};
	extract_identity_from_auth_header(auth_service, header.to_str().map_err(|_| AuthError::InvalidHeader)?)
}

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
