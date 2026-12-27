// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use axum::{
	Json,
	extract::State,
	http::{HeaderMap, StatusCode},
	response::{IntoResponse, Response},
};
use reifydb_core::actors::server::{
	ServerAuthResponse, ServerLogoutResponse, ServerMessage, method_not_enabled_reason,
};
use reifydb_runtime::actor::reply::reply_channel;
use reifydb_value::value::identity::IdentityId;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::error;

use crate::{
	auth::{AuthError, extract_identity},
	state::AppState,
};

#[derive(Debug, Serialize)]
pub struct LogoutResponse {
	pub status: String,
}

#[derive(Debug, Deserialize)]
pub struct AuthenticateRequest {
	pub method: String,

	#[serde(default)]
	pub credentials: HashMap<String, String>,
}

#[derive(Debug, Serialize)]
pub struct AuthenticateResponse {
	pub status: String,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub token: Option<String>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub identity: Option<String>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub challenge_id: Option<String>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub payload: Option<HashMap<String, String>>,

	#[serde(skip_serializing_if = "Option::is_none")]
	pub reason: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LoginError {
	Auth(AuthError),
	Internal(String),
}

impl From<AuthError> for LoginError {
	fn from(error: AuthError) -> Self {
		LoginError::Auth(error)
	}
}

impl IntoResponse for LoginError {
	fn into_response(self) -> Response {
		let refusal = match self {
			LoginError::Auth(error) => error.refusal(),
			LoginError::Internal(message) => {
				error!("Internal error: {message}");
				AuthError::Internal.refusal()
			}
		};
		(refusal.status, Json(json!({ "error": refusal.message, "code": refusal.code }))).into_response()
	}
}

pub async fn handle_authenticate(
	State(state): State<AppState>,
	headers: HeaderMap,
	Json(request): Json<AuthenticateRequest>,
) -> Result<Response, LoginError> {
	let caller = extract_identity(state.auth_service(), &headers)?;
	let auth_response = send_authenticate(&state, request, caller).await?;

	match auth_response {
		ServerAuthResponse::Authenticated {
			identity,
			token,
		} => Ok((
			StatusCode::OK,
			Json(AuthenticateResponse {
				status: "authenticated".to_string(),
				token: Some(token),
				identity: Some(identity.to_string()),
				challenge_id: None,
				payload: None,
				reason: None,
			}),
		)
			.into_response()),
		ServerAuthResponse::Challenge {
			challenge_id,
			payload,
		} => Ok((
			StatusCode::OK,
			Json(AuthenticateResponse {
				status: "challenge".to_string(),
				token: None,
				identity: None,
				challenge_id: Some(challenge_id),
				payload: Some(payload),
				reason: None,
			}),
		)
			.into_response()),
		ServerAuthResponse::Failed {
			reason,
		} => Ok((
			StatusCode::UNAUTHORIZED,
			Json(AuthenticateResponse {
				status: "failed".to_string(),
				token: None,
				identity: None,
				challenge_id: None,
				payload: None,
				reason: Some(reason),
			}),
		)
			.into_response()),
		ServerAuthResponse::MethodNotEnabled {
			method,
		} => Ok((
			StatusCode::FORBIDDEN,
			Json(AuthenticateResponse {
				status: "method_not_enabled".to_string(),
				token: None,
				identity: None,
				challenge_id: None,
				payload: None,
				reason: Some(method_not_enabled_reason(&method)),
			}),
		)
			.into_response()),
		ServerAuthResponse::Error(error) => Ok((
			if error.is_caller_mistake {
				StatusCode::BAD_REQUEST
			} else {
				StatusCode::INTERNAL_SERVER_ERROR
			},
			Json(AuthenticateResponse {
				status: "failed".to_string(),
				token: None,
				identity: None,
				challenge_id: None,
				payload: None,
				reason: Some(error.reason),
			}),
		)
			.into_response()),
	}
}

#[inline]
async fn send_authenticate(
	state: &AppState,
	request: AuthenticateRequest,
	caller: IdentityId,
) -> Result<ServerAuthResponse, LoginError> {
	let (reply, receiver) = reply_channel();
	let (actor_ref, _handle) = state.spawn_server_actor();
	actor_ref
		.send(ServerMessage::Authenticate {
			caller,
			method: request.method,
			credentials: request.credentials,
			reply,
		})
		.ok()
		.ok_or_else(|| LoginError::Internal("actor mailbox closed".into()))?;

	receiver.recv().await.map_err(|_| LoginError::Internal("actor stopped".into()))
}

pub async fn handle_logout(State(state): State<AppState>, headers: HeaderMap) -> Result<Response, LoginError> {
	let token = extract_bearer_token(&headers)?;
	let logout_response = send_logout(&state, token).await?;

	match logout_response {
		ServerLogoutResponse::Ok => Ok((
			StatusCode::OK,
			Json(LogoutResponse {
				status: "ok".to_string(),
			}),
		)
			.into_response()),
		ServerLogoutResponse::InvalidToken => Err(LoginError::Auth(AuthError::InvalidToken)),
		ServerLogoutResponse::Error(reason) => Err(LoginError::Internal(reason)),
	}
}

#[inline]
fn extract_bearer_token(headers: &HeaderMap) -> Result<&str, LoginError> {
	let auth_header = headers.get("authorization").ok_or(LoginError::Auth(AuthError::MissingCredentials))?;
	let auth_str = auth_header.to_str().map_err(|_| LoginError::Auth(AuthError::InvalidHeader))?;
	let token = auth_str.strip_prefix("Bearer ").ok_or(LoginError::Auth(AuthError::InvalidHeader))?.trim();

	if token.is_empty() {
		return Err(LoginError::Auth(AuthError::InvalidToken));
	}
	Ok(token)
}

#[inline]
async fn send_logout(state: &AppState, token: &str) -> Result<ServerLogoutResponse, LoginError> {
	let (reply, receiver) = reply_channel();
	let (actor_ref, _handle) = state.spawn_server_actor();
	actor_ref
		.send(ServerMessage::Logout {
			token: token.to_string(),
			reply,
		})
		.ok()
		.ok_or_else(|| LoginError::Internal("actor mailbox closed".into()))?;

	receiver.recv().await.map_err(|_| LoginError::Internal("actor stopped".into()))
}
