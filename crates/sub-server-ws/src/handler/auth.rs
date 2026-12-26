// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::actors::server::{
	ServerAuthResponse, ServerLogoutResponse, ServerMessage, method_not_enabled_reason,
};
use reifydb_runtime::actor::reply::reply_channel;
use reifydb_sub_server::auth::{AuthError, extract_identity_from_ws_auth};
use reifydb_value::value::identity::IdentityId;

use crate::{
	durable_subscription::handler::close_durable_consumers_on_identity_change,
	handler::{ConnectionContext, WsResponse, build_error},
	protocol::AuthRequest,
	response::Response,
};

#[inline]
pub(crate) async fn handle_auth(
	request_id: &str,
	auth: AuthRequest,
	conn: &mut ConnectionContext<'_>,
) -> Option<WsResponse> {
	let before = *conn.identity;
	let response = authenticate(request_id, auth, conn).await;
	close_durable_consumers_on_identity_change(conn, before);
	response
}

#[inline]
async fn authenticate(request_id: &str, auth: AuthRequest, conn: &mut ConnectionContext<'_>) -> Option<WsResponse> {
	if let Some(method) = auth.method.as_deref() {
		let credentials = auth.credentials.unwrap_or_default();
		let caller = match extract_identity_from_ws_auth(conn.state.auth_service(), conn.auth_token.as_deref())
		{
			Ok(caller) => caller,
			Err(error) => {
				return Some(WsResponse::Text(build_error(
					request_id,
					"AUTH_FAILED",
					&error.to_string(),
				)));
			}
		};

		let (reply, receiver) = reply_channel();
		conn.actor_ref
			.send(ServerMessage::Authenticate {
				caller,
				method: method.to_string(),
				credentials,
				reply,
			})
			.ok()
			.expect("actor mailbox closed");

		match receiver.recv().await {
			Ok(ServerAuthResponse::Authenticated {
				identity: id,
				token,
			}) => {
				*conn.identity = Some(id);
				*conn.auth_token = Some(token.clone());
				Some(WsResponse::Text(
					Response::auth_authenticated(request_id, token, id.to_string()).to_json(),
				))
			}
			Ok(ServerAuthResponse::Challenge {
				challenge_id,
				payload,
			}) => Some(WsResponse::Text(
				Response::auth_challenge(request_id, challenge_id, payload).to_json(),
			)),
			Ok(ServerAuthResponse::Failed {
				reason,
			}) => Some(WsResponse::Text(build_error(request_id, "AUTH_FAILED", &reason))),
			Ok(ServerAuthResponse::MethodNotEnabled {
				method,
			}) => Some(WsResponse::Text(build_error(
				request_id,
				"AUTH_METHOD_NOT_ENABLED",
				&method_not_enabled_reason(&method),
			))),
			Ok(ServerAuthResponse::Refused(reason) | ServerAuthResponse::Error(reason)) => {
				Some(WsResponse::Text(build_error(request_id, "AUTH_ERROR", &reason)))
			}
			Err(_) => Some(WsResponse::Text(build_error(request_id, "INTERNAL_ERROR", "actor stopped"))),
		}
	} else {
		match extract_identity_from_ws_auth(conn.state.auth_service(), auth.token.as_deref()) {
			Ok(id) => {
				*conn.identity = Some(id);
				*conn.auth_token = auth.token;
				Some(WsResponse::Text(Response::auth(request_id).to_json()))
			}
			Err(e) => {
				*conn.identity = None;
				let (code, message) = auth_error_response(&e);
				Some(WsResponse::Text(build_error(request_id, code, &message)))
			}
		}
	}
}

#[inline]
pub(crate) async fn handle_logout(request_id: &str, conn: &mut ConnectionContext<'_>) -> Option<WsResponse> {
	let before = *conn.identity;
	let response = logout(request_id, conn).await;
	close_durable_consumers_on_identity_change(conn, before);
	response
}

#[inline]
async fn logout(request_id: &str, conn: &mut ConnectionContext<'_>) -> Option<WsResponse> {
	let Some(token) = conn.auth_token.as_ref() else {
		return Some(WsResponse::Text(build_error(request_id, "AUTH_REQUIRED", "No active session to logout")));
	};

	let (reply, receiver) = reply_channel();
	conn.actor_ref
		.send(ServerMessage::Logout {
			token: token.clone(),
			reply,
		})
		.ok()
		.expect("actor mailbox closed");

	match receiver.recv().await {
		Ok(ServerLogoutResponse::Ok) => {
			*conn.identity = Some(IdentityId::anonymous());
			*conn.auth_token = None;
			Some(WsResponse::Text(Response::logout(request_id).to_json()))
		}
		Ok(ServerLogoutResponse::InvalidToken) => {
			Some(WsResponse::Text(build_error(request_id, "LOGOUT_FAILED", "Token revocation failed")))
		}
		Ok(ServerLogoutResponse::Error(reason)) => {
			Some(WsResponse::Text(build_error(request_id, "LOGOUT_FAILED", &reason)))
		}
		Err(_) => Some(WsResponse::Text(build_error(request_id, "INTERNAL_ERROR", "actor stopped"))),
	}
}

pub(crate) fn auth_error_response(e: &AuthError) -> (&'static str, String) {
	match e {
		AuthError::Internal => ("INTERNAL_ERROR", e.to_string()),
		_ => ("AUTH_FAILED", format!("{:?}", e)),
	}
}
