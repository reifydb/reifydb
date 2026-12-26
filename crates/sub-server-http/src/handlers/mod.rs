// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use axum::{
	Json,
	extract::{Path, Query, State},
	http::{HeaderMap, HeaderValue, Method, StatusCode, header},
	response::{IntoResponse, Response},
};
use reifydb_codec::{
	frame::Frame,
	json::{to::convert_frames, types::ResponseFrame},
};
use reifydb_core::actors::server::{
	Operation, ServerAuthResponse, ServerLogoutResponse, ServerMessage, method_not_enabled_reason,
};
use reifydb_model::metrics::execution::ExecutionMetrics;
use reifydb_runtime::actor::reply::reply_channel;
use reifydb_sub_server::{
	auth::{AuthError, extract_identity_from_auth_header},
	binding::dispatch_binding,
	claim::{WireClaimRequest, native::dispatch_claim},
	dispatch::dispatch,
	format::WireFormat,
	interceptor::{Protocol, RequestContext, RequestMetadata},
	response::{CONTENT_TYPE_FRAMES, CONTENT_TYPE_RBCF, encode_frames_rbcf, resolve_response_json},
	wire::WireParams,
};
use reifydb_value::{params::Params, value::identity::IdentityId};
use serde::{Deserialize, Serialize};
use serde_json::to_string;
use tracing::{debug_span, instrument};

use crate::{error::SubServerHttpError, state::HttpServerState};

mod binding;

use crate::handlers::binding::{
	coerce_binding_params, encode_binding_response, find_binding_targets, resolve_binding, resolve_http_method,
};

#[derive(Debug, Deserialize)]
pub struct StatementRequest {
	pub rql: String,

	#[serde(default)]
	pub params: Option<WireParams>,
}

#[derive(Debug, Serialize)]
pub struct QueryResponse {
	pub frames: Vec<ResponseFrame>,
}

#[derive(Debug, Deserialize)]
pub struct FormatParams {
	#[serde(default)]
	pub format: WireFormat,
	pub unwrap: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
	pub status: &'static str,
}

pub async fn health() -> (StatusCode, Json<HealthResponse>) {
	(
		StatusCode::OK,
		Json(HealthResponse {
			status: "ok",
		}),
	)
}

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

pub async fn handle_authenticate(
	State(state): State<HttpServerState>,
	headers: HeaderMap,
	Json(request): Json<AuthenticateRequest>,
) -> Result<Response, SubServerHttpError> {
	let caller = extract_identity(&state, &headers)?;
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
		ServerAuthResponse::Refused(reason) => Ok((
			StatusCode::BAD_REQUEST,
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
		ServerAuthResponse::Error(reason) => Ok((
			StatusCode::INTERNAL_SERVER_ERROR,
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
	}
}

#[inline]
async fn send_authenticate(
	state: &HttpServerState,
	request: AuthenticateRequest,
	caller: IdentityId,
) -> Result<ServerAuthResponse, SubServerHttpError> {
	let (reply, receiver) = reply_channel();
	let (actor_ref, _handle) = state.spawn_actor();
	actor_ref
		.send(ServerMessage::Authenticate {
			caller,
			method: request.method,
			credentials: request.credentials,
			reply,
		})
		.ok()
		.ok_or_else(|| SubServerHttpError::Internal("actor mailbox closed".into()))?;

	receiver.recv().await.map_err(|_| SubServerHttpError::Internal("actor stopped".into()))
}

pub async fn handle_logout(
	State(state): State<HttpServerState>,
	headers: HeaderMap,
) -> Result<Response, SubServerHttpError> {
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
		ServerLogoutResponse::InvalidToken => Err(SubServerHttpError::Auth(AuthError::InvalidToken)),
		ServerLogoutResponse::Error(reason) => Err(SubServerHttpError::Internal(reason)),
	}
}

#[inline]
fn extract_bearer_token(headers: &HeaderMap) -> Result<&str, SubServerHttpError> {
	let auth_header =
		headers.get("authorization").ok_or(SubServerHttpError::Auth(AuthError::MissingCredentials))?;
	let auth_str = auth_header.to_str().map_err(|_| SubServerHttpError::Auth(AuthError::InvalidHeader))?;
	let token = auth_str.strip_prefix("Bearer ").ok_or(SubServerHttpError::Auth(AuthError::InvalidHeader))?.trim();

	if token.is_empty() {
		return Err(SubServerHttpError::Auth(AuthError::InvalidToken));
	}
	Ok(token)
}

#[inline]
async fn send_logout(state: &HttpServerState, token: &str) -> Result<ServerLogoutResponse, SubServerHttpError> {
	let (reply, receiver) = reply_channel();
	let (actor_ref, _handle) = state.spawn_actor();
	actor_ref
		.send(ServerMessage::Logout {
			token: token.to_string(),
			reply,
		})
		.ok()
		.ok_or_else(|| SubServerHttpError::Internal("actor mailbox closed".into()))?;

	receiver.recv().await.map_err(|_| SubServerHttpError::Internal("actor stopped".into()))
}

fn build_metadata(headers: &HeaderMap) -> RequestMetadata {
	let mut metadata = RequestMetadata::new(Protocol::Http);
	for (name, value) in headers.iter() {
		if let Ok(v) = value.to_str() {
			metadata.insert(name.as_str(), v);
		}
	}
	metadata
}

#[instrument(name = "http::query", level = "debug", skip_all, fields(format = ?format_params.format))]
pub async fn handle_query(
	State(state): State<HttpServerState>,
	Query(format_params): Query<FormatParams>,
	headers: HeaderMap,
	Json(request): Json<StatementRequest>,
) -> Result<Response, SubServerHttpError> {
	execute_and_respond(&state, Operation::Query, &headers, request, &format_params).await
}

#[instrument(name = "http::admin", level = "debug", skip_all, fields(format = ?format_params.format))]
pub async fn handle_admin(
	State(state): State<HttpServerState>,
	Query(format_params): Query<FormatParams>,
	headers: HeaderMap,
	Json(request): Json<StatementRequest>,
) -> Result<Response, SubServerHttpError> {
	execute_and_respond(&state, Operation::Admin, &headers, request, &format_params).await
}

#[instrument(name = "http::command", level = "debug", skip_all, fields(format = ?format_params.format))]
pub async fn handle_command(
	State(state): State<HttpServerState>,
	Query(format_params): Query<FormatParams>,
	headers: HeaderMap,
	Json(request): Json<StatementRequest>,
) -> Result<Response, SubServerHttpError> {
	execute_and_respond(&state, Operation::Command, &headers, request, &format_params).await
}

#[instrument(name = "http::queue_claim", level = "debug", skip_all)]
pub async fn handle_queue_claim(
	State(state): State<HttpServerState>,
	Query(format_params): Query<FormatParams>,
	headers: HeaderMap,
	Json(request): Json<WireClaimRequest>,
) -> Result<Response, SubServerHttpError> {
	let identity = extract_identity(&state, &headers)?;
	let metadata = build_metadata(&headers);
	let request = request.into_claim_request().map_err(SubServerHttpError::BadRequest)?;

	let (frames, metrics) = dispatch_claim(&state, identity, request, metadata).await?;

	let mut response = encode_query_response(frames, &format_params)?;
	insert_meta_headers(response.headers_mut(), &metrics);
	Ok(response)
}

#[instrument(name = "http::execute_and_respond", level = "debug", skip_all, fields(op = ?operation))]
async fn execute_and_respond(
	state: &HttpServerState,
	operation: Operation,
	headers: &HeaderMap,
	request: StatementRequest,
	format_params: &FormatParams,
) -> Result<Response, SubServerHttpError> {
	let ctx = build_request_context(state, operation, headers, request)?;

	let (frames, metrics) = dispatch(state, ctx).await?;

	let mut response = encode_query_response(frames, format_params)?;
	insert_meta_headers(response.headers_mut(), &metrics);
	Ok(response)
}

#[inline]
fn build_request_context(
	state: &HttpServerState,
	operation: Operation,
	headers: &HeaderMap,
	request: StatementRequest,
) -> Result<RequestContext, SubServerHttpError> {
	let identity = extract_identity(state, headers)?;
	let metadata = build_metadata(headers);
	let params = match request.params {
		None => Params::None,
		Some(wp) => wp.into_params().map_err(SubServerHttpError::InvalidParams)?,
	};
	Ok(RequestContext {
		identity,
		operation,
		rql: request.rql,
		params,
		metadata,
	})
}

#[inline]
fn encode_query_response(frames: Vec<Frame>, format_params: &FormatParams) -> Result<Response, SubServerHttpError> {
	let _encode_span =
		debug_span!("http::encode", format = ?format_params.format, frame_count = frames.len()).entered();
	match format_params.format {
		WireFormat::Rbcf => match encode_frames_rbcf(&frames) {
			Ok(bytes) => {
				Ok((StatusCode::OK, [(header::CONTENT_TYPE, CONTENT_TYPE_RBCF.to_string())], bytes)
					.into_response())
			}
			Err(e) => Err(SubServerHttpError::BadRequest(format!("RBCF encode error: {}", e))),
		},
		WireFormat::Json => {
			let resolved = resolve_response_json(frames, format_params.unwrap.unwrap_or(false))
				.map_err(SubServerHttpError::BadRequest)?;
			Ok((StatusCode::OK, [(header::CONTENT_TYPE, resolved.content_type)], resolved.body)
				.into_response())
		}
		WireFormat::Frames => {
			let body = to_string(&QueryResponse {
				frames: convert_frames(&frames).map_err(|e| {
					SubServerHttpError::BadRequest(format!("JSON encode error: {}", e))
				})?,
			})
			.map_err(|e| SubServerHttpError::BadRequest(format!("JSON encode error: {}", e)))?;
			Ok((StatusCode::OK, [(header::CONTENT_TYPE, CONTENT_TYPE_FRAMES.to_string())], body)
				.into_response())
		}
	}
}

#[instrument(name = "http::extract_identity", level = "trace", skip_all)]
fn extract_identity(state: &HttpServerState, headers: &HeaderMap) -> Result<IdentityId, SubServerHttpError> {
	if let Some(auth_header) = headers.get("authorization") {
		let auth_str = auth_header.to_str().map_err(|_| SubServerHttpError::Auth(AuthError::InvalidHeader))?;

		return extract_identity_from_auth_header(state.auth_service(), auth_str)
			.map_err(SubServerHttpError::Auth);
	}

	Ok(IdentityId::anonymous())
}

pub async fn handle_binding(
	State(state): State<HttpServerState>,
	Path(path): Path<String>,
	method: Method,
	Query(query_params): Query<HashMap<String, String>>,
	headers: HeaderMap,
) -> Result<Response, SubServerHttpError> {
	let http_method = resolve_http_method(&method)?;
	let request_path = format!("/{}", path);

	let (binding, path_captures) = resolve_binding(&state, http_method, &method, &request_path)?;
	let (procedure, namespace) = find_binding_targets(&state, &binding)?;
	let params = coerce_binding_params(&procedure, &path_captures, &query_params)?;

	let identity = extract_identity(&state, &headers)?;
	let metadata = build_metadata(&headers);

	let (frames, metrics) =
		dispatch_binding(&state, namespace.name(), procedure.name(), params, identity, metadata).await?;

	let mut response = encode_binding_response(frames, binding.format)?;
	insert_meta_headers(response.headers_mut(), &metrics);
	Ok(response)
}

fn insert_meta_headers(headers: &mut HeaderMap, metrics: &ExecutionMetrics) {
	headers.insert("x-fingerprint", HeaderValue::from_str(&metrics.fingerprint.to_hex()).unwrap());
	headers.insert("x-duration", HeaderValue::from_str(&metrics.total.to_string()).unwrap());
}
#[cfg(test)]
pub mod tests;
