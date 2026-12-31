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
	json::{to::convert_result_sets, types::ResponseResultSet},
	result_set::ResultSet,
};
use reifydb_core::actors::server::Operation;
use reifydb_model::metrics::execution::ExecutionMetrics;
use reifydb_sub_server::{
	auth::extract_identity,
	binding::dispatch_binding,
	claim::{WireClaimRequest, native::dispatch_claim},
	dispatch::dispatch,
	format::WireFormat,
	interceptor::{Protocol, RequestContext, RequestMetadata},
	response::{CONTENT_TYPE_RBCF, CONTENT_TYPE_RESULT_SETS, encode_result_sets_rbcf, resolve_response_json},
	wire::WireParams,
};
use reifydb_value::params::Params;
use serde::{Deserialize, Serialize};
use serde_json::to_string;
use tracing::{debug_span, instrument};

use crate::{error::SubServerHttpError, state::HttpServerState};

pub mod binding;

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
	pub results: Vec<ResponseResultSet>,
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
	let identity = extract_identity(state.auth_service(), &headers)?;
	let metadata = build_metadata(&headers);
	let request = request.into_claim_request().map_err(SubServerHttpError::BadRequest)?;

	let (result_sets, metrics) = dispatch_claim(&state, identity, request, metadata).await?;

	let mut response = encode_query_response(result_sets, &format_params)?;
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

	let (result_sets, metrics) = dispatch(state, ctx).await?;

	let mut response = encode_query_response(result_sets, format_params)?;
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
	let identity = extract_identity(state.auth_service(), headers)?;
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
fn encode_query_response(
	result_sets: Vec<ResultSet>,
	format_params: &FormatParams,
) -> Result<Response, SubServerHttpError> {
	let _encode_span =
		debug_span!("http::encode", format = ?format_params.format, result_set_count = result_sets.len())
			.entered();
	match format_params.format {
		WireFormat::Rbcf => match encode_result_sets_rbcf(&result_sets) {
			Ok(bytes) => {
				Ok((StatusCode::OK, [(header::CONTENT_TYPE, CONTENT_TYPE_RBCF.to_string())], bytes)
					.into_response())
			}
			Err(e) => Err(SubServerHttpError::BadRequest(format!("RBCF encode error: {}", e))),
		},
		WireFormat::Json => {
			let resolved = resolve_response_json(result_sets, format_params.unwrap.unwrap_or(false))
				.map_err(SubServerHttpError::BadRequest)?;
			Ok((StatusCode::OK, [(header::CONTENT_TYPE, resolved.content_type)], resolved.body)
				.into_response())
		}
		WireFormat::Results => {
			let body = to_string(&QueryResponse {
				results: convert_result_sets(&result_sets).map_err(|e| {
					SubServerHttpError::BadRequest(format!("JSON encode error: {}", e))
				})?,
			})
			.map_err(|e| SubServerHttpError::BadRequest(format!("JSON encode error: {}", e)))?;
			Ok((StatusCode::OK, [(header::CONTENT_TYPE, CONTENT_TYPE_RESULT_SETS.to_string())], body)
				.into_response())
		}
	}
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

	let identity = extract_identity(state.auth_service(), &headers)?;
	let metadata = build_metadata(&headers);

	let (result_sets, metrics) =
		dispatch_binding(&state, namespace.name(), procedure.name(), params, identity, metadata).await?;

	let mut response = encode_binding_response(result_sets, binding.format)?;
	insert_meta_headers(response.headers_mut(), &metrics);
	Ok(response)
}

fn insert_meta_headers(headers: &mut HeaderMap, metrics: &ExecutionMetrics) {
	headers.insert("x-fingerprint", HeaderValue::from_str(&metrics.fingerprint.to_hex()).unwrap());
	headers.insert("x-duration", HeaderValue::from_str(&metrics.total.to_string()).unwrap());
	if let Some(version) = metrics.commit_version {
		headers.insert("x-commit-version", HeaderValue::from(version.0));
	}
	headers.insert("x-written-version", HeaderValue::from(metrics.written_version.0));
	headers.insert("x-durable-version", HeaderValue::from(metrics.durable_version.0));
}
#[cfg(test)]
pub mod tests;
