// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_core::actors::server::Operation;
use reifydb_model::metrics::execution::ExecutionMetrics;
use reifydb_sub_core::envelope::{BinaryKind, encode_rbcf_envelope};
use reifydb_sub_server::{
	claim::{WireClaimRequest, native::dispatch_claim},
	dispatch::dispatch,
	execute::ExecuteError,
	format::WireFormat,
	interceptor::{Protocol, RequestContext, RequestMetadata},
	response::encode_result_sets_rbcf,
	wire::WireParams,
};
use reifydb_value::{params::Params, value::identity::IdentityId};
use serde_json::{Value as JsonValue, to_string as json_to_string};
use tokio::spawn;

use crate::{
	handler::{
		ConnectionContext, WsResponse, build_error, call::build_response_body, error_to_response,
		parked_claims::ParkedClaims,
	},
	protocol::{AdminRequest, CommandRequest, QueryRequest, QueueClaimRequest},
	response::{Response, ResponseMeta},
};

#[inline]
pub(crate) async fn handle_admin(
	request_id: &str,
	a: AdminRequest,
	conn: &mut ConnectionContext<'_>,
) -> Option<WsResponse> {
	let id = match require_identity(request_id, &*conn.identity) {
		Ok(id) => id,
		Err(resp) => return Some(resp),
	};
	let params = match parse_wire_params(request_id, a.params) {
		Ok(p) => p,
		Err(resp) => return Some(resp),
	};
	execute_via_dispatch(
		conn,
		request_id,
		id,
		Operation::Admin,
		a.rql,
		params,
		a.format,
		a.unwrap.unwrap_or(false),
		|id, content_type, body, meta| Response::admin(id, content_type, body, meta).to_json(),
	)
	.await
}

#[inline]
pub(crate) async fn handle_query(
	request_id: &str,
	q: QueryRequest,
	conn: &mut ConnectionContext<'_>,
) -> Option<WsResponse> {
	let id = match require_identity(request_id, &*conn.identity) {
		Ok(id) => id,
		Err(resp) => return Some(resp),
	};
	let params = match parse_wire_params(request_id, q.params) {
		Ok(p) => p,
		Err(resp) => return Some(resp),
	};
	execute_via_dispatch(
		conn,
		request_id,
		id,
		Operation::Query,
		q.rql,
		params,
		q.format,
		q.unwrap.unwrap_or(false),
		|id, content_type, body, meta| Response::query(id, content_type, body, meta).to_json(),
	)
	.await
}

#[inline]
pub(crate) async fn handle_command(
	request_id: &str,
	c: CommandRequest,
	conn: &mut ConnectionContext<'_>,
) -> Option<WsResponse> {
	let id = match require_identity(request_id, &*conn.identity) {
		Ok(id) => id,
		Err(resp) => return Some(resp),
	};
	let params = match parse_wire_params(request_id, c.params) {
		Ok(p) => p,
		Err(resp) => return Some(resp),
	};
	execute_via_dispatch(
		conn,
		request_id,
		id,
		Operation::Command,
		c.rql,
		params,
		c.format,
		c.unwrap.unwrap_or(false),
		|id, content_type, body, meta| Response::command(id, content_type, body, meta).to_json(),
	)
	.await
}

fn require_identity(request_id: &str, identity: &Option<IdentityId>) -> Result<IdentityId, WsResponse> {
	match identity.as_ref() {
		Some(id) => Ok(*id),
		None => Err(WsResponse::Text(build_error(request_id, "AUTH_REQUIRED", "Authentication required"))),
	}
}

fn parse_wire_params(request_id: &str, params: Option<WireParams>) -> Result<Params, WsResponse> {
	match params {
		None => Ok(Params::None),
		Some(wp) => {
			wp.into_params().map_err(|e| WsResponse::Text(build_error(request_id, "INVALID_PARAMS", &e)))
		}
	}
}

#[allow(clippy::too_many_arguments)]
async fn execute_via_dispatch(
	conn: &mut ConnectionContext<'_>,
	request_id: &str,
	identity: IdentityId,
	operation: Operation,
	rql: String,
	params: Params,
	format: WireFormat,
	unwrap: bool,
	build_response: impl FnOnce(&str, String, JsonValue, ResponseMeta) -> String,
) -> Option<WsResponse> {
	let metadata = build_ws_metadata(conn.auth_token);
	let ctx = RequestContext {
		identity,
		operation,
		rql,
		params,
		metadata,
	};

	encode_dispatch_result(request_id, format, unwrap, dispatch(conn.state, ctx).await, build_response)
}

fn encode_dispatch_result(
	request_id: &str,
	format: WireFormat,
	unwrap: bool,
	result: Result<(Vec<ResultSet>, ExecutionMetrics), ExecuteError>,
	build_response: impl FnOnce(&str, String, JsonValue, ResponseMeta) -> String,
) -> Option<WsResponse> {
	match result {
		Ok((result_sets, metrics)) => {
			let meta = ResponseMeta {
				fingerprint: metrics.fingerprint.to_hex(),
				duration: metrics.total.to_string(),
				commit_version: metrics.commit_version.map(|version| version.0.to_string()),
				written_version: metrics.written_version.0.to_string(),
				durable_version: metrics.durable_version.0.to_string(),
			};

			match format {
				WireFormat::Rbcf => match encode_result_sets_rbcf(&result_sets) {
					Ok(rbcf_bytes) => Some(WsResponse::Binary(encode_rbcf_envelope(
						BinaryKind::Response,
						request_id,
						&rbcf_bytes,
						Some(&json_to_string(&meta).unwrap()),
					))),
					Err(e) => Some(WsResponse::Text(build_error(
						request_id,
						"ENCODE_ERROR",
						&format!("RBCF encode error: {}", e),
					))),
				},
				WireFormat::Json | WireFormat::Results => {
					match build_response_body(result_sets, format, unwrap) {
						Ok((content_type, body)) => Some(WsResponse::Text(build_response(
							request_id,
							content_type,
							body,
							meta,
						))),
						Err(e) => Some(WsResponse::Text(build_error(
							request_id,
							"ENCODE_ERROR",
							&e,
						))),
					}
				}
			}
		}
		Err(e) => Some(WsResponse::Text(error_to_response(request_id, e))),
	}
}

pub(crate) fn handle_queue_claim(
	request_id: &str,
	claim: QueueClaimRequest,
	conn: &mut ConnectionContext<'_>,
) -> Option<WsResponse> {
	let identity = match require_identity(request_id, &*conn.identity) {
		Ok(id) => id,
		Err(resp) => return Some(resp),
	};

	conn.claim_tasks.retain(|handle| !handle.is_finished());
	if conn.claim_tasks.len() >= ParkedClaims::MAX.claims() {
		return Some(WsResponse::Text(build_error(
			request_id,
			"CLAIM_LIMIT",
			&format!("at most {} claims may be parked on one connection", ParkedClaims::MAX.claims()),
		)));
	}

	let format = claim.format;
	let unwrap = claim.unwrap.unwrap_or(false);
	let request = match (WireClaimRequest {
		queue: claim.queue,
		worker: claim.worker,
		count_max: claim.count_max,
		lease_ttl: claim.lease_ttl,
		wait_for: claim.wait_for,
	})
	.into_claim_request()
	{
		Ok(request) => request,
		Err(e) => return Some(WsResponse::Text(build_error(request_id, "INVALID_REQUEST", e.as_str()))),
	};

	let state = conn.state.clone();
	let metadata = build_ws_metadata(conn.auth_token);
	let deferred_tx = conn.deferred_tx.clone();
	let request_id = request_id.to_string();

	conn.claim_tasks.push(spawn(async move {
		let result = dispatch_claim(&state, identity, request, metadata).await;
		if let Some(response) =
			encode_dispatch_result(&request_id, format, unwrap, result, |id, ct, body, meta| {
				Response::command(id, ct, body, meta).to_json()
			}) {
			let _ = deferred_tx.send(response);
		}
	}));

	None
}

pub(crate) fn build_ws_metadata(auth_token: &Option<String>) -> RequestMetadata {
	let mut metadata = RequestMetadata::new(Protocol::WebSocket);
	if let Some(token) = auth_token {
		metadata.insert("authorization", format!("Bearer {}", token));
	}
	metadata
}
