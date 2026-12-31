// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{json::to::convert_result_sets, result_set::ResultSet};
use reifydb_model::interface::catalog::{
	binding::{Binding, BindingFormat},
	namespace::Namespace,
	procedure::Procedure,
};
use reifydb_sub_core::envelope::{BinaryKind, encode_rbcf_envelope};
use reifydb_sub_server::{
	binding::dispatch_binding,
	format::WireFormat,
	response::{CONTENT_TYPE_JSON, CONTENT_TYPE_RESULT_SETS, encode_result_sets_rbcf, resolve_response_json},
	state::AppState,
	wire::WireParams,
};
use reifydb_value::{params::Params, value::identity::IdentityId};
use serde_json::{Value as JsonValue, from_str, json, to_string as json_to_string};

use crate::{
	handler::{ConnectionContext, WsResponse, build_error, error_to_response, statement::build_ws_metadata},
	protocol::CallRequest,
	response::{Response, ResponseMeta},
};

type CallTarget = (Binding, Procedure, Namespace);

pub(crate) async fn handle_call(
	request_id: &str,
	identity: IdentityId,
	req: CallRequest,
	conn: &mut ConnectionContext<'_>,
) -> Result<WsResponse, String> {
	let (binding, procedure, namespace) = resolve_call_target(request_id, conn.state, &req.name)?;
	let requested_format = req.format;
	let params = parse_call_params(request_id, req.params, &procedure)?;
	let (result_sets, meta) = dispatch_call(request_id, conn, &namespace, &procedure, params, identity).await?;
	let format = requested_format.map(wire_to_binding_format).unwrap_or(binding.format);
	encode_call_response(request_id, format, result_sets, meta)
}

fn wire_to_binding_format(format: WireFormat) -> BindingFormat {
	match format {
		WireFormat::Json => BindingFormat::Json,
		WireFormat::Results => BindingFormat::Results,
		WireFormat::Rbcf => BindingFormat::Rbcf,
	}
}

#[inline]
fn resolve_call_target(request_id: &str, state: &AppState, name: &str) -> Result<CallTarget, String> {
	let binding =
		state.engine().catalog().cache().find_ws_binding_by_name(name).ok_or_else(|| {
			build_error(request_id, "NOT_FOUND", &format!("no WS binding named `{}`", name))
		})?;
	let procedure =
		state.engine().catalog().cache().find_procedure(binding.procedure_id).ok_or_else(|| {
			build_error(request_id, "INTERNAL_ERROR", "binding references missing procedure")
		})?;
	let namespace =
		state.engine().catalog().cache().find_namespace(binding.namespace).ok_or_else(|| {
			build_error(request_id, "INTERNAL_ERROR", "binding references missing namespace")
		})?;
	Ok((binding, procedure, namespace))
}

#[inline]
fn parse_call_params(request_id: &str, params: Option<WireParams>, procedure: &Procedure) -> Result<Params, String> {
	let params = match params {
		None => Params::None,
		Some(wp) => wp.into_params().map_err(|e| build_error(request_id, "INVALID_PARAMS", &e))?,
	};
	match &params {
		Params::None => {
			if let Some(p) = procedure.params().first() {
				return Err(build_error(
					request_id,
					"INVALID_PARAMS",
					&format!("missing required parameter `{}`", p.name),
				));
			}
		}
		Params::Named(map) => {
			for k in map.keys() {
				if !procedure.params().iter().any(|p| &p.name == k) {
					return Err(build_error(
						request_id,
						"INVALID_PARAMS",
						&format!("unknown parameter `{}`", k),
					));
				}
			}
			for p in procedure.params() {
				if !map.contains_key(&p.name) {
					return Err(build_error(
						request_id,
						"INVALID_PARAMS",
						&format!("missing required parameter `{}`", p.name),
					));
				}
			}
		}
		Params::Ordinal(_) => {
			return Err(build_error(request_id, "INVALID_PARAMS", "Call requires named params"));
		}
	}
	Ok(params)
}

#[inline]
async fn dispatch_call(
	request_id: &str,
	conn: &ConnectionContext<'_>,
	namespace: &Namespace,
	procedure: &Procedure,
	params: Params,
	identity: IdentityId,
) -> Result<(Vec<ResultSet>, ResponseMeta), String> {
	let metadata = build_ws_metadata(&*conn.auth_token);
	let (result_sets, metrics) =
		dispatch_binding(conn.state, namespace.name(), procedure.name(), params, identity, metadata)
			.await
			.map_err(|e| error_to_response(request_id, e))?;

	let meta = ResponseMeta {
		fingerprint: metrics.fingerprint.to_hex(),
		duration: metrics.total.to_string(),
		commit_version: metrics.commit_version.map(|version| version.0.to_string()),
		written_version: metrics.written_version.0.to_string(),
		durable_version: metrics.durable_version.0.to_string(),
	};
	Ok((result_sets, meta))
}

#[inline]
fn encode_call_response(
	request_id: &str,
	format: BindingFormat,
	result_sets: Vec<ResultSet>,
	meta: ResponseMeta,
) -> Result<WsResponse, String> {
	match format {
		BindingFormat::Rbcf => match encode_result_sets_rbcf(&result_sets) {
			Ok(rbcf) => Ok(WsResponse::Binary(encode_rbcf_envelope(
				BinaryKind::Response,
				request_id,
				&rbcf,
				Some(&json_to_string(&meta).unwrap()),
			))),
			Err(e) => Err(build_error(request_id, "ENCODE_ERROR", &format!("RBCF encode error: {}", e))),
		},
		BindingFormat::Json => {
			let (content_type, body) = build_response_body(result_sets, WireFormat::Json, false)
				.map_err(|e| build_error(request_id, "ENCODE_ERROR", &e))?;
			Ok(WsResponse::Text(Response::call(request_id, content_type, body, meta).to_json()))
		}
		BindingFormat::Results => {
			let (content_type, body) = build_response_body(result_sets, WireFormat::Results, false)
				.map_err(|e| build_error(request_id, "ENCODE_ERROR", &e))?;
			Ok(WsResponse::Text(Response::call(request_id, content_type, body, meta).to_json()))
		}
	}
}

pub(crate) fn build_response_body(
	result_sets: Vec<ResultSet>,
	format: WireFormat,
	unwrap: bool,
) -> Result<(String, JsonValue), String> {
	match format {
		WireFormat::Json => match resolve_response_json(result_sets, unwrap) {
			Ok(resolved) => {
				let body = from_str(&resolved.body).unwrap_or(JsonValue::String(resolved.body));
				Ok((CONTENT_TYPE_JSON.to_string(), body))
			}
			Err(e) => Ok((CONTENT_TYPE_JSON.to_string(), JsonValue::String(e))),
		},
		WireFormat::Results => {
			let ws_result_sets =
				convert_result_sets(&result_sets).map_err(|e| format!("JSON encode error: {}", e))?;
			let body = json!({ "results": ws_result_sets });
			Ok((CONTENT_TYPE_RESULT_SETS.to_string(), body))
		}
		WireFormat::Rbcf => unreachable!("Rbcf is handled before build_response_body"),
	}
}
