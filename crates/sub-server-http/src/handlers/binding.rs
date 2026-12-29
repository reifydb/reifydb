// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use axum::{
	Json,
	http::{Method, StatusCode, header},
	response::{IntoResponse, Response},
};
use reifydb_codec::{json::to::convert_result_sets, result_set::ResultSet};
use reifydb_model::interface::catalog::{
	binding::{Binding, BindingFormat, BindingProtocol, HttpMethod},
	namespace::Namespace,
	procedure::Procedure,
};
use reifydb_sub_server::response::{CONTENT_TYPE_RBCF, encode_result_sets_rbcf, resolve_response_json};
use reifydb_value::{
	params::Params,
	value::{Value, value_type::ValueType},
};

use crate::{error::SubServerHttpError, handlers::QueryResponse, state::HttpServerState};

#[inline]
pub(crate) fn resolve_http_method(method: &Method) -> Result<HttpMethod, SubServerHttpError> {
	match method.as_str() {
		"GET" => Ok(HttpMethod::Get),
		"POST" => Ok(HttpMethod::Post),
		"PUT" => Ok(HttpMethod::Put),
		"PATCH" => Ok(HttpMethod::Patch),
		"DELETE" => Ok(HttpMethod::Delete),
		_ => Err(SubServerHttpError::MethodNotAllowed(format!("method `{}` is not supported", method))),
	}
}

#[inline]
pub(crate) fn resolve_binding(
	state: &HttpServerState,
	http_method: HttpMethod,
	method: &Method,
	request_path: &str,
) -> Result<(Binding, HashMap<String, String>), SubServerHttpError> {
	let bindings = state.engine().catalog().cache().list_http_bindings();
	let mut any_path_match = false;
	let mut matched: Option<(Binding, HashMap<String, String>)> = None;
	for b in &bindings {
		let BindingProtocol::Http {
			method: binding_method,
			path: binding_path,
		} = &b.protocol
		else {
			unreachable!("list_http_bindings returns only HTTP bindings")
		};
		if let Some(captures) = match_http_path(binding_path, request_path) {
			any_path_match = true;
			if binding_method == &http_method {
				matched = Some((b.clone(), captures));
				break;
			}
		}
	}
	match matched {
		Some(m) => Ok(m),
		None if any_path_match => Err(SubServerHttpError::MethodNotAllowed(format!(
			"no binding for method `{}` at `{}`",
			method, request_path
		))),
		None => Err(SubServerHttpError::NotFound(format!("no binding for `{}`", request_path))),
	}
}

#[inline]
pub(crate) fn find_binding_targets(
	state: &HttpServerState,
	binding: &Binding,
) -> Result<(Procedure, Namespace), SubServerHttpError> {
	let procedure = state.engine().catalog().cache().find_procedure(binding.procedure_id).ok_or_else(|| {
		SubServerHttpError::Internal(format!(
			"binding references missing procedure id {:?}",
			binding.procedure_id
		))
	})?;
	let namespace = state.engine().catalog().cache().find_namespace(binding.namespace).ok_or_else(|| {
		SubServerHttpError::Internal(format!("binding references missing namespace id {:?}", binding.namespace))
	})?;
	Ok((procedure, namespace))
}

#[inline]
pub(crate) fn coerce_binding_params(
	procedure: &Procedure,
	path_captures: &HashMap<String, String>,
	query_params: &HashMap<String, String>,
) -> Result<Params, SubServerHttpError> {
	let param_names: Vec<&str> = procedure.params().iter().map(|p| p.name.as_str()).collect();
	for key in query_params.keys() {
		if !param_names.contains(&key.as_str()) {
			return Err(SubServerHttpError::BadRequest(format!("unknown parameter `{}`", key)));
		}
		if path_captures.contains_key(key) {
			return Err(SubServerHttpError::BadRequest(format!(
				"parameter `{}` given in both path and query",
				key
			)));
		}
	}

	let mut params: HashMap<String, Value> = HashMap::with_capacity(procedure.params().len());
	for p in procedure.params() {
		let raw = match path_captures.get(&p.name).or_else(|| query_params.get(&p.name)) {
			Some(v) => v,
			None => {
				return Err(SubServerHttpError::BadRequest(format!(
					"missing required parameter `{}`",
					p.name
				)));
			}
		};
		let value = coerce_str_to_value(raw, p.param_type.get_type()).map_err(|e| {
			SubServerHttpError::BadRequest(format!(
				"parameter `{}`: cannot coerce `{}` to {:?}: {}",
				p.name,
				raw,
				p.param_type.get_type(),
				e
			))
		})?;
		params.insert(p.name.clone(), value);
	}
	if params.is_empty() {
		Ok(Params::None)
	} else {
		Ok(Params::Named(Arc::new(params)))
	}
}

pub fn match_http_path(template: &str, request: &str) -> Option<HashMap<String, String>> {
	let t_segments: Vec<&str> = template.split('/').filter(|s| !s.is_empty()).collect();
	let r_segments: Vec<&str> = request.split('/').filter(|s| !s.is_empty()).collect();
	if t_segments.len() != r_segments.len() {
		return None;
	}
	let mut captures = HashMap::new();
	for (t, r) in t_segments.iter().zip(r_segments.iter()) {
		if t.starts_with('{') && t.ends_with('}') {
			let var = &t[1..t.len() - 1];
			captures.insert(var.to_string(), r.to_string());
		} else if t != r {
			return None;
		}
	}
	Some(captures)
}

pub fn coerce_str_to_value(s: &str, ty: ValueType) -> Result<Value, String> {
	match ty {
		ValueType::Bool => match s {
			"true" | "1" => Ok(Value::Bool(true)),
			"false" | "0" => Ok(Value::Bool(false)),
			_ => Err("expected `true`/`false`".into()),
		},
		ValueType::Utf8 => Ok(Value::Utf8(s.to_string())),
		ValueType::Int8 => s.parse::<i8>().map(Value::Int8).map_err(|e| e.to_string()),
		ValueType::Int16 => s.parse::<i16>().map(Value::Int16).map_err(|e| e.to_string()),
		ValueType::Int32 => s.parse::<i32>().map(Value::Int32).map_err(|e| e.to_string()),
		ValueType::Int64 => s.parse::<i64>().map(Value::Int64).map_err(|e| e.to_string()),
		ValueType::Int128 => s.parse::<i128>().map(Value::Int128).map_err(|e| e.to_string()),
		ValueType::Uint8 => s.parse::<u8>().map(Value::Uint8).map_err(|e| e.to_string()),
		ValueType::Uint16 => s.parse::<u16>().map(Value::Uint16).map_err(|e| e.to_string()),
		ValueType::Uint32 => s.parse::<u32>().map(Value::Uint32).map_err(|e| e.to_string()),
		ValueType::Uint64 => s.parse::<u64>().map(Value::Uint64).map_err(|e| e.to_string()),
		ValueType::Uint128 => s.parse::<u128>().map(Value::Uint128).map_err(|e| e.to_string()),
		ValueType::Float32 => s
			.parse::<f32>()
			.map_err(|e| e.to_string())
			.and_then(|v| v.try_into().map(Value::Float32).map_err(|_| "invalid f32".to_string())),
		ValueType::Float64 => s
			.parse::<f64>()
			.map_err(|e| e.to_string())
			.and_then(|v| v.try_into().map(Value::Float64).map_err(|_| "invalid f64".to_string())),
		other => Err(format!("coercion to {:?} not supported from URL strings", other)),
	}
}

pub(crate) fn encode_binding_response(
	result_sets: Vec<ResultSet>,
	format: BindingFormat,
) -> Result<Response, SubServerHttpError> {
	match format {
		BindingFormat::Rbcf => match encode_result_sets_rbcf(&result_sets) {
			Ok(bytes) => {
				Ok((StatusCode::OK, [(header::CONTENT_TYPE, CONTENT_TYPE_RBCF.to_string())], bytes)
					.into_response())
			}
			Err(e) => Err(SubServerHttpError::BadRequest(format!("RBCF encode error: {}", e))),
		},
		BindingFormat::Json => {
			let resolved =
				resolve_response_json(result_sets, false).map_err(SubServerHttpError::BadRequest)?;
			Ok((StatusCode::OK, [(header::CONTENT_TYPE, resolved.content_type)], resolved.body)
				.into_response())
		}
		BindingFormat::Results => Ok(Json(QueryResponse {
			results: convert_result_sets(&result_sets)
				.map_err(|e| SubServerHttpError::BadRequest(format!("JSON encode error: {}", e)))?,
		})
		.into_response()),
	}
}
