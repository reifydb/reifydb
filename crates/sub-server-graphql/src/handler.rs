// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use axum::{
	body::Bytes,
	extract::{Path, State},
	http::{
		HeaderMap, HeaderName, StatusCode, Uri,
		header::{ACCEPT, CONTENT_ENCODING, CONTENT_TYPE},
	},
	response::{IntoResponse, Response},
};
use reifydb_core::actors::server::Operation;
use reifydb_rql_graphql::schema::address::Address;
use reifydb_runtime::context::clock::Instant;
use reifydb_sub_server::{
	auth::extract_identity,
	dispatch::{Measured, dispatch_with},
	execute::ExecuteError,
	interceptor::{Protocol, RequestContext, RequestMetadata},
};
use reifydb_value::{
	params::Params,
	value::{duration::Duration, identity::IdentityId},
};

use crate::{
	actor::GraphqlMessage,
	address::address_of,
	graphiql::{Asset, assets, page},
	media::{MediaType, is_json},
	read::ReadStop,
	request::GraphqlRequest,
	response::{GraphqlResponse, Outcome},
	state::GraphqlServerState,
};

pub async fn handle_query(
	State(state): State<GraphqlServerState>,
	uri: Uri,
	headers: HeaderMap,
	body: Bytes,
) -> Response {
	if !is_json(joined(&headers, CONTENT_TYPE).as_deref()) {
		return refuse(StatusCode::UNSUPPORTED_MEDIA_TYPE, "the Content-Type must be application/json");
	}
	let Some(media) = MediaType::accepted(joined(&headers, ACCEPT).as_deref()) else {
		return refuse(
			StatusCode::NOT_ACCEPTABLE,
			"the answer is application/graphql-response+json or application/json",
		);
	};
	let identity = match extract_identity(state.state.auth_service(), &headers) {
		Ok(identity) => identity,
		Err(error) => return into_http(&GraphqlResponse::unidentified(error), media),
	};
	let request = match GraphqlRequest::from_body(&body) {
		Ok(request) => request,
		Err(error) => return into_http(&error.into(), media),
	};
	into_http(&run_query(&state, identity, address_of(uri.path()), request, metadata(&headers)).await, media)
}

pub async fn run_query(
	state: &GraphqlServerState,
	identity: IdentityId,
	address: Address,
	request: GraphqlRequest,
	metadata: RequestMetadata,
) -> GraphqlResponse {
	let ctx = RequestContext {
		identity,
		operation: Operation::Query,
		rql: request.query.clone(),
		params: Params::None,
		metadata,
	};
	let send = |ctx: &RequestContext, reply| {
		let (actor, handle) = state.spawn_actor();
		let message = GraphqlMessage::Execute {
			identity: ctx.identity,
			address,
			request: GraphqlRequest {
				query: ctx.rql.clone(),
				..request
			},
			reply,
		};
		actor.send(message).ok().ok_or(ExecuteError::Disconnected)?;
		Ok(handle)
	};
	let finish = |mut measured: Measured<GraphqlResponse>, started: Instant| {
		measured.metrics.total = Duration::from_std(started.elapsed());
		Ok(measured)
	};
	match dispatch_with(&state.state, ctx, send, finish).await {
		Ok(measured) => measured.result,
		Err(error) => not_executed(error),
	}
}

pub(crate) fn not_executed(error: ExecuteError) -> GraphqlResponse {
	match error {
		ExecuteError::Timeout => ReadStop::TimedOut.into(),
		ExecuteError::Rejected {
			message,
			..
		} => GraphqlResponse::denied(message),
		ExecuteError::Disconnected | ExecuteError::Cancelled => GraphqlResponse::unavailable(),
		ExecuteError::Engine {
			..
		} => panic!("graphql request failed: {error}"),
	}
}

pub async fn handle_page(State(_state): State<GraphqlServerState>) -> Response {
	serve(&page())
}

pub async fn handle_asset(State(_state): State<GraphqlServerState>, Path(file): Path<String>) -> Response {
	match assets().iter().find(|asset| asset.name == file) {
		Some(asset) => serve(asset),
		None => StatusCode::NOT_FOUND.into_response(),
	}
}

pub async fn handle_health() -> Response {
	StatusCode::OK.into_response()
}

pub fn into_http(response: &GraphqlResponse, media: MediaType) -> Response {
	let status = match response.outcome {
		Outcome::Complete => StatusCode::OK,
		Outcome::Partial => StatusCode::from_u16(294).expect("294 is a valid status"),
		Outcome::NotReadable => StatusCode::BAD_REQUEST,
		Outcome::Refused => StatusCode::UNPROCESSABLE_ENTITY,
		Outcome::Denied => StatusCode::FORBIDDEN,
		Outcome::NotFound => StatusCode::NOT_FOUND,
		Outcome::Unidentified(error) => error.refusal().status,
		Outcome::TimedOut => StatusCode::GATEWAY_TIMEOUT,
		Outcome::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
	};
	with_status(status, response, media)
}

fn with_status(status: StatusCode, response: &GraphqlResponse, media: MediaType) -> Response {
	(status, [(CONTENT_TYPE, media.content_type())], response.to_json()).into_response()
}

fn refuse(status: StatusCode, message: &str) -> Response {
	with_status(status, &GraphqlResponse::denied(message.to_string()), MediaType::Json)
}

fn serve(asset: &Asset) -> Response {
	([(CONTENT_TYPE, asset.content_type), (CONTENT_ENCODING, "gzip")], asset.gzip).into_response()
}

fn joined(headers: &HeaderMap, name: HeaderName) -> Option<String> {
	let values = headers.get_all(name).iter().filter_map(|value| value.to_str().ok()).collect::<Vec<_>>();
	(!values.is_empty()).then(|| values.join(","))
}

pub(crate) fn metadata(headers: &HeaderMap) -> RequestMetadata {
	let mut metadata = RequestMetadata::new(Protocol::Graphql);
	for (name, value) in headers {
		if let Ok(value) = value.to_str() {
			metadata.insert(name.as_str(), value);
		}
	}
	metadata
}
