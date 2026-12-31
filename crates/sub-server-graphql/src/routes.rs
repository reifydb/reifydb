// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use axum::{
	Router,
	extract::DefaultBodyLimit,
	http::{HeaderValue, Method},
	routing::{get, post},
};
use reifydb_sub_server::login::{handle_authenticate, handle_logout};
use tower::limit::ConcurrencyLimitLayer;
use tower_http::{
	cors::{AllowHeaders, AllowOrigin, CorsLayer},
	trace::TraceLayer,
};

use crate::{
	address::GRAPHQL_PATH,
	handler::{handle_asset, handle_health, handle_query},
	state::GraphqlServerState,
	ws::upgrade::handle_upgrade,
};

pub const BODY_BYTES_MAX: usize = 2_000_000;

pub fn router(state: GraphqlServerState) -> Router {
	let connections_max = state.state.connections_max().connections();
	let graphql = || post(handle_query).get(handle_upgrade);
	let mut app = Router::new()
		.route(GRAPHQL_PATH, graphql())
		.route(&format!("{GRAPHQL_PATH}/{{*namespace}}"), graphql());
	if state.graphiql {
		app = app.route("/graphiql/assets/{*file}", get(handle_asset));
	}
	let cors = cors(&state.origins);
	app.route("/health", get(handle_health))
		.route("/v1/authenticate", post(handle_authenticate))
		.route("/v1/logout", post(handle_logout))
		.layer(DefaultBodyLimit::max(BODY_BYTES_MAX))
		.layer(ConcurrencyLimitLayer::new(connections_max))
		.layer(cors)
		.layer(TraceLayer::new_for_http())
		.with_state(state)
}

fn cors(origins: &[HeaderValue]) -> CorsLayer {
	CorsLayer::new()
		.allow_origin(AllowOrigin::list(origins.iter().cloned()))
		.allow_methods([Method::GET, Method::POST])
		.allow_headers(AllowHeaders::mirror_request())
}
