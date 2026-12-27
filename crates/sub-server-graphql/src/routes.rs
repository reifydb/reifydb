// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use axum::{
	Router,
	extract::DefaultBodyLimit,
	http::Method,
	routing::{get, post},
};
use tower::limit::ConcurrencyLimitLayer;
use tower_http::{
	cors::{Any, CorsLayer},
	trace::TraceLayer,
};

use crate::{
	handler::{handle_asset, handle_health, handle_page, handle_query},
	state::GraphqlServerState,
};

pub const BODY_BYTES_MAX: usize = 2_000_000;

pub fn router(state: GraphqlServerState) -> Router {
	let connections_max = state.state.connections_max().connections();
	let app = match state.graphiql {
		true => Router::new()
			.route("/graphql", post(handle_query).get(handle_page))
			.route("/graphql/assets/{*file}", get(handle_asset)),
		false => Router::new().route("/graphql", post(handle_query)),
	};
	let cors = CorsLayer::new().allow_origin(Any).allow_methods([Method::GET, Method::POST]).allow_headers(Any);
	app.route("/health", get(handle_health))
		.layer(DefaultBodyLimit::max(BODY_BYTES_MAX))
		.layer(ConcurrencyLimitLayer::new(connections_max))
		.layer(cors)
		.layer(TraceLayer::new_for_http())
		.with_state(state)
}
