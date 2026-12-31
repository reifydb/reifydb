// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use axum::{
	extract::{Request, State},
	http::{
		HeaderMap, HeaderName, HeaderValue, StatusCode,
		header::{
			ALLOW, CONNECTION, HOST, ORIGIN, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY,
			SEC_WEBSOCKET_PROTOCOL, SEC_WEBSOCKET_VERSION, UPGRADE,
		},
	},
	response::{IntoResponse, Response},
};
use hyper::upgrade::on;
use hyper_util::rt::TokioIo;
use thiserror::Error;
use tokio::spawn;
use tokio_tungstenite::{
	WebSocketStream,
	tungstenite::{
		handshake::derive_accept_key,
		protocol::{Role, WebSocketConfig},
	},
};
use tracing::debug;

use crate::{
	address::address_of,
	handler::{handle_page, metadata},
	routes::BODY_BYTES_MAX,
	state::GraphqlServerState,
	ws::{connection::Connection, message::PROTOCOL},
};

const VERSION: &str = "13";

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum UpgradeError {
	#[error("the Sec-WebSocket-Key is missing")]
	NoKey,
	#[error("the Sec-WebSocket-Version must be 13")]
	WrongVersion,
	#[error("the subprotocol must be graphql-transport-ws")]
	WrongProtocol,
	#[error("this website may not open a websocket")]
	OriginRefused,
}

impl UpgradeError {
	pub fn status(&self) -> StatusCode {
		match self {
			UpgradeError::NoKey | UpgradeError::WrongProtocol => StatusCode::BAD_REQUEST,
			UpgradeError::WrongVersion => StatusCode::UPGRADE_REQUIRED,
			UpgradeError::OriginRefused => StatusCode::FORBIDDEN,
		}
	}
}

pub fn is_upgrade(headers: &HeaderMap) -> bool {
	has_word(headers, CONNECTION, "upgrade") && has_word(headers, UPGRADE, "websocket")
}

pub fn accept_key(headers: &HeaderMap, origins: &[HeaderValue]) -> Result<String, UpgradeError> {
	if !origin_allowed(headers, origins) {
		return Err(UpgradeError::OriginRefused);
	}
	let key = headers.get(SEC_WEBSOCKET_KEY).ok_or(UpgradeError::NoKey)?;
	if headers.get(SEC_WEBSOCKET_VERSION).is_none_or(|version| version != VERSION) {
		return Err(UpgradeError::WrongVersion);
	}
	if !has_word(headers, SEC_WEBSOCKET_PROTOCOL, PROTOCOL) {
		return Err(UpgradeError::WrongProtocol);
	}
	Ok(derive_accept_key(key.as_bytes()))
}

pub async fn handle_upgrade(State(state): State<GraphqlServerState>, mut request: Request) -> Response {
	let headers = request.headers();
	if !is_upgrade(headers) {
		return match state.graphiql {
			true => handle_page(State(state)).await,
			false => (StatusCode::METHOD_NOT_ALLOWED, [(ALLOW, "POST")]).into_response(),
		};
	}
	let accept = match accept_key(headers, &state.origins) {
		Ok(accept) => accept,
		Err(error) => {
			let supported = [(UPGRADE, "websocket"), (SEC_WEBSOCKET_VERSION, VERSION)];
			return (error.status(), supported, error.to_string()).into_response();
		}
	};
	let metadata = metadata(headers);
	let address = address_of(request.uri().path());
	let upgraded = on(&mut request);
	spawn(async move {
		let stream = match upgraded.await {
			Ok(upgraded) => TokioIo::new(upgraded),
			Err(error) => {
				debug!("a graphql websocket was not upgraded: {error}");
				return;
			}
		};
		let config = WebSocketConfig::default()
			.max_message_size(Some(BODY_BYTES_MAX))
			.max_frame_size(Some(BODY_BYTES_MAX));
		let stream = WebSocketStream::from_raw_socket(stream, Role::Server, Some(config)).await;
		let shutdown = state.shutdown.clone();
		Connection::serve(stream, state, address, metadata, shutdown).await;
	});
	let accepted = [
		(UPGRADE, "websocket"),
		(CONNECTION, "Upgrade"),
		(SEC_WEBSOCKET_ACCEPT, accept.as_str()),
		(SEC_WEBSOCKET_PROTOCOL, PROTOCOL),
	];
	(StatusCode::SWITCHING_PROTOCOLS, accepted).into_response()
}

fn has_word(headers: &HeaderMap, name: HeaderName, word: &str) -> bool {
	headers.get_all(name)
		.iter()
		.filter_map(|value| value.to_str().ok())
		.flat_map(|value| value.split(','))
		.any(|own| own.trim().eq_ignore_ascii_case(word))
}

fn origin_allowed(headers: &HeaderMap, origins: &[HeaderValue]) -> bool {
	let Some(origin) = headers.get(ORIGIN) else {
		return true;
	};
	let address = origin.to_str().ok().and_then(|origin| origin.split_once("://")).map(|(_, address)| address);
	let host = headers.get(HOST).and_then(|host| host.to_str().ok());
	origins.contains(origin) || address.zip(host).is_some_and(|(address, host)| address.eq_ignore_ascii_case(host))
}
