// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use futures_util::{SinkExt, StreamExt, stream::SplitSink};
use reifydb_core::actors::server::ServerMessage;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::actor::{mailbox::ActorRef, system::ActorHandle};
use reifydb_sub_core::cleanup::cleanup_ephemeral_subscription;
use reifydb_sub_server::{
	actor::{ServerActor, ServerActorHandle},
	auth::{AuthError, is_token_revoked},
	execute::ExecuteError,
	state::AppState,
};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, identity::IdentityId, uuid::Uuid7},
};
use serde_json::from_str;
use tokio::{
	io::{AsyncRead, AsyncWrite},
	net::TcpStream,
	select,
	sync::{mpsc, watch},
	task::JoinHandle,
	time::{Instant, interval_at, sleep, timeout},
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};
use tracing::{debug, error, warn};
use uuid::Builder;

use crate::{
	acceptor::Access,
	durable_subscription::handler::{
		handle_durable_acknowledge, handle_durable_cancel, handle_durable_consume, handle_durable_extend,
	},
	ephemeral_subscription::{
		handler::{handle_ephemeral_subscribe, handle_ephemeral_unsubscribe},
		registry::{EphemeralSubscriptionRegistry, PushMessage},
	},
	handler::{
		auth::{auth_error_response, handle_auth, handle_logout},
		call::handle_call,
		statement::{handle_admin, handle_command, handle_query, handle_queue_claim},
	},
	protocol::{Request, RequestPayload},
	response::{Response, ServerPush},
};

mod auth;
mod call;
mod parked_claims;
mod statement;

pub(crate) enum WsResponse {
	Text(String),
	Binary(Vec<u8>),
}

pub async fn handle_connection<S>(
	stream: S,
	peer: Option<SocketAddr>,
	state: AppState,
	registry: Arc<EphemeralSubscriptionRegistry>,
	durable: Option<DurableSubscriptionConsumers>,
	mut shutdown: watch::Receiver<bool>,
	access: Access,
) where
	S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let connection_id = generate_connection_id(&state);

	let Some(ws_stream) = accept_ws_with_timeout(stream).await else {
		return;
	};

	debug!("WebSocket connection {} established from {:?}", connection_id, peer);
	let (mut sender, mut receiver) = ws_stream.split();

	let (actor_handle, actor_ref) = spawn_connection_actor(&state, connection_id);
	let actor_handle = ServerActorHandle::new(actor_handle);

	let (push_tx, mut push_rx) = mpsc::unbounded_channel::<PushMessage>();

	let (deferred_tx, mut deferred_rx) = mpsc::unbounded_channel::<WsResponse>();

	let mut identity: Option<IdentityId> = Some(IdentityId::anonymous());
	let mut auth_token: Option<String> = None;

	let mut remote_tasks: HashMap<EphemeralSubscriptionId, JoinHandle<()>> = HashMap::new();

	let mut hydration_tasks: Vec<JoinHandle<()>> = Vec::new();

	let mut claim_tasks: Vec<JoinHandle<()>> = Vec::new();

	let mut shutting_down = false;

	let period = state.keepalive_interval().to_std();
	let idle_limit = period + state.keepalive_timeout().to_std();
	let mut keepalive = interval_at(Instant::now() + period, period);
	let mut deadline = Box::pin(sleep(idle_limit));

	loop {
		claim_tasks.retain(|handle| !handle.is_finished());
		hydration_tasks.retain(|handle| !handle.is_finished());

		select! {
			biased;

			result = shutdown.changed() => {
				if result.is_err() || *shutdown.borrow() {
					debug!("WebSocket connection {:?} shutting down", peer);
					shutting_down = true;
					let _ = sender.send(Message::Close(None)).await;
					break;
				}
			}

			Some(deferred) = deferred_rx.recv() => {
				let msg = match deferred {
					WsResponse::Text(text) => Message::Text(text.into()),
					WsResponse::Binary(data) => Message::Binary(data.into()),
				};
				if sender.send(msg).await.is_err() {
					debug!("Failed to send deferred response to {:?}", peer);
					break;
				}
			}

			Some(push) = push_rx.recv() => {
				let msg = match push {
					PushMessage::ChangeJson { entries } => Message::Text(ServerPush::change(entries).to_json().into()),
					PushMessage::ChangeRbcf { envelope } => Message::Binary(envelope.into()),
					PushMessage::EphemeralSubscriptionClosed { ephemeral_subscription_id, reason } => {
						Message::Text(ServerPush::ephemeral_subscription_closed(ephemeral_subscription_id.to_string(), reason).to_json().into())
					}
					PushMessage::DurableRecordsJson { payload } => Message::Text(ServerPush::durable_subscription_records(payload).to_json().into()),
					PushMessage::DurableRecordsRbcf { envelope } => Message::Binary(envelope.into()),
					PushMessage::DurableSubscriptionClosed { consumer_id, reason } => {
						Message::Text(ServerPush::durable_subscription_closed(consumer_id, reason).to_json().into())
					}
				};
				if sender.send(msg).await.is_err() {
					debug!("Failed to send push message to {:?}", peer);
					break;
				}
			}

			_ = &mut deadline => {
				debug!("WebSocket peer {:?} missed keepalive, closing", peer);
				break;
			}

			_ = keepalive.tick() => {
				if connection_is_revoked(&state, connection_id, auth_token.as_deref()) {
					close_revoked(&mut sender, "0").await;
					break;
				}
				if sender.send(Message::Ping(Default::default())).await.is_err() {
					debug!("Failed to send keepalive ping to {:?}", peer);
					break;
				}
			}

			msg = receiver.next() => {
				deadline.as_mut().reset(Instant::now() + idle_limit);
				match msg {
					Some(Ok(Message::Text(text))) => {
						if connection_is_revoked(&state, connection_id, auth_token.as_deref()) {
							close_revoked(&mut sender, &request_id_of(&text)).await;
							break;
						}
						let response = process_message(
							&text,
							&mut ConnectionContext {
								state: &state,
								actor_ref: &actor_ref,
								identity: &mut identity,
								auth_token: &mut auth_token,
								connection_id,
								registry: &registry,
								durable: durable.as_ref(),
								push_tx: push_tx.clone(),
								remote_tasks: &mut remote_tasks,
								hydration_tasks: &mut hydration_tasks,
								claim_tasks: &mut claim_tasks,
								deferred_tx: deferred_tx.clone(),
								shutdown: shutdown.clone(),
								access,
							},
						).await.unwrap_or_else(|error| panic!("websocket connection {connection_id} failed: {error}"));
						if let Some(resp) = response {
							let msg = match resp {
								WsResponse::Text(text) => Message::Text(text.into()),
								WsResponse::Binary(data) => Message::Binary(data.into()),
							};
							if sender.send(msg).await.is_err() {
								debug!("Failed to send response to {:?}", peer);
								break;
							}
						}
					}
					Some(Ok(Message::Ping(data))) => {
						if sender.send(Message::Pong(data)).await.is_err() {
							break;
						}
					}
					Some(Ok(Message::Pong(_))) => {
					}
					Some(Ok(Message::Close(frame))) => {
						debug!("Client {:?} closed connection: {:?}", peer, frame);
						break;
					}
					Some(Ok(Message::Binary(_))) => {

						let err = build_error("0", "UNSUPPORTED", "Binary messages not supported");
						let _ = sender.send(Message::Text(err.into())).await;
					}
					Some(Ok(Message::Frame(_))) => {
					}
					Some(Err(e)) => {
						warn!("WebSocket error from {:?}: {}", peer, e);
						break;
					}
					None => {
						debug!("Client {:?} disconnected", peer);
						break;
					}
				}
			}
		}
	}

	drop(actor_handle);
	for handle in claim_tasks {
		handle.abort();
	}
	abort_remote_tasks(remote_tasks, hydration_tasks);
	if let Some(durable) = &durable {
		durable.close_connection(connection_id);
	}
	if shutting_down {
		registry.cleanup_connection(connection_id);
	} else if let Err(error) =
		cleanup_connection_ephemeral_subscriptions(state.engine(), &registry, connection_id).await
	{
		panic!("websocket connection {connection_id} failed to clean up: {error}");
	}

	debug!("WebSocket connection {} from {:?} cleaned up", connection_id, peer);
}

fn connection_is_revoked(state: &AppState, connection_id: Uuid7, token: Option<&str>) -> bool {
	is_token_revoked(state.auth_service(), token)
		.unwrap_or_else(|e| panic!("websocket connection {connection_id} could not check its token: {e}"))
}

fn request_id_of(text: &str) -> String {
	from_str::<Request>(text).map_or_else(|_| "0".to_string(), |request| request.id)
}

async fn close_revoked<S: AsyncRead + AsyncWrite + Unpin>(
	sender: &mut SplitSink<WebSocketStream<S>, Message>,
	request_id: &str,
) {
	let (code, message) = auth_error_response(&AuthError::InvalidToken);
	let refusal = build_error(request_id, code, &message);
	let _ = sender.send(Message::Text(refusal.into())).await;
	let _ = sender.send(Message::Close(None)).await;
}

#[inline]
fn generate_connection_id(state: &AppState) -> Uuid7 {
	let millis =
		u64::try_from(state.clock().now().to_millis()).expect("system clock is never before the Unix epoch");
	let random_bytes = state.rng().infra_bytes_10();
	Uuid7::from(Builder::from_unix_timestamp_millis(millis, &random_bytes).into_uuid())
}

#[inline]
pub(crate) fn configure_stream(stream: &TcpStream, peer: Option<SocketAddr>) {
	if let Err(e) = stream.set_nodelay(true) {
		warn!("Failed to set TCP_NODELAY for {:?}: {}", peer, e);
	}
}

#[inline]
async fn accept_ws_with_timeout<S: AsyncRead + AsyncWrite + Unpin>(stream: S) -> Option<WebSocketStream<S>> {
	match timeout(Duration::from_seconds(30).unwrap().to_std(), accept_async(stream)).await {
		Ok(Ok(ws)) => Some(ws),
		_ => None,
	}
}

#[inline]
fn spawn_connection_actor(
	state: &AppState,
	connection_id: Uuid7,
) -> (ActorHandle<ServerMessage>, ActorRef<ServerMessage>) {
	let actor = ServerActor::new(state.engine_clone(), state.auth_service().clone(), state.clock().clone());
	let actor_handle = state.spawner().spawn_ephemeral(&format!("ws-{}", connection_id), actor);
	let actor_ref = actor_handle.actor_ref().clone();
	(actor_handle, actor_ref)
}

#[inline]
fn abort_remote_tasks(
	remote_tasks: HashMap<EphemeralSubscriptionId, JoinHandle<()>>,
	hydration_tasks: Vec<JoinHandle<()>>,
) {
	for (_, handle) in remote_tasks {
		handle.abort();
	}
	for handle in hydration_tasks {
		handle.abort();
	}
}

#[inline]
async fn cleanup_connection_ephemeral_subscriptions(
	engine: &StandardEngine,
	registry: &Arc<EphemeralSubscriptionRegistry>,
	connection_id: Uuid7,
) -> Result<(), ValueError> {
	let ephemeral_subscription_ids = registry.cleanup_connection(connection_id);
	for ephemeral_subscription_id in ephemeral_subscription_ids {
		cleanup_ephemeral_subscription(engine, ephemeral_subscription_id).await?;
	}
	Ok(())
}

type ConnectionId = Uuid7;

pub(crate) struct ConnectionContext<'a> {
	pub state: &'a AppState,
	pub actor_ref: &'a ActorRef<ServerMessage>,
	pub identity: &'a mut Option<IdentityId>,
	pub auth_token: &'a mut Option<String>,
	pub connection_id: ConnectionId,
	pub registry: &'a Arc<EphemeralSubscriptionRegistry>,
	pub durable: Option<&'a DurableSubscriptionConsumers>,
	pub push_tx: mpsc::UnboundedSender<PushMessage>,
	pub remote_tasks: &'a mut HashMap<EphemeralSubscriptionId, JoinHandle<()>>,
	pub hydration_tasks: &'a mut Vec<JoinHandle<()>>,
	pub claim_tasks: &'a mut Vec<JoinHandle<()>>,
	pub deferred_tx: mpsc::UnboundedSender<WsResponse>,
	pub shutdown: watch::Receiver<bool>,
	pub access: Access,
}

async fn process_message(text: &str, conn: &mut ConnectionContext<'_>) -> Result<Option<WsResponse>, ValueError> {
	let request: Request = match from_str(text) {
		Ok(r) => r,
		Err(e) => {
			return Ok(Some(WsResponse::Text(build_error(
				"0",
				"PARSE_ERROR",
				&format!("Invalid JSON: {}", e),
			))));
		}
	};

	let required = required_access(&request.payload);
	if required > conn.access {
		return Ok(Some(WsResponse::Text(build_error(
			&request.id,
			"FORBIDDEN",
			&format!(
				"this connection allows {:?} requests at most, this request needs {:?}",
				conn.access, required
			),
		))));
	}

	Ok(match request.payload {
		RequestPayload::Auth(auth) => handle_auth(&request.id, auth, conn).await,
		RequestPayload::Admin(_) if !conn.state.admin_enabled() => {
			Some(WsResponse::Text(build_error(&request.id, "NOT_FOUND", "Unknown request type")))
		}
		RequestPayload::Admin(a) => handle_admin(&request.id, a, conn).await,
		RequestPayload::Query(q) => handle_query(&request.id, q, conn).await,
		RequestPayload::Command(c) => handle_command(&request.id, c, conn).await,
		RequestPayload::Call(co) => {
			let identity: IdentityId = conn.identity.unwrap_or(IdentityId::anonymous());
			match handle_call(&request.id, identity, co, conn).await {
				Ok(resp) => Some(resp),
				Err(msg) => Some(WsResponse::Text(msg)),
			}
		}
		RequestPayload::EphemeralSubscriptionSubscribe(sub) => {
			handle_ephemeral_subscribe(&request.id, sub, conn).await?.map(WsResponse::Text)
		}
		RequestPayload::QueueClaim(claim) => handle_queue_claim(&request.id, claim, conn),
		RequestPayload::DurableSubscriptionConsume(consume) => {
			handle_durable_consume(&request.id, consume, conn).await?.map(WsResponse::Text)
		}
		RequestPayload::DurableSubscriptionAcknowledge(acknowledge) => {
			handle_durable_acknowledge(&request.id, acknowledge, conn).await?.map(WsResponse::Text)
		}
		RequestPayload::DurableSubscriptionExtend(extend) => {
			handle_durable_extend(&request.id, extend, conn).await?.map(WsResponse::Text)
		}
		RequestPayload::DurableSubscriptionCancel(cancel) => {
			handle_durable_cancel(&request.id, cancel, conn).map(WsResponse::Text)
		}
		RequestPayload::Logout => handle_logout(&request.id, conn).await,
		RequestPayload::EphemeralSubscriptionUnsubscribe(unsub) => {
			handle_ephemeral_unsubscribe(&request.id, unsub, conn).await?.map(WsResponse::Text)
		}
	})
}

fn required_access(payload: &RequestPayload) -> Access {
	match payload {
		RequestPayload::Admin(_) => Access::Admin,
		RequestPayload::Command(_)
		| RequestPayload::Call(_)
		| RequestPayload::QueueClaim(_)
		| RequestPayload::DurableSubscriptionConsume(_)
		| RequestPayload::DurableSubscriptionAcknowledge(_)
		| RequestPayload::DurableSubscriptionExtend(_)
		| RequestPayload::DurableSubscriptionCancel(_) => Access::Command,
		RequestPayload::Auth(_)
		| RequestPayload::Query(_)
		| RequestPayload::EphemeralSubscriptionSubscribe(_)
		| RequestPayload::EphemeralSubscriptionUnsubscribe(_)
		| RequestPayload::Logout => Access::Query,
	}
}

pub(crate) fn error_to_response(id: &str, e: ExecuteError) -> String {
	execute_error(id, e).to_json()
}

pub(crate) fn execute_error(id: &str, e: ExecuteError) -> Response {
	match e {
		ExecuteError::Timeout => Response::internal_error(id, "QUERY_TIMEOUT", "Query execution timed out"),
		ExecuteError::Cancelled => Response::internal_error(id, "QUERY_CANCELLED", "Query was cancelled"),
		ExecuteError::Disconnected => {
			error!("Query stream disconnected unexpectedly");
			Response::internal_error(id, "INTERNAL_ERROR", "Internal server error")
		}
		ExecuteError::Rejected {
			code,
			message,
		} => Response::rejected(id, &code, &message),
		ExecuteError::Engine {
			diagnostic,
			rql,
		} => {
			let mut diag = (*diagnostic).clone();
			if diag.rql.is_none() && !rql.is_empty() {
				diag.rql = Some(rql);
			}
			Response::error(id, diag)
		}
	}
}

pub(crate) fn build_error(id: &str, code: &str, message: &str) -> String {
	Response::internal_error(id, code, message).to_json()
}

#[cfg(test)]
mod tests;
