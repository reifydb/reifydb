// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine::ephemeral_subscription::HydrateError;
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_sub_core::{
	errors::CreateEphemeralSubscriptionError,
	handler::{
		EphemeralSubscribeError, handle_ephemeral_unsubscribe as shared_ephemeral_unsubscribe,
		hydrate_ephemeral_subscribe, register_ephemeral_subscribe,
	},
	host::EphemeralSubscribeHost,
};
use reifydb_sub_server::{
	execute::ExecuteError,
	interceptor::{Protocol, RequestMetadata},
	rql_length::RqlLength,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::identity::IdentityId,
};
use tokio::spawn;

use crate::{
	ephemeral_subscription::registry::{PushMessage, WsWireSink},
	handler::{ConnectionContext, build_error, error_to_response, execute_error},
	protocol::{
		EphemeralSubscribeDecodeError, EphemeralSubscriptionSubscribeRequest,
		EphemeralSubscriptionUnsubscribeRequest,
	},
	response::{EphemeralSubscriptionInfo, Response, ResponsePayload},
};

fn ephemeral_subscribe_identity(connection: Option<IdentityId>) -> IdentityId {
	connection.unwrap_or_else(IdentityId::anonymous)
}

pub(crate) async fn handle_ephemeral_subscribe(
	request_id: &str,
	req: EphemeralSubscriptionSubscribeRequest,
	conn: &mut ConnectionContext<'_>,
) -> Result<Option<String>, ValueError> {
	let identity: IdentityId = ephemeral_subscribe_identity(*conn.identity);
	let metadata = RequestMetadata::new(Protocol::WebSocket);
	let sink = WsWireSink::new(conn.push_tx.clone());

	let format = req.format;
	let queries = match req.into_queries() {
		Ok(queries) => queries,
		Err(e) => return Ok(Some(decode_error_to_response(request_id, e))),
	};

	if let Err(error) = RqlLength::of(queries.iter().map(|(rql, _, _)| rql.as_str())).check() {
		return Ok(Some(error_to_response(request_id, error)));
	}

	let host = conn.state.ephemeral_subscribe_host(metadata);
	match register_ephemeral_subscribe(
		&host,
		conn.connection_id,
		identity,
		&queries,
		sink.clone(),
		conn.registry,
		format,
		conn.shutdown.clone(),
	)
	.await?
	{
		Ok((ack, hydration)) => {
			let ctx = host.context().clone();
			let registry = conn.registry.clone();
			let push_tx = conn.push_tx.clone();
			let ephemeral_subscription_ids: Vec<EphemeralSubscriptionId> = ack
				.ephemeral_subscriptions
				.iter()
				.map(|entry| entry.ephemeral_subscription_id)
				.collect();
			let hydrating = spawn(async move {
				match hydrate_ephemeral_subscribe::<_, ExecuteError>(
					&ctx, &sink, &registry, format, hydration,
				)
				.await
				{
					Ok(Ok(())) => {}
					Ok(Err(error)) => {
						let diagnostic = hydration_close_reason(error);
						for ephemeral_subscription_id in ephemeral_subscription_ids {
							let _ = push_tx.send(
								PushMessage::EphemeralSubscriptionClosed {
									ephemeral_subscription_id,
									reason: Some(diagnostic.clone()),
								},
							);
						}
					}
					Err(error) => {
						panic!(
							"hydrating websocket subscriptions {ephemeral_subscription_ids:?} failed: {error}"
						)
					}
				}
			});
			conn.remote_tasks.extend(ack.remote_handles);
			conn.hydration_tasks.push(hydrating);
			let ephemeral_subscriptions: Vec<EphemeralSubscriptionInfo> = ack
				.ephemeral_subscriptions
				.into_iter()
				.map(|entry| EphemeralSubscriptionInfo {
					index: entry.index,
					ephemeral_subscription_id: entry.ephemeral_subscription_id.to_string(),
				})
				.collect();
			Ok(Some(Response::ephemeral_subscribed(request_id, ephemeral_subscriptions).to_json()))
		}
		Err(err) => Ok(Some(ephemeral_subscribe_error_to_response(request_id, err))),
	}
}

pub(crate) async fn handle_ephemeral_unsubscribe(
	request_id: &str,
	req: EphemeralSubscriptionUnsubscribeRequest,
	conn: &mut ConnectionContext<'_>,
) -> Result<Option<String>, ValueError> {
	let ephemeral_subscription_ids = match req
		.ephemeral_subscription_ids
		.iter()
		.map(|raw| raw.parse::<u64>().map(EphemeralSubscriptionId))
		.collect::<Result<Vec<_>, _>>()
	{
		Ok(ids) => ids,
		Err(_) => {
			return Ok(Some(build_error(
				request_id,
				"INVALID_EPHEMERAL_SUBSCRIPTION_ID",
				"Invalid subscription ID format",
			)));
		}
	};

	for ephemeral_subscription_id in &ephemeral_subscription_ids {
		if let Some(handle) = conn.remote_tasks.remove(ephemeral_subscription_id) {
			handle.abort();
		}
	}

	shared_ephemeral_unsubscribe(
		conn.state.engine(),
		conn.registry,
		conn.connection_id,
		&ephemeral_subscription_ids,
	)
	.await?;

	Ok(Some(Response::ephemeral_unsubscribed(request_id, req.ephemeral_subscription_ids).to_json()))
}

fn decode_error_to_response(request_id: &str, err: EphemeralSubscribeDecodeError) -> String {
	let (code, index, message) = match err {
		EphemeralSubscribeDecodeError::InvalidParams {
			index,
			message,
		} => ("INVALID_PARAMS", index, message),
		EphemeralSubscribeDecodeError::InvalidOptions {
			index,
			message,
		} => ("INVALID_OPTIONS", index, message),
	};
	Response::internal_error(request_id, code, message).with_index(index).to_json()
}

fn ephemeral_subscribe_error_to_response(request_id: &str, err: EphemeralSubscribeError<ExecuteError>) -> String {
	ephemeral_subscribe_error_response(request_id, err).to_json()
}

fn hydration_close_reason(err: EphemeralSubscribeError<ExecuteError>) -> Diagnostic {
	match ephemeral_subscribe_error_response("", err).payload {
		ResponsePayload::Err(err) => err.diagnostic.value,
		other => panic!("a subscribe error must build an error reply, got {other:?}"),
	}
}

fn ephemeral_subscribe_error_response(request_id: &str, err: EphemeralSubscribeError<ExecuteError>) -> Response {
	let index = err.index();
	let response = match err {
		EphemeralSubscribeError::Empty => Response::internal_error(
			request_id,
			"INVALID_EPHEMERAL_SUBSCRIBE",
			"Subscribe requires at least one query",
		),
		EphemeralSubscribeError::Create {
			error: CreateEphemeralSubscriptionError::Execute(e),
			..
		} => execute_error(request_id, e),
		EphemeralSubscribeError::RemoteConnect {
			message,
			..
		} => Response::internal_error(request_id, "REMOTE_EPHEMERAL_SUBSCRIBE_FAILED", message),
		EphemeralSubscribeError::RemoteRejected {
			diagnostic,
			..
		} => Response::error(request_id, *diagnostic),
		EphemeralSubscribeError::LeaseFailed {
			code,
			message,
		} => Response::internal_error(request_id, code, message),
		EphemeralSubscribeError::HydrationBackpressure => Response::internal_error(
			request_id,
			"HYDRATION_BACKPRESSURE",
			"Live diffs overflowed warming buffer during hydration; retry with smaller TAKE or lower hydration.max_rows",
		),
		EphemeralSubscribeError::HydrationFailed {
			error,
			rql,
			rows_max,
			..
		} => hydrate_error_to_response(request_id, error, &rql, rows_max.rows()),
		EphemeralSubscribeError::HydrationServiceUnavailable(msg) => {
			Response::internal_error(request_id, "EPHEMERAL_SUBSCRIPTION_SERVICE_UNAVAILABLE", msg)
		}
	};
	match index {
		Some(index) => response.with_index(index),
		None => response,
	}
}

fn hydrate_error_to_response(request_id: &str, err: HydrateError, rql: &str, cap: u64) -> Response {
	Response::internal_error(request_id, err.wire_code(), err.wire_message(rql, cap))
}

#[cfg(test)]
mod tests;
