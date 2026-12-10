// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_sub_server::format::WireFormat;
use reifydb_sub_subscription_durable::consumer::{
	DurableSubscriptionConsumers,
	request::{Acknowledgement, ConsumeOptions, ConsumeRequest},
};
use reifydb_subscription::delivery::DurableConsumerId;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount,
		temporal::parse::duration::parse_duration, uuid::Uuid7,
	},
};
use tokio::sync::mpsc;

use crate::{
	durable_subscription::delivery::WsDurableDelivery,
	ephemeral_subscription::registry::PushMessage,
	handler::{ConnectionContext, build_error},
	protocol::{
		DurableSubscriptionAcknowledgeRequest, DurableSubscriptionCancelRequest,
		DurableSubscriptionConsumeRequest, DurableSubscriptionExtendRequest,
	},
	response::Response,
};

pub(crate) async fn handle_durable_consume(
	request_id: &str,
	req: DurableSubscriptionConsumeRequest,
	conn: &mut ConnectionContext<'_>,
) -> Result<Option<String>, ValueError> {
	Ok(Some(consume(request_id, req, *conn.identity, conn.connection_id, conn.durable, conn.push_tx.clone())
		.await?))
}

pub(crate) async fn handle_durable_acknowledge(
	request_id: &str,
	req: DurableSubscriptionAcknowledgeRequest,
	conn: &mut ConnectionContext<'_>,
) -> Result<Option<String>, ValueError> {
	Ok(Some(acknowledge(request_id, req, *conn.identity, conn.connection_id, conn.durable).await?))
}

pub(crate) async fn handle_durable_extend(
	request_id: &str,
	req: DurableSubscriptionExtendRequest,
	conn: &mut ConnectionContext<'_>,
) -> Result<Option<String>, ValueError> {
	Ok(Some(extend(request_id, req, *conn.identity, conn.connection_id, conn.durable).await?))
}

pub(crate) fn handle_durable_cancel(
	request_id: &str,
	req: DurableSubscriptionCancelRequest,
	conn: &mut ConnectionContext<'_>,
) -> Option<String> {
	Some(cancel(request_id, req, *conn.identity, conn.connection_id, conn.durable))
}

pub(crate) fn close_durable_consumers_on_identity_change(conn: &ConnectionContext<'_>, before: Option<IdentityId>) {
	close_on_identity_change(conn.durable, conn.connection_id, before, *conn.identity);
}

fn close_on_identity_change(
	durable: Option<&DurableSubscriptionConsumers>,
	connection: Uuid7,
	before: Option<IdentityId>,
	after: Option<IdentityId>,
) {
	if before != after
		&& let Some(durable) = durable
	{
		durable.close_identity_changed(connection);
	}
}

async fn consume(
	request_id: &str,
	req: DurableSubscriptionConsumeRequest,
	identity: Option<IdentityId>,
	connection: Uuid7,
	durable: Option<&DurableSubscriptionConsumers>,
	push_tx: mpsc::UnboundedSender<PushMessage>,
) -> Result<String, ValueError> {
	let identity = match require_identity(request_id, identity) {
		Ok(identity) => identity,
		Err(response) => return Ok(response),
	};
	let (request, format) = match parse_consume(req) {
		Ok(parsed) => parsed,
		Err(message) => return Ok(build_error(request_id, "INVALID_REQUEST", &message)),
	};
	let durable = match require_service(request_id, durable) {
		Ok(durable) => durable,
		Err(response) => return Ok(response),
	};

	let delivery = Arc::new(WsDurableDelivery::new(push_tx, format));
	Ok(match durable.consume(connection, identity, request, delivery).await? {
		Ok(consuming) => {
			Response::durable_consuming(request_id, consuming.consumer.format(), consuming.subscription)
				.to_json()
		}
		Err(refusal) => Response::error(request_id, refusal).to_json(),
	})
}

async fn acknowledge(
	request_id: &str,
	req: DurableSubscriptionAcknowledgeRequest,
	identity: Option<IdentityId>,
	connection: Uuid7,
	durable: Option<&DurableSubscriptionConsumers>,
) -> Result<String, ValueError> {
	if let Err(response) = require_identity(request_id, identity) {
		return Ok(response);
	}
	let durable = match require_service(request_id, durable) {
		Ok(durable) => durable,
		Err(response) => return Ok(response),
	};
	let consumer = match parse_consumer_id(request_id, &req.consumer_id) {
		Ok(consumer) => consumer,
		Err(response) => return Ok(response),
	};

	let ack = Acknowledgement {
		accept: req.accept,
		release: req.release,
		reject: req.reject,
	};
	Ok(match durable.acknowledge(connection, consumer, ack).await? {
		Ok(stale) => Response::durable_acknowledged(request_id, req.consumer_id, stale).to_json(),
		Err(refusal) => Response::error(request_id, refusal).to_json(),
	})
}

async fn extend(
	request_id: &str,
	req: DurableSubscriptionExtendRequest,
	identity: Option<IdentityId>,
	connection: Uuid7,
	durable: Option<&DurableSubscriptionConsumers>,
) -> Result<String, ValueError> {
	if let Err(response) = require_identity(request_id, identity) {
		return Ok(response);
	}
	let durable = match require_service(request_id, durable) {
		Ok(durable) => durable,
		Err(response) => return Ok(response),
	};
	let consumer = match parse_consumer_id(request_id, &req.consumer_id) {
		Ok(consumer) => consumer,
		Err(response) => return Ok(response),
	};
	let by = match parse_positive_duration("by", &req.by) {
		Ok(by) => by,
		Err(message) => return Ok(build_error(request_id, "INVALID_REQUEST", &message)),
	};

	Ok(match durable.extend(connection, consumer, req.tokens, by).await? {
		Ok(stale) => Response::durable_extended(request_id, req.consumer_id, stale).to_json(),
		Err(refusal) => Response::error(request_id, refusal).to_json(),
	})
}

fn cancel(
	request_id: &str,
	req: DurableSubscriptionCancelRequest,
	identity: Option<IdentityId>,
	connection: Uuid7,
	durable: Option<&DurableSubscriptionConsumers>,
) -> String {
	if let Err(response) = require_identity(request_id, identity) {
		return response;
	}
	let durable = match require_service(request_id, durable) {
		Ok(durable) => durable,
		Err(response) => return response,
	};
	let consumers = match req
		.consumer_ids
		.iter()
		.map(|raw| parse_consumer_id(request_id, raw))
		.collect::<Result<Vec<DurableConsumerId>, String>>()
	{
		Ok(consumers) => consumers,
		Err(response) => return response,
	};

	durable.cancel(connection, &consumers);
	Response::durable_cancelled(request_id, req.consumer_ids).to_json()
}

fn require_identity(request_id: &str, identity: Option<IdentityId>) -> Result<IdentityId, String> {
	identity.ok_or_else(|| build_error(request_id, "AUTH_REQUIRED", "Authentication required"))
}

fn require_service<'a>(
	request_id: &str,
	durable: Option<&'a DurableSubscriptionConsumers>,
) -> Result<&'a DurableSubscriptionConsumers, String> {
	durable.ok_or_else(|| {
		build_error(
			request_id,
			"DURABLE_SUBSCRIPTION_SERVICE_UNAVAILABLE",
			"the durable subscription subsystem is not running on this server",
		)
	})
}

fn parse_consumer_id(request_id: &str, raw: &str) -> Result<DurableConsumerId, String> {
	DurableConsumerId::parse(raw).ok_or_else(|| {
		build_error(request_id, "INVALID_DURABLE_CONSUMER_ID", &format!("invalid consumer id '{raw}'"))
	})
}

fn parse_consume(req: DurableSubscriptionConsumeRequest) -> Result<(ConsumeRequest, WireFormat), String> {
	if req.worker.is_empty() {
		return Err("worker must not be empty".to_string());
	}
	if req.batch == Some(0) {
		return Err("batch must be greater than zero".to_string());
	}
	let lease_ttl = req.lease_ttl.as_deref().map(|raw| parse_positive_duration("lease_ttl", raw)).transpose()?;

	Ok((
		ConsumeRequest {
			subscription: req.subscription,
			worker: req.worker,
			options: ConsumeOptions {
				batch: req.batch.map(ClaimCount::new),
				lease_ttl,
			},
		},
		req.format,
	))
}

fn parse_positive_duration(field: &str, raw: &str) -> Result<Duration, String> {
	let duration = parse_duration(Fragment::internal(raw))
		.map_err(|err| format!("invalid {field} value '{raw}': {err:?}"))?;
	if !duration.is_positive() {
		return Err(format!("{field} must be greater than zero, got '{raw}'"));
	}
	Ok(duration)
}

#[cfg(test)]
mod tests;
