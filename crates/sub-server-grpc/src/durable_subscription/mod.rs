// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::{
	result_set::ResultSet,
	row::{layout::RowLayout, view::Row},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sub_subscription_durable::consumer::request::{Acknowledgement, ConsumeOptions, ConsumeRequest, Consuming};
use reifydb_subscription::delivery::{DurableConsumerId, DurableDelivery, DurableSubscriptionDelivery};
use reifydb_value::{
	error::Diagnostic,
	fragment::{Fragment, sources::WithSources},
	value::{
		duration::Duration,
		identity::IdentityId,
		queue::claim_count::ClaimCount,
		temporal::parse::duration::parse_duration,
		uuid::{Uuid7, parse::parse_uuid7},
	},
};
use serde_json::to_string as to_json;
use tokio::sync::{Notify, mpsc};
use tonic::Status;

use crate::{
	ephemeral_subscription::{WireFormat, encode_change_payload},
	generated::{
		DurableSubscriptionAcknowledgeRequest, DurableSubscriptionClosedEvent,
		DurableSubscriptionConsumeRequest, DurableSubscriptionConsumingEvent, DurableSubscriptionEvent,
		DurableSubscriptionRecordsEvent, durable_subscription_event::Event,
	},
};

pub type DurableEventSender = mpsc::UnboundedSender<Result<DurableSubscriptionEvent, Status>>;

pub struct GrpcDurableDelivery {
	gate: Mutex<Gate>,
	done: Arc<Notify>,
}

enum Gate {
	Pending(Vec<Event>),
	Open(DurableEventSender),
}

impl GrpcDurableDelivery {
	pub fn new(done: Arc<Notify>) -> Self {
		Self {
			gate: Mutex::new(Gate::Pending(Vec::new())),
			done,
		}
	}

	pub fn start(&self, tx: DurableEventSender, connection: Uuid7, consuming: Consuming) {
		let mut gate = self.gate.lock();
		send(
			&tx,
			Event::DurableSubscriptionConsuming(DurableSubscriptionConsumingEvent {
				connection_id: connection.to_string(),
				consumer_id: consuming.consumer.format(),
				subscription: consuming.subscription,
			}),
		);
		if let Gate::Pending(pending) = &mut *gate {
			for event in pending.drain(..) {
				send(&tx, event);
			}
		}
		*gate = Gate::Open(tx);
	}

	fn deliver(&self, event: Event) -> DurableDelivery {
		match &mut *self.gate.lock() {
			Gate::Pending(pending) => {
				pending.push(event);
				DurableDelivery::Delivered
			}
			Gate::Open(tx) => send(tx, event),
		}
	}
}

fn send(tx: &DurableEventSender, event: Event) -> DurableDelivery {
	let event = DurableSubscriptionEvent {
		event: Some(event),
	};
	if tx.send(Ok(event)).is_ok() {
		DurableDelivery::Delivered
	} else {
		DurableDelivery::Disconnected
	}
}

impl DurableSubscriptionDelivery for GrpcDurableDelivery {
	fn deliver_records(
		&self,
		consumer: DurableConsumerId,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DurableDelivery {
		let result_set = match ResultSet::new(&layout, rows) {
			Ok(result_set) => result_set,
			Err(error) => {
				return DurableDelivery::EncodeFailed {
					message: error.to_string(),
				};
			}
		};
		match encode_change_payload(vec![result_set], WireFormat::Rbcf) {
			Ok(rbcf) => self.deliver(Event::DurableSubscriptionRecords(DurableSubscriptionRecordsEvent {
				consumer_id: consumer.format(),
				rbcf,
			})),
			Err(status) => DurableDelivery::EncodeFailed {
				message: status.message().to_string(),
			},
		}
	}

	fn deliver_closed(&self, consumer: DurableConsumerId, reason: Option<Diagnostic>) -> DurableDelivery {
		let reason = match reason
			.map(|value| WithSources {
				value,
			})
			.as_ref()
			.map(to_json)
			.transpose()
		{
			Ok(reason) => reason,
			Err(error) => {
				return DurableDelivery::EncodeFailed {
					message: error.to_string(),
				};
			}
		};
		let delivered = self.deliver(Event::DurableSubscriptionClosed(DurableSubscriptionClosedEvent {
			consumer_id: consumer.format(),
			reason,
		}));
		self.done.notify_one();
		delivered
	}

	fn is_busy(&self) -> bool {
		false
	}
}

#[derive(Clone)]
pub struct DurableStream {
	pub identity: IdentityId,
	pub consumer: DurableConsumerId,
	pub done: Arc<Notify>,
}

#[derive(Clone, Default)]
pub struct DurableStreams(Arc<Mutex<HashMap<Uuid7, DurableStream>>>);

impl DurableStreams {
	pub fn insert(&self, connection: Uuid7, stream: DurableStream) {
		self.0.lock().insert(connection, stream);
	}

	pub fn remove(&self, connection: &Uuid7) {
		self.0.lock().remove(connection);
	}

	pub fn owned(
		&self,
		connection_id: &str,
		consumer: DurableConsumerId,
		identity: IdentityId,
	) -> Option<(Uuid7, DurableStream)> {
		let connection = parse_uuid7(Fragment::internal(connection_id)).ok()?;
		let stream = self.0.lock().get(&connection).cloned()?;
		(stream.identity == identity && stream.consumer == consumer).then_some((connection, stream))
	}
}

pub fn parse_consume(req: DurableSubscriptionConsumeRequest) -> Result<ConsumeRequest, String> {
	if req.worker.is_empty() {
		return Err("worker must not be empty".to_string());
	}
	if req.batch == Some(0) {
		return Err("batch must be greater than zero".to_string());
	}
	let lease_ttl = req.lease_ttl.as_deref().map(|raw| parse_positive_duration("lease_ttl", raw)).transpose()?;

	Ok(ConsumeRequest {
		subscription: req.subscription,
		worker: req.worker,
		options: ConsumeOptions {
			batch: req.batch.map(ClaimCount::new),
			lease_ttl,
		},
	})
}

pub fn parse_positive_duration(field: &str, raw: &str) -> Result<Duration, String> {
	let duration = parse_duration(Fragment::internal(raw))
		.map_err(|err| format!("invalid {field} value '{raw}': {err:?}"))?;
	if !duration.is_positive() {
		return Err(format!("{field} must be greater than zero, got '{raw}'"));
	}
	Ok(duration)
}

pub fn parse_consumer_id(raw: &str) -> Result<DurableConsumerId, String> {
	DurableConsumerId::parse(raw).ok_or_else(|| format!("invalid consumer id '{raw}'"))
}

pub fn acknowledgement(req: DurableSubscriptionAcknowledgeRequest) -> Acknowledgement {
	Acknowledgement {
		accept: req.accept,
		release: req.release,
		reject: req.reject,
	}
}

pub fn every_token(ack: Acknowledgement) -> Vec<String> {
	ack.accept.into_iter().chain(ack.release).chain(ack.reject).collect()
}

#[cfg(test)]
mod tests;
