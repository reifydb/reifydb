// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_codec::frame::decode::decode_frames;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::sources::WithSources,
	value::{duration::Duration, queue::claim_count::ClaimCount},
};
use serde_json::{Value as JsonValue, from_str};
use tokio::{spawn, sync::mpsc};
use tonic::{Request, codec::Streaming};

use crate::{
	durable_subscription::{DurableConsumeOptions, DurableMark, DurableRecords},
	error::ClientError,
	grpc::{
		client::{GrpcClient, proto::status_to_error, stream::StreamTask},
		generated::{
			DurableSubscriptionAcknowledgeRequest, DurableSubscriptionCancelRequest,
			DurableSubscriptionClosedEvent, DurableSubscriptionConsumeRequest,
			DurableSubscriptionConsumingEvent, DurableSubscriptionEvent, DurableSubscriptionExtendRequest,
			DurableSubscriptionRecordsEvent, durable_subscription_event::Event,
		},
	},
};

const CONTENT_TYPE_RBCF: &str = "application/vnd.reifydb.rbcf";

impl GrpcClient {
	pub async fn durable_consume(
		&self,
		subscription: &str,
		worker: &str,
		options: DurableConsumeOptions,
	) -> Result<GrpcDurableConsumer, ValueError> {
		let mut client = self.inner.clone();
		let mut req = Request::new(DurableSubscriptionConsumeRequest {
			subscription: subscription.to_string(),
			worker: worker.to_string(),
			batch: options.batch.map(ClaimCount::count),
			lease_ttl: options.lease_ttl.map(|lease_ttl| lease_ttl.to_string()),
		});
		self.attach_auth(&mut req);

		let mut stream = client.durable_subscription_consume(req).await.map_err(status_to_error)?.into_inner();
		let consuming = consume_durable_consuming(&mut stream).await?;

		let (sender, records_rx) = mpsc::channel::<DurableRecords>(100);
		let close_reason = Arc::new(OnceLock::new());
		let reader = DurableStreamReader {
			connection_id: consuming.connection_id.clone(),
			sender,
			close_reason: close_reason.clone(),
		};

		Ok(GrpcDurableConsumer {
			durable_consumer_id: consuming.consumer_id,
			connection_id: consuming.connection_id,
			records_rx,
			close_reason,
			_task: StreamTask(spawn(reader.run(stream))),
		})
	}

	pub async fn durable_acknowledge(&self, records: &DurableRecords) -> Result<Vec<String>, ValueError> {
		let mut client = self.inner.clone();
		let mut req = Request::new(DurableSubscriptionAcknowledgeRequest {
			connection_id: connection_of(records)?,
			consumer_id: records.durable_consumer_id.clone(),
			accept: records.marked(DurableMark::Accept),
			release: records.marked(DurableMark::Release),
			reject: records.marked(DurableMark::Reject),
		});
		self.attach_auth(&mut req);

		let response = client.durable_subscription_acknowledge(req).await.map_err(status_to_error)?;
		Ok(response.into_inner().stale)
	}

	pub async fn durable_extend(&self, records: &DurableRecords, by: Duration) -> Result<Vec<String>, ValueError> {
		let mut client = self.inner.clone();
		let mut req = Request::new(DurableSubscriptionExtendRequest {
			connection_id: connection_of(records)?,
			consumer_id: records.durable_consumer_id.clone(),
			tokens: records.tokens(),
			by: by.to_string(),
		});
		self.attach_auth(&mut req);

		let response = client.durable_subscription_extend(req).await.map_err(status_to_error)?;
		Ok(response.into_inner().stale)
	}

	pub async fn durable_cancel(&self, consumers: &[&GrpcDurableConsumer]) -> Result<(), ValueError> {
		for consumer in consumers {
			let mut client = self.inner.clone();
			let mut req = Request::new(DurableSubscriptionCancelRequest {
				connection_id: consumer.connection_id.clone(),
				consumer_id: consumer.durable_consumer_id.clone(),
			});
			self.attach_auth(&mut req);
			client.durable_subscription_cancel(req).await.map_err(status_to_error)?;
		}
		Ok(())
	}
}

fn connection_of(records: &DurableRecords) -> Result<String, ValueError> {
	records.connection_id().map(str::to_string).ok_or_else(|| {
		ClientError::UnexpectedResponse(
			"records were not received over a gRPC durable consume stream".to_string(),
		)
		.into()
	})
}

async fn consume_durable_consuming(
	stream: &mut Streaming<DurableSubscriptionEvent>,
) -> Result<DurableSubscriptionConsumingEvent, ValueError> {
	let first = stream.message().await.map_err(status_to_error)?.ok_or_else(|| {
		ClientError::UnexpectedResponse("Stream closed before receiving the consumer id".to_string())
	})?;
	match first.event {
		Some(Event::DurableSubscriptionConsuming(consuming)) => Ok(consuming),
		_ => Err(ClientError::UnexpectedResponse(
			"Expected DurableSubscriptionConsumingEvent as first message".to_string(),
		)
		.into()),
	}
}

pub(crate) struct DurableStreamReader {
	pub(crate) connection_id: String,
	pub(crate) sender: mpsc::Sender<DurableRecords>,
	pub(crate) close_reason: Arc<OnceLock<Diagnostic>>,
}

impl DurableStreamReader {
	async fn run(self, mut stream: Streaming<DurableSubscriptionEvent>) {
		loop {
			match stream.message().await {
				Ok(Some(message)) => match message.event {
					Some(Event::DurableSubscriptionRecords(records)) => {
						if self.sender.send(self.records(records)).await.is_err() {
							return;
						}
					}
					Some(Event::DurableSubscriptionClosed(closed)) => {
						self.close(closed);
						return;
					}
					Some(Event::DurableSubscriptionConsuming(_)) | None => {}
				},
				Ok(None) => return,
				Err(status) => {
					let _ = self.close_reason.set(*status_to_error(status).0);
					return;
				}
			}
		}
	}

	pub(crate) fn records(&self, records: DurableSubscriptionRecordsEvent) -> DurableRecords {
		let decoded = decode_frames(&records.rbcf).map_err(|e| e.to_string());
		DurableRecords::decoded(records.consumer_id, CONTENT_TYPE_RBCF.to_string(), JsonValue::Null, decoded)
			.on_connection(self.connection_id.clone())
	}

	pub(crate) fn close(&self, closed: DurableSubscriptionClosedEvent) {
		let Some(reason) = closed.reason else {
			return;
		};
		let reason =
			from_str::<WithSources<Diagnostic>>(&reason).map(|carried| carried.value).unwrap_or_else(|e| {
				let undecodable: ValueError =
					ClientError::Decode(format!("failed to decode the close reason: {}", e)).into();
				*undecodable.0
			});
		let _ = self.close_reason.set(reason);
	}
}

pub struct GrpcDurableConsumer {
	durable_consumer_id: String,
	connection_id: String,
	records_rx: mpsc::Receiver<DurableRecords>,
	close_reason: Arc<OnceLock<Diagnostic>>,
	_task: StreamTask,
}

impl GrpcDurableConsumer {
	pub fn durable_consumer_id(&self) -> &str {
		&self.durable_consumer_id
	}

	pub async fn durable_recv(&mut self) -> Option<DurableRecords> {
		self.records_rx.recv().await
	}

	pub fn durable_close_reason(&self) -> Option<&Diagnostic> {
		self.close_reason.get()
	}
}

#[cfg(test)]
mod tests;
