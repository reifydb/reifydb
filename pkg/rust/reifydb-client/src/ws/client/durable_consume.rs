// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_value::{error::ValueError, value::duration::Duration};
use tokio::sync::mpsc;

use crate::{
	DurableSubscriptionAcknowledgeRequest, DurableSubscriptionCancelRequest, DurableSubscriptionConsumeRequest,
	DurableSubscriptionExtendRequest, Request, RequestPayload, ResponsePayload,
	durable_subscription::{DurableConsumeOptions, DurableMark, DurableRecords},
	error::ClientError,
	utils::generate_request_id,
	ws::client::{DurableEntry, WsClient, WsDurableConsumer},
};

impl WsClient {
	pub async fn durable_consume(
		&self,
		subscription: &str,
		worker: &str,
		options: DurableConsumeOptions,
	) -> Result<WsDurableConsumer, ValueError> {
		let req_id = generate_request_id();
		let (sender, records_rx) = mpsc::channel::<DurableRecords>(100);
		let close_reason = Arc::new(OnceLock::new());
		self.shared.pending_durable_consumes.lock().await.insert(
			req_id.clone(),
			DurableEntry {
				sender,
				close_reason: close_reason.clone(),
			},
		);

		let request = Request {
			id: req_id.clone(),
			payload: RequestPayload::DurableSubscriptionConsume(DurableSubscriptionConsumeRequest {
				subscription: subscription.to_string(),
				worker: worker.to_string(),
				batch: options.batch,
				lease_ttl: options.lease_ttl.map(|lease_ttl| lease_ttl.to_string()),
				format: self.wire_format(),
			}),
		};

		let response = match self.send_request_json(request).await {
			Ok(r) => r,
			Err(e) => {
				self.shared.pending_durable_consumes.lock().await.remove(&req_id);
				return Err(e);
			}
		};

		match response.payload {
			ResponsePayload::DurableSubscriptionConsuming(consuming) => Ok(WsDurableConsumer {
				durable_consumer_id: consuming.consumer_id,
				records_rx,
				close_reason,
			}),
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => {
				self.shared.pending_durable_consumes.lock().await.remove(&req_id);
				Err(ClientError::UnexpectedResponse(
					"unexpected response type for durable consume".to_string(),
				)
				.into())
			}
		}
	}

	pub async fn durable_acknowledge(&self, records: &DurableRecords) -> Result<Vec<String>, ValueError> {
		let request = Request {
			id: generate_request_id(),
			payload: RequestPayload::DurableSubscriptionAcknowledge(
				DurableSubscriptionAcknowledgeRequest {
					consumer_id: records.durable_consumer_id.clone(),
					accept: records.marked(DurableMark::Accept),
					release: records.marked(DurableMark::Release),
					reject: records.marked(DurableMark::Reject),
				},
			),
		};

		let response = self.send_request_json(request).await?;
		match response.payload {
			ResponsePayload::DurableSubscriptionAcknowledged(acknowledged) => Ok(acknowledged.stale),
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => Err(ClientError::UnexpectedResponse(
				"unexpected response type for durable acknowledge".to_string(),
			)
			.into()),
		}
	}

	pub async fn durable_extend(&self, records: &DurableRecords, by: Duration) -> Result<Vec<String>, ValueError> {
		let request = Request {
			id: generate_request_id(),
			payload: RequestPayload::DurableSubscriptionExtend(DurableSubscriptionExtendRequest {
				consumer_id: records.durable_consumer_id.clone(),
				tokens: records.tokens(),
				by: by.to_string(),
			}),
		};

		let response = self.send_request_json(request).await?;
		match response.payload {
			ResponsePayload::DurableSubscriptionExtended(extended) => Ok(extended.stale),
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => Err(ClientError::UnexpectedResponse(
				"unexpected response type for durable extend".to_string(),
			)
			.into()),
		}
	}

	pub async fn durable_cancel(&self, durable_consumer_ids: &[&str]) -> Result<(), ValueError> {
		{
			let mut consumers = self.shared.durable_consumers.lock().await;
			for durable_consumer_id in durable_consumer_ids {
				consumers.remove(*durable_consumer_id);
			}
		}

		let request = Request {
			id: generate_request_id(),
			payload: RequestPayload::DurableSubscriptionCancel(DurableSubscriptionCancelRequest {
				consumer_ids: durable_consumer_ids.iter().map(|id| id.to_string()).collect(),
			}),
		};

		let response = self.send_request_json(request).await?;
		match response.payload {
			ResponsePayload::DurableSubscriptionCancelled(_) => Ok(()),
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => Err(ClientError::UnexpectedResponse(
				"unexpected response type for durable cancel".to_string(),
			)
			.into()),
		}
	}
}
