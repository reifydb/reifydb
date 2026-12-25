// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock, atomic::Ordering};

use reifydb_value::error::ValueError;
use tokio::sync::mpsc;

use crate::{
	ChangePayload, EphemeralSubscriptionSubscribeRequest, EphemeralSubscriptionUnsubscribeRequest, Request,
	RequestPayload, ResponsePayload,
	ephemeral_subscription::EphemeralSubscribeItem,
	error::ClientError,
	utils::generate_request_id,
	ws::client::{SubEntry, WsClient, WsEphemeralSubscription, wire::ephemeral_subscriptions_to_wire},
};

impl WsClient {
	pub async fn ephemeral_subscribe(
		&self,
		items: &[EphemeralSubscribeItem<'_>],
	) -> Result<Vec<WsEphemeralSubscription>, ValueError> {
		let call_id = self.call_id_counter.fetch_add(1, Ordering::Relaxed);
		let req_id = generate_request_id();
		let mut cids = Vec::with_capacity(items.len());
		let mut handles = Vec::with_capacity(items.len());
		{
			let mut active = self.shared.active_subs.lock().await;
			for item in items {
				let cid = self.sub_id_counter.fetch_add(1, Ordering::Relaxed);
				let (sender, receiver) = mpsc::channel::<ChangePayload>(100);
				let close_reason = Arc::new(OnceLock::new());
				active.insert(
					cid,
					SubEntry {
						rql: item.rql.to_string(),
						config: item.config.clone(),
						sender,
						close_reason: close_reason.clone(),
						server_id: None,
						call_id,
					},
				);
				cids.push(cid);
				handles.push((receiver, close_reason));
			}
		}
		self.shared.pending_sub_acks.lock().await.insert(req_id.clone(), cids.clone());

		let request = Request {
			id: req_id.clone(),
			payload: RequestPayload::EphemeralSubscriptionSubscribe(
				EphemeralSubscriptionSubscribeRequest {
					ephemeral_subscriptions: ephemeral_subscriptions_to_wire(items),
					format: self.wire_format(),
				},
			),
		};

		let response = match self.send_request_json(request).await {
			Ok(r) => r,
			Err(e) => {
				self.unregister(&cids, &req_id).await;
				return Err(e);
			}
		};

		match response.payload {
			ResponsePayload::EphemeralSubscriptionSubscribed(ack)
				if ack.ephemeral_subscriptions.len() == items.len() =>
			{
				Ok(cids.into_iter()
					.zip(handles)
					.map(|(cid, (change_rx, close_reason))| WsEphemeralSubscription {
						ephemeral_subscription_id: cid.to_string(),
						change_rx,
						close_reason,
					})
					.collect())
			}
			ResponsePayload::EphemeralSubscriptionSubscribed(ack) => {
				self.unregister(&cids, &req_id).await;
				Err(ClientError::UnexpectedResponse(format!(
					"Subscribed acknowledged {} of {} subscriptions",
					ack.ephemeral_subscriptions.len(),
					items.len()
				))
				.into())
			}
			ResponsePayload::Err(err) => {
				self.unregister(&cids, &req_id).await;
				Err(ValueError(Box::new(err.diagnostic.value)))
			}
			_ => {
				self.unregister(&cids, &req_id).await;
				Err(ClientError::UnexpectedResponse(
					"Unexpected response type for Subscribe".to_string(),
				)
				.into())
			}
		}
	}

	async fn unregister(&self, cids: &[u64], req_id: &str) {
		self.shared.pending_sub_acks.lock().await.remove(req_id);
		let removed: Vec<SubEntry> = {
			let mut active = self.shared.active_subs.lock().await;
			cids.iter().filter_map(|cid| active.remove(cid)).collect()
		};
		let mut server_to_client = self.shared.server_to_client_sub.lock().await;
		for server_id in removed.iter().filter_map(|entry| entry.server_id.as_ref()) {
			server_to_client.remove(server_id);
		}
	}

	pub async fn ephemeral_unsubscribe(&self, ephemeral_subscription_ids: &[&str]) -> Result<(), ValueError> {
		let mut targets = Vec::with_capacity(ephemeral_subscription_ids.len());
		for ephemeral_subscription_id in ephemeral_subscription_ids {
			let server_id = self.take_sub_server_id(ephemeral_subscription_id).await;
			targets.push(server_id.unwrap_or_else(|| ephemeral_subscription_id.to_string()));
		}

		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::EphemeralSubscriptionUnsubscribe(
				EphemeralSubscriptionUnsubscribeRequest {
					ephemeral_subscription_ids: targets,
				},
			),
		};

		let response = self.send_request_json(request).await?;
		match response.payload {
			ResponsePayload::EphemeralSubscriptionUnsubscribed(_) => Ok(()),
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => Err(ClientError::UnexpectedResponse(
				"unexpected response type for unsubscribe".to_string(),
			)
			.into()),
		}
	}

	async fn take_sub_server_id(&self, ephemeral_subscription_id: &str) -> Option<String> {
		let client_id = ephemeral_subscription_id.parse::<u64>().ok()?;
		let entry = self.shared.active_subs.lock().await.remove(&client_id)?;
		if let Some(server_id) = &entry.server_id {
			self.shared.server_to_client_sub.lock().await.remove(server_id);
		}
		entry.server_id
	}
}
