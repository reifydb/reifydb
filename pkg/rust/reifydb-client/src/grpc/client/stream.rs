// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::wire::RawChangePayload;
use reifydb_value::error::ValueError;
use tokio::{
	task::JoinHandle,
	time::{sleep, timeout},
};
use tonic::{Request, codec::Streaming, transport::Channel};

use crate::{
	ReconnectOptions,
	error::ClientError,
	grpc::{
		client::{
			Route, Routes, attach_token, consume_ephemeral_subscribed,
			proto::{decode_close_reason, status_to_error},
		},
		generated::{
			ChangeEvent, EphemeralSubscribeItem as ProtoEphemeralSubscribeItem,
			EphemeralSubscriptionClosedEvent, EphemeralSubscriptionEvent,
			EphemeralSubscriptionSubscribeRequest as ProtoEphemeralSubscriptionSubscribeRequest,
			ephemeral_subscription_event, reify_db_client::ReifyDbClient,
		},
	},
	reconnect::{backoff_millis, fire, millis_to_std},
};

pub(crate) struct StreamTask(pub(crate) JoinHandle<()>);

impl Drop for StreamTask {
	fn drop(&mut self) {
		self.0.abort();
	}
}

pub(crate) struct StreamReader {
	pub(crate) items: Vec<ProtoEphemeralSubscribeItem>,
	pub(crate) server_ids: Vec<String>,
	pub(crate) routes: Routes,
	pub(crate) client: ReifyDbClient<Channel>,
	pub(crate) token: Option<String>,
	pub(crate) reconnect: ReconnectOptions,
}

impl StreamReader {
	pub(crate) async fn run(mut self, mut stream: Streaming<EphemeralSubscriptionEvent>) {
		loop {
			let ended = loop {
				match stream.message().await {
					Ok(Some(message)) => match message.event {
						Some(ephemeral_subscription_event::Event::Change(change)) => {
							route_change_event(change, &mut *self.routes.lock().await)
						}
						Some(ephemeral_subscription_event::Event::EphemeralSubscriptionClosed(closed)) => {
							close_route(closed, &mut *self.routes.lock().await)
						}
						Some(ephemeral_subscription_event::Event::EphemeralSubscribed(_)) | None => {}
					},
					Ok(None) => break None,
					Err(status) => break Some(status_to_error(status)),
				}
			};
			if self.live().await.is_empty() {
				return;
			}
			fire(&self.reconnect.on_disconnect);
			match self.reopen().await {
				Some(reopened) => {
					stream = reopened;
					fire(&self.reconnect.on_reconnect);
				}
				None => {
					let error = if self.reconnect.reconnect_attempts_max.attempts() > 0 {
						Some(ValueError::from(ClientError::ConnectionLost))
					} else {
						ended
					};
					self.end(error).await;
					return;
				}
			}
		}
	}

	async fn live(&self) -> Vec<usize> {
		let routes = self.routes.lock().await;
		(0..self.server_ids.len())
			.filter(|k| routes.get(&self.server_ids[*k]).is_some_and(|route| !route.sender.is_closed()))
			.collect()
	}

	async fn reopen(&mut self) -> Option<Streaming<EphemeralSubscriptionEvent>> {
		let mut attempt = 0u32;
		while attempt < self.reconnect.reconnect_attempts_max.attempts() {
			attempt += 1;
			sleep(millis_to_std(backoff_millis(self.reconnect.reconnect_delay_ms, attempt))).await;
			let live = self.live().await;
			if live.is_empty() {
				return None;
			}
			let opened = timeout(millis_to_std(self.reconnect.connect_timeout_ms), self.open(&live)).await;
			if let Ok(Some((stream, server_ids))) = opened {
				let mut routes = self.routes.lock().await;
				for (k, server_id) in live.into_iter().zip(server_ids) {
					if let Some(route) = routes.remove(&self.server_ids[k]) {
						routes.insert(server_id.clone(), route);
					}
					self.server_ids[k] = server_id;
				}
				return Some(stream);
			}
		}
		None
	}

	async fn open(&self, live: &[usize]) -> Option<(Streaming<EphemeralSubscriptionEvent>, Vec<String>)> {
		let mut client = self.client.clone();
		let mut req = Request::new(ProtoEphemeralSubscriptionSubscribeRequest {
			ephemeral_subscriptions: live.iter().map(|k| self.items[*k].clone()).collect(),
		});
		attach_token(&mut req, &self.token);
		let mut stream = client.ephemeral_subscription_subscribe(req).await.ok()?.into_inner();
		let server_ids = consume_ephemeral_subscribed(&mut stream, live.len()).await.ok()?;
		Some((stream, server_ids))
	}

	async fn end(&self, error: Option<ValueError>) {
		let error = error.unwrap_or_else(|| ClientError::ConnectionLost.into());
		let mut routes = self.routes.lock().await;
		for server_id in &self.server_ids {
			if let Some(route) = routes.remove(server_id) {
				let _ = route.sender.send(Err(ValueError(error.0.clone())));
			}
		}
	}
}

pub(crate) fn close_route(closed: EphemeralSubscriptionClosedEvent, routes: &mut HashMap<String, Route>) {
	let Some(route) = routes.remove(&closed.ephemeral_subscription_id) else {
		return;
	};
	if let Some(reason) = closed.reason {
		let _ = route.sender.send(Err(ValueError(Box::new(decode_close_reason(&reason)))));
	}
}

pub(crate) fn route_change_event(change: ChangeEvent, routes: &mut HashMap<String, Route>) {
	for entry in change.entries {
		let payload = if entry.rbcf.is_empty() {
			RawChangePayload::Empty
		} else {
			RawChangePayload::Rbcf(entry.rbcf)
		};
		let delivered = routes
			.get(&entry.ephemeral_subscription_id)
			.map(|route| route.sender.send(Ok(payload)).is_ok());
		if delivered == Some(false) {
			routes.remove(&entry.ephemeral_subscription_id);
		}
	}
}
