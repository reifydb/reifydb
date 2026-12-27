// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::sources::WithSources,
};
use serde_json::{from_str, to_string};
use tokio::{
	select,
	sync::{Mutex, mpsc, oneshot},
};
use tokio_tungstenite::tungstenite::{Error as TungsteniteError, Message};

use crate::{
	ChangePayload, ErrResponse, ReconnectOptions, Request, Response, ResponseMeta, ResponsePayload, ServerPush,
	durable_subscription::DurableRecords,
	error::ClientError,
	reconnect::fire,
	ws::client::{
		ClientResponse, Flow, PumpOutcome, Shared, WsClient, WsRead, WsWrite,
		wire::{
			change_entries_from_json, durable_records_from_json, durable_records_from_rbcf,
			parse_rbcf_change_envelope, query_response_from_rbcf, request_id_of,
		},
	},
};

impl WsClient {
	#[allow(clippy::too_many_arguments)]
	pub(crate) async fn run_connection(
		url: String,
		options: ReconnectOptions,
		mut write: WsWrite,
		mut read: WsRead,
		mut request_rx: mpsc::Receiver<(Request, oneshot::Sender<ClientResponse>)>,
		mut shutdown_rx: mpsc::Receiver<()>,
		shared: Shared,
		token: Arc<Mutex<Option<String>>>,
	) {
		let mut attempt = 0u32;
		loop {
			match Self::pump(&mut write, &mut read, &mut request_rx, &mut shutdown_rx, &shared, &options)
				.await
			{
				PumpOutcome::Shutdown => {
					let _ = write.send(Message::Close(None)).await;
					break;
				}
				PumpOutcome::Lost {
					received,
				} => {
					if received {
						attempt = 0;
					}
					Self::reject_pending(&shared).await;
					Self::end_durable_consumers(&shared).await;
					fire(&options.on_disconnect);
					match Self::reconnect(
						&url,
						&options,
						&shared,
						&token,
						&mut request_rx,
						&mut shutdown_rx,
						&mut attempt,
					)
					.await
					{
						Some((new_write, new_read)) => {
							write = new_write;
							read = new_read;
							if shared.resubscribing.lock().await.is_empty() {
								fire(&options.on_reconnect);
							}
						}
						None => {
							Self::end_ephemeral_subscriptions(&shared).await;
							break;
						}
					}
				}
			}
		}

		Self::reject_pending(&shared).await;
		shared.active_subs.lock().await.clear();
		shared.pending_durable_consumes.lock().await.clear();
		shared.durable_consumers.lock().await.clear();
	}

	async fn pump(
		write: &mut WsWrite,
		read: &mut WsRead,
		request_rx: &mut mpsc::Receiver<(Request, oneshot::Sender<ClientResponse>)>,
		shutdown_rx: &mut mpsc::Receiver<()>,
		shared: &Shared,
		options: &ReconnectOptions,
	) -> PumpOutcome {
		let mut received = false;
		let mut resubscribing = !shared.resubscribing.lock().await.is_empty();
		loop {
			select! {
				msg = read.next() => {
					match msg {
						Some(m) => {
							match Self::dispatch_message(m, write, shared).await {
								Flow::Closed => return PumpOutcome::Lost { received },
								Flow::Continue => received = true,
							}
							if resubscribing && shared.resubscribing.lock().await.is_empty() {
								resubscribing = false;
								fire(&options.on_reconnect);
							}
						}
						None => return PumpOutcome::Lost { received },
					}
				}
				Some((request, response_tx)) = request_rx.recv() => {
					let id = request.id.clone();
					shared.pending.lock().await.insert(id, response_tx);
					if let Ok(json) = to_string(&request)
						&& write.send(Message::Text(json.into())).await.is_err() {
							return PumpOutcome::Lost { received };
						}
				}
				_ = shutdown_rx.recv() => {
					return PumpOutcome::Shutdown;
				}
			}
		}
	}

	pub(crate) async fn dispatch_message(
		msg: Result<Message, TungsteniteError>,
		write: &mut WsWrite,
		shared: &Shared,
	) -> Flow {
		match msg {
			Ok(Message::Text(text)) => {
				match from_str::<Response>(&text) {
					Ok(response) => Self::handle_response(response, shared).await,
					Err(unreadable) => {
						if let Ok(push) = from_str::<ServerPush>(&text) {
							Self::handle_push(push, shared).await;
						} else if let Some(id) = request_id_of(&text) {
							Self::fail_pending(
								shared,
								id,
								format!(
									"server sent a text reply the client cannot read: {unreadable}"
								),
							)
							.await;
						}
					}
				}
				Flow::Continue
			}
			Ok(Message::Binary(data)) => {
				Self::handle_binary(&data, shared).await;
				Flow::Continue
			}
			Ok(Message::Ping(data)) => {
				let _ = write.send(Message::Pong(data)).await;
				Flow::Continue
			}
			Ok(Message::Close(_)) => Flow::Closed,
			Err(_) => Flow::Closed,
			_ => Flow::Continue,
		}
	}

	async fn fail_pending(shared: &Shared, id: String, reason: String) {
		shared.resubscribing.lock().await.remove(&id);
		let Some(tx) = shared.pending.lock().await.remove(&id) else {
			return;
		};
		let error: ValueError = ClientError::Decode(reason).into();
		let _ = tx.send(ClientResponse::Json(Box::new(Response {
			id,
			payload: ResponsePayload::Err(ErrResponse {
				diagnostic: WithSources {
					value: *error.0,
				},
			}),
		})));
	}

	async fn handle_response(response: Response, shared: &Shared) {
		match &response.payload {
			ResponsePayload::EphemeralSubscriptionSubscribed(ack) => {
				if let Some(cids) = shared.pending_sub_acks.lock().await.remove(&response.id) {
					let mut server_to_client = shared.server_to_client_sub.lock().await;
					let mut active = shared.active_subs.lock().await;
					for info in &ack.ephemeral_subscriptions {
						let Some(cid) = cids.get(info.index) else {
							continue;
						};
						server_to_client.insert(info.ephemeral_subscription_id.clone(), *cid);
						if let Some(entry) = active.get_mut(cid) {
							entry.server_id = Some(info.ephemeral_subscription_id.clone());
						}
					}
				}
			}
			ResponsePayload::DurableSubscriptionConsuming(consuming) => {
				if let Some(entry) = shared.pending_durable_consumes.lock().await.remove(&response.id) {
					shared.durable_consumers
						.lock()
						.await
						.insert(consuming.consumer_id.clone(), entry);
				}
			}
			ResponsePayload::Err(_) => {
				shared.pending_sub_acks.lock().await.remove(&response.id);
				shared.pending_durable_consumes.lock().await.remove(&response.id);
			}
			_ => {}
		}
		shared.resubscribing.lock().await.remove(&response.id);
		if let Some(tx) = shared.pending.lock().await.remove(&response.id) {
			let _ = tx.send(ClientResponse::Json(Box::new(response)));
		}
	}

	async fn handle_push(push: ServerPush, shared: &Shared) {
		match push {
			ServerPush::EphemeralSubscriptionChange(wire) => {
				for payload in change_entries_from_json(wire) {
					let server_id = payload.ephemeral_subscription_id.clone();
					Self::route_change(shared, &server_id, payload).await;
				}
			}
			ServerPush::EphemeralSubscriptionClosed(closed) => {
				Self::close_ephemeral_subscription(
					shared,
					&closed.ephemeral_subscription_id,
					closed.reason.map(|carried| carried.value),
				)
				.await
			}
			ServerPush::DurableSubscriptionRecords(wire) => {
				Self::route_durable_records(shared, durable_records_from_json(wire)).await
			}
			ServerPush::DurableSubscriptionClosed(closed) => {
				Self::close_durable_consumer(
					shared,
					&closed.consumer_id,
					closed.reason.map(|carried| carried.value),
				)
				.await
			}
		}
	}

	async fn handle_binary(data: &[u8], shared: &Shared) {
		if data.is_empty() {
			return;
		}
		if data[0] == 0x01 {
			if let Some(payloads) = parse_rbcf_change_envelope(data) {
				for payload in payloads {
					let server_id = payload.ephemeral_subscription_id.clone();
					Self::route_change(shared, &server_id, payload).await;
				}
			}
			return;
		}
		if data.len() < 5 {
			return;
		}
		let id_len = u32::from_le_bytes([data[1], data[2], data[3], data[4]]) as usize;
		let meta_len_pos = 5 + id_len;
		if data.len() < meta_len_pos + 4 {
			return;
		}
		let id = String::from_utf8_lossy(&data[5..meta_len_pos]).to_string();
		let meta_len = u32::from_le_bytes([
			data[meta_len_pos],
			data[meta_len_pos + 1],
			data[meta_len_pos + 2],
			data[meta_len_pos + 3],
		]) as usize;
		let meta_start = meta_len_pos + 4;
		if data.len() < meta_start + meta_len {
			Self::fail_pending(shared, id, "binary reply truncated inside its meta section".to_string())
				.await;
			return;
		}
		let meta = if meta_len > 0 {
			match from_str::<ResponseMeta>(&String::from_utf8_lossy(
				&data[meta_start..meta_start + meta_len],
			)) {
				Ok(meta) => Some(meta),
				Err(e) => {
					Self::fail_pending(
						shared,
						id,
						format!("failed to parse the reply meta: {}", e),
					)
					.await;
					return;
				}
			}
		} else {
			None
		};
		let rbcf_data = &data[meta_start + meta_len..];
		if data[0] == 0x00
			&& let Some(tx) = shared.pending.lock().await.remove(&id)
		{
			let _ = tx.send(query_response_from_rbcf(id, rbcf_data, meta));
		} else if data[0] == 0x02 {
			Self::route_durable_records(shared, durable_records_from_rbcf(id, rbcf_data)).await;
		}
	}

	async fn route_change(shared: &Shared, server_id: &str, mut payload: ChangePayload) {
		let Some(cid) = shared.server_to_client_sub.lock().await.get(server_id).copied() else {
			return;
		};
		payload.ephemeral_subscription_id = cid.to_string();
		let sender = shared.active_subs.lock().await.get(&cid).map(|entry| entry.sender.clone());
		if let Some(sender) = sender {
			let _ = sender.send(payload).await;
		}
	}

	async fn close_ephemeral_subscription(shared: &Shared, server_id: &str, reason: Option<Diagnostic>) {
		let Some(cid) = shared.server_to_client_sub.lock().await.remove(server_id) else {
			return;
		};
		let Some(entry) = shared.active_subs.lock().await.remove(&cid) else {
			return;
		};
		if let Some(reason) = reason {
			let _ = entry.close_reason.set(reason);
		}
	}

	async fn route_durable_records(shared: &Shared, records: DurableRecords) {
		let sender = shared
			.durable_consumers
			.lock()
			.await
			.get(&records.durable_consumer_id)
			.map(|entry| entry.sender.clone());
		if let Some(sender) = sender {
			let _ = sender.send(records).await;
		}
	}

	async fn close_durable_consumer(shared: &Shared, consumer_id: &str, reason: Option<Diagnostic>) {
		let Some(entry) = shared.durable_consumers.lock().await.remove(consumer_id) else {
			return;
		};
		if let Some(reason) = reason {
			let _ = entry.close_reason.set(reason);
		}
	}

	async fn end_ephemeral_subscriptions(shared: &Shared) {
		for (_, entry) in shared.active_subs.lock().await.drain() {
			let lost: ValueError = ClientError::ConnectionLost.into();
			let _ = entry.close_reason.set(*lost.0);
		}
	}

	async fn end_durable_consumers(shared: &Shared) {
		let pending = shared.pending_durable_consumes.lock().await.drain().collect::<Vec<_>>();
		let consuming = shared.durable_consumers.lock().await.drain().collect::<Vec<_>>();
		for (_, entry) in pending.into_iter().chain(consuming) {
			let lost: ValueError = ClientError::ConnectionLost.into();
			let _ = entry.close_reason.set(*lost.0);
		}
	}

	async fn reject_pending(shared: &Shared) {
		shared.pending.lock().await.clear();
	}
}
