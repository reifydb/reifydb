// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use futures_util::{SinkExt, StreamExt};
use serde_json::to_string;
use tokio::{
	pin, select,
	sync::{Mutex, mpsc, oneshot},
	time::{sleep, timeout},
};
use tokio_tungstenite::{connect_async_with_config, tungstenite::Message};

use crate::{
	AuthRequest, EphemeralSubscriptionSubscribeRequest, ReconnectOptions, Request, RequestPayload, ResponsePayload,
	WireEphemeralSubscribeItem, ephemeral_subscription_options_to_wire,
	reconnect::{backoff_millis, millis_to_std},
	utils::generate_request_id,
	ws::client::{ClientResponse, Flow, Shared, WsClient, WsRead, WsWrite},
};

impl WsClient {
	#[allow(clippy::too_many_arguments)]
	pub(crate) async fn reconnect(
		url: &str,
		options: &ReconnectOptions,
		shared: &Shared,
		token: &Arc<Mutex<Option<String>>>,
		request_rx: &mut mpsc::Receiver<(Request, oneshot::Sender<ClientResponse>)>,
		shutdown_rx: &mut mpsc::Receiver<()>,
		attempt: &mut u32,
	) -> Option<(WsWrite, WsRead)> {
		while *attempt < options.reconnect_attempts_max.attempts() {
			*attempt += 1;
			let backoff_ms = backoff_millis(options.reconnect_delay_ms, *attempt);
			if !Self::wait_backoff(backoff_ms, request_rx, shutdown_rx).await {
				return None;
			}

			let opened = timeout(
				millis_to_std(options.connect_timeout_ms),
				Self::open_socket(url, shared, token),
			)
			.await;
			if let Ok(Some(pair)) = opened {
				return Some(pair);
			}
		}
		None
	}

	async fn open_socket(
		url: &str,
		shared: &Shared,
		token: &Arc<Mutex<Option<String>>>,
	) -> Option<(WsWrite, WsRead)> {
		let (stream, _) = connect_async_with_config(url, None, true).await.ok()?;
		let (mut write, mut read) = stream.split();

		let token_value = token.lock().await.clone();
		if let Some(t) = token_value
			&& !Self::reauth(&mut write, &mut read, shared, &t).await
		{
			return None;
		}

		Self::ephemeral_resubscribe_all(&mut write, shared).await;
		Some((write, read))
	}

	async fn wait_backoff(
		backoff_ms: u64,
		request_rx: &mut mpsc::Receiver<(Request, oneshot::Sender<ClientResponse>)>,
		shutdown_rx: &mut mpsc::Receiver<()>,
	) -> bool {
		let deadline = sleep(millis_to_std(backoff_ms));
		pin!(deadline);
		loop {
			select! {
				_ = &mut deadline => return true,
				_ = shutdown_rx.recv() => return false,
				msg = request_rx.recv() => {
					match msg {
						Some((_, response_tx)) => drop(response_tx),
						None => return false,
					}
				}
			}
		}
	}

	async fn reauth(write: &mut WsWrite, read: &mut WsRead, shared: &Shared, token: &str) -> bool {
		let id = generate_request_id();
		let (tx, rx) = oneshot::channel();
		shared.pending.lock().await.insert(id.clone(), tx);
		let request = Request {
			id,
			payload: RequestPayload::Auth(AuthRequest {
				token: Some(token.to_string()),
				method: None,
				credentials: None,
			}),
		};
		let json = match to_string(&request) {
			Ok(j) => j,
			Err(_) => return false,
		};
		if write.send(Message::Text(json.into())).await.is_err() {
			return false;
		}

		pin!(rx);
		loop {
			select! {
				msg = read.next() => {
					match msg {
						Some(m) => {
							if let Flow::Closed =
								Self::dispatch_message(m, write, shared).await
							{
								return false;
							}
						}
						None => return false,
					}
				}
				res = &mut rx => {
					return matches!(res, Ok(ClientResponse::Json(resp)) if matches!(resp.payload, ResponsePayload::Auth(_)));
				}
			}
		}
	}

	async fn ephemeral_resubscribe_all(write: &mut WsWrite, shared: &Shared) {
		shared.server_to_client_sub.lock().await.clear();
		shared.resubscribing.lock().await.clear();

		let mut calls: BTreeMap<u64, Vec<(u64, WireEphemeralSubscribeItem)>> = BTreeMap::new();
		{
			let mut guard = shared.active_subs.lock().await;
			for (cid, entry) in guard.iter_mut() {
				entry.server_id = None;
				calls.entry(entry.call_id).or_default().push((
					*cid,
					WireEphemeralSubscribeItem {
						rql: entry.rql.clone(),
						options: ephemeral_subscription_options_to_wire(&entry.config),
					},
				));
			}
		}
		for (_, mut items) in calls {
			items.sort_by_key(|(cid, _)| *cid);
			let (cids, ephemeral_subscriptions): (Vec<u64>, Vec<WireEphemeralSubscribeItem>) =
				items.into_iter().unzip();
			let req_id = generate_request_id();
			shared.pending_sub_acks.lock().await.insert(req_id.clone(), cids);
			shared.resubscribing.lock().await.insert(req_id.clone());
			let request = Request {
				id: req_id,
				payload: RequestPayload::EphemeralSubscriptionSubscribe(
					EphemeralSubscriptionSubscribeRequest {
						ephemeral_subscriptions,
						format: Some(shared.format),
					},
				),
			};
			if let Ok(json) = to_string(&request) {
				let _ = write.send(Message::Text(json.into())).await;
			}
		}
	}
}
