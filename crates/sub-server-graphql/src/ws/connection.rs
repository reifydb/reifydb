// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, VecDeque},
	panic::resume_unwind,
	sync::Arc,
	time::Duration as StdDuration,
};

use futures_util::{Sink, SinkExt, Stream, StreamExt};
use reifydb_rql_graphql::{
	compiler::compiler::plan::SubscriptionPlan,
	schema::{Schema, address::Address},
};
use reifydb_sub_server::interceptor::RequestMetadata;
use reifydb_value::value::{identity::IdentityId, uuid::Uuid7};
use tokio::{
	io::{AsyncRead, AsyncWrite},
	pin, select, spawn,
	sync::{mpsc, watch},
	task::{JoinHandle, spawn_blocking},
	time::{Instant, interval_at, sleep, timeout},
};
use tokio_tungstenite::{
	WebSocketStream,
	tungstenite::{Error, Message},
};
use tracing::debug;

use crate::{
	handler::run_query,
	request::GraphqlRequest,
	response::{GraphqlResponse, Outcome},
	routes::BODY_BYTES_MAX,
	state::GraphqlServerState,
	ws::{
		close::CloseReason,
		login::Login,
		message::{ClientMessage, Outgoing, ServerMessage},
		queue::ChangeQueue,
		subscription::{LiveSubscription, plan_subscription},
	},
};

const INIT_WAIT: StdDuration = StdDuration::from_secs(3);
const CLOSE_WAIT: StdDuration = StdDuration::from_secs(1);
const OUT_MESSAGES_MAX: usize = 16;

pub struct Connection {
	state: GraphqlServerState,
	address: Address,
	metadata: RequestMetadata,
	login: Option<Login>,
	running: HashMap<String, JoinHandle<()>>,
	out: mpsc::Sender<Outgoing>,
	shutdown: watch::Receiver<bool>,
}

impl Connection {
	pub async fn serve<S>(
		stream: WebSocketStream<S>,
		state: GraphqlServerState,
		address: Address,
		metadata: RequestMetadata,
		shutdown: watch::Receiver<bool>,
	) where
		S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
	{
		let (out, waiting) = mpsc::channel(OUT_MESSAGES_MAX);
		let mut connection = Self {
			state,
			address,
			metadata,
			login: None,
			running: HashMap::new(),
			out,
			shutdown,
		};
		let (mut sender, mut receiver) = stream.split();
		let talked = connection.talk(&mut sender, &mut receiver, waiting).await;
		connection.end_all();
		if let Err(Some(reason)) = talked {
			debug!("closing a graphql websocket: {reason:?}");
			let close = async {
				if sender.send(Message::Close(Some(reason.frame()))).await.is_ok() {
					while let Some(Ok(_)) = receiver.next().await {}
				}
			};
			let _ = timeout(CLOSE_WAIT, close).await;
		} else {
			let _ = timeout(CLOSE_WAIT, sender.flush()).await;
		}
	}

	async fn talk(
		&mut self,
		sender: &mut (impl Sink<Message, Error = Error> + Unpin),
		receiver: &mut (impl Stream<Item = Result<Message, Error>> + Unpin),
		mut waiting: mpsc::Receiver<Outgoing>,
	) -> Result<(), Option<CloseReason>> {
		let mut shutdown = self.shutdown.clone();
		let period = self.state.state.keepalive_interval().to_std();
		let idle_limit = period + self.state.state.keepalive_timeout().to_std();
		let mut keepalive = interval_at(Instant::now() + period, period);
		let init = sleep(INIT_WAIT);
		let idle = sleep(idle_limit);
		pin!(init, idle);
		let mut next: VecDeque<Outgoing> = VecDeque::new();

		loop {
			if *shutdown.borrow() {
				return Err(Some(CloseReason::GoingAway));
			}
			while let Some(message) = next.pop_front() {
				let message = match message {
					Outgoing::Message(message) => message,
					Outgoing::Close(reason) => return Err(Some(reason)),
				};
				self.write(sender, Message::text(message.to_json())).await?;
				self.forget(&message);
			}
			let received = select! {
				_ = shutdown.changed() => return Err(Some(CloseReason::GoingAway)),
				_ = &mut init, if self.login.is_none() => return Err(Some(CloseReason::InitTimeout)),
				_ = &mut idle => return Err(None),
				Some(message) = waiting.recv() => {
					next.push_back(message);
					continue;
				}
				_ = keepalive.tick() => {
					if !self.is_login_valid() {
						return Err(Some(CloseReason::Forbidden));
					}
					self.write(sender, Message::Ping(Default::default())).await?;
					continue;
				}
				received = receiver.next() => received,
			};
			idle.as_mut().reset(Instant::now() + idle_limit);
			let text = match received {
				Some(Ok(Message::Text(text))) => text,
				Some(Ok(Message::Binary(_))) => {
					let reason = "a message must be a text".to_string();
					return Err(Some(CloseReason::NotUnderstood(reason)));
				}
				Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
				Some(Err(Error::Capacity(_))) => {
					let reason = format!("a message is at most {BODY_BYTES_MAX} bytes long");
					return Err(Some(CloseReason::NotUnderstood(reason)));
				}
				Some(Ok(Message::Close(_)) | Err(_)) | None => return Err(None),
			};
			if !self.is_login_valid() {
				return Err(Some(CloseReason::Forbidden));
			}
			let message = match ClientMessage::parse(&text) {
				Ok(message) => message,
				Err(reason) => return Err(Some(reason)),
			};
			let completed = match &message {
				ClientMessage::Complete {
					id,
				} => Some(id.clone()),
				_ => None,
			};
			let handled = {
				let handling = self.handle(message);
				pin!(handling);
				loop {
					select! {
						handled = &mut handling => break handled,
						Some(message) = waiting.recv() => next.push_back(message),
					}
				}
			};
			while let Ok(message) = waiting.try_recv() {
				next.push_back(message);
			}
			next.retain(|message| completed.is_none() || message.id() != completed.as_deref());
			if let Err(reason) = handled {
				return Err(Some(reason));
			}
		}
	}

	async fn write(
		&self,
		sender: &mut (impl Sink<Message, Error = Error> + Unpin),
		message: Message,
	) -> Result<(), Option<CloseReason>> {
		let mut shutdown = self.shutdown.clone();
		let limit = self.state.limits.queue.wait_max.to_std();
		select! {
			_ = shutdown.wait_for(|stopped| *stopped) => Err(Some(CloseReason::GoingAway)),
			sent = timeout(limit, sender.send(message)) => match sent {
				Ok(Ok(())) => Ok(()),
				Ok(Err(_)) => Err(None),
				Err(_) => Err(Some(CloseReason::TooSlow)),
			},
		}
	}

	fn forget(&mut self, message: &ServerMessage) {
		if let ServerMessage::Error {
			id,
			..
		}
		| ServerMessage::Complete {
			id,
		} = message
		{
			self.running.remove(id);
		}
	}

	fn is_login_valid(&self) -> bool {
		self.login.as_ref().is_none_or(|login| login.is_valid(self.state.state.auth_service()))
	}

	async fn handle(&mut self, message: ClientMessage) -> Result<(), CloseReason> {
		match message {
			ClientMessage::Init {
				token,
			} => {
				if self.login.is_some() {
					return Err(CloseReason::SecondInit);
				}
				self.login = Some(Login::new(self.state.state.auth_service(), token)?);
				let _ = self.out.send(ServerMessage::Ack.into()).await;
			}
			ClientMessage::Ping {
				payload,
			} => {
				let _ =
					self.out.send(ServerMessage::Pong {
						payload,
					}
					.into())
						.await;
			}
			ClientMessage::Pong => {}
			ClientMessage::Subscribe {
				id,
				request,
			} => {
				let login = self.login.as_ref().ok_or(CloseReason::NotAcknowledged)?;
				if self.running.contains_key(&id) {
					return Err(CloseReason::IdInUse(id));
				}
				let operations_max = self.state.limits.operations_max;
				if self.running.len() >= operations_max {
					let refused = ServerMessage::Error {
						id,
						errors: GraphqlResponse::too_many_operations(operations_max).errors,
					};
					let _ = self.out.send(refused.into()).await;
					return Ok(());
				}
				let operation = Operation {
					id: id.clone(),
					identity: login.identity,
					state: self.state.clone(),
					address: self.address.clone(),
					metadata: self.metadata.clone(),
					out: self.out.clone(),
					shutdown: self.shutdown.clone(),
				};
				self.running.insert(id, spawn(operation.run(request)));
			}
			ClientMessage::Complete {
				id,
			} => {
				if let Some(running) = self.running.remove(&id) {
					running.abort();
					let _ = running.await;
				}
			}
		}
		Ok(())
	}

	fn end_all(&mut self) {
		for (_, running) in self.running.drain() {
			running.abort();
		}
	}
}

struct Operation {
	id: String,
	identity: IdentityId,
	state: GraphqlServerState,
	address: Address,
	metadata: RequestMetadata,
	out: mpsc::Sender<Outgoing>,
	shutdown: watch::Receiver<bool>,
}

impl Operation {
	async fn run(self, request: GraphqlRequest) {
		let (state, identity, address) = (self.state.clone(), self.identity, self.address.clone());
		let plan = spawn_blocking(move || (plan_subscription(&state, identity, &address, &request), request))
			.await;
		let (planned, request) = match plan {
			Ok(plan) => plan,
			Err(error) if error.is_cancelled() => return,
			Err(error) => resume_unwind(error.into_panic()),
		};
		let response = match planned {
			Ok(Some((schema, plan))) => return self.follow(schema, plan).await,
			Ok(None) => run_query(&self.state, identity, self.address, request, self.metadata).await,
			Err(refused) => refused,
		};
		let id = self.id;
		if response.outcome == Outcome::NotFound {
			let text = response.errors.into_iter().map(|error| error.message).collect();
			let _ = self.out.send(Outgoing::Close(CloseReason::NotFound(text))).await;
			return;
		}
		if response.data.is_none() {
			let refused = ServerMessage::Error {
				id,
				errors: response.errors,
			};
			let _ = self.out.send(refused.into()).await;
			return;
		}
		let next = ServerMessage::Next {
			id: id.clone(),
			response,
		};
		if self.out.send(next.into()).await.is_ok() {
			let _ =
				self.out.send(ServerMessage::Complete {
					id,
				}
				.into())
					.await;
		}
	}

	async fn follow(self, schema: Arc<Schema>, plan: SubscriptionPlan) {
		let app = &self.state.state;
		let subscription = LiveSubscription {
			id: self.id,
			connection: Uuid7::generate(app.clock(), app.rng()),
			identity: self.identity,
			address: self.address,
			schema,
			plan,
			queue: ChangeQueue::new(self.state.limits.queue, app.clock().clone()),
		};
		subscription.run(self.state, self.metadata, self.out, self.shutdown).await;
	}
}
