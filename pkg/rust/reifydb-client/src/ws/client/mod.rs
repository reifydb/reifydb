// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
use std::{
	collections::{HashMap, HashSet},
	sync::{Arc, OnceLock, atomic::AtomicU64},
};

use futures_util::{
	StreamExt,
	stream::{SplitSink, SplitStream},
};
use reifydb_codec::result_set::ResultSet;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
};
use tokio::{
	net::TcpStream,
	spawn,
	sync::{Mutex, mpsc, oneshot},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config, tungstenite::Message};

use crate::{
	AdminRequest, AdminResult, AuthRequest, CallRequest, ChangePayload, CommandRequest, CommandResult, LoginResult,
	QueryRequest, QueryResult, QueueClaimRequest, ReconnectOptions, Request, RequestPayload, Response,
	ResponseMeta, ResponsePayload, WireFormat, WsQueueClaimRequest,
	durable_subscription::DurableRecords,
	ephemeral_subscription::EphemeralSubscriptionConfig,
	error::ClientError,
	params_to_wire,
	session::{parse_admin_response, parse_call_response, parse_command_response, parse_query_response},
	utils::generate_request_id,
};

mod client_trait;
mod connection;
mod durable_consume;
mod ephemeral_subscribe;
mod reconnect;
mod wire;

pub(crate) enum ClientResponse {
	Json(Box<Response>),
	ResultSets(Vec<ResultSet>, Option<ResponseMeta>),
}

type WsWrite = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;
type WsRead = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

type PendingRequests = Arc<Mutex<HashMap<String, oneshot::Sender<ClientResponse>>>>;

struct SubEntry {
	rql: String,
	config: EphemeralSubscriptionConfig,
	sender: mpsc::Sender<ChangePayload>,
	close_reason: Arc<OnceLock<Diagnostic>>,
	server_id: Option<String>,
	call_id: u64,
}

struct DurableEntry {
	sender: mpsc::Sender<DurableRecords>,
	close_reason: Arc<OnceLock<Diagnostic>>,
}

#[derive(Clone)]
pub(crate) struct Shared {
	pending: PendingRequests,
	active_subs: Arc<Mutex<HashMap<u64, SubEntry>>>,
	server_to_client_sub: Arc<Mutex<HashMap<String, u64>>>,
	pending_sub_acks: Arc<Mutex<HashMap<String, Vec<u64>>>>,
	resubscribing: Arc<Mutex<HashSet<String>>>,
	durable_consumers: Arc<Mutex<HashMap<String, DurableEntry>>>,
	pending_durable_consumes: Arc<Mutex<HashMap<String, DurableEntry>>>,
	format: WireFormat,
}

#[derive(Clone)]
pub struct WsClientOptions {
	pub format: WireFormat,
	pub reconnect: ReconnectOptions,
}

impl WsClientOptions {
	pub fn new(format: WireFormat) -> Self {
		Self {
			format,
			reconnect: ReconnectOptions::default(),
		}
	}
}

pub(crate) enum Flow {
	Continue,
	Closed,
}

enum PumpOutcome {
	Shutdown,
	Lost {
		received: bool,
	},
}

pub struct WsClient {
	request_tx: mpsc::Sender<(Request, oneshot::Sender<ClientResponse>)>,
	shutdown_tx: mpsc::Sender<()>,
	is_authenticated: bool,
	shared: Shared,
	token: Arc<Mutex<Option<String>>>,
	sub_id_counter: Arc<AtomicU64>,
	call_id_counter: Arc<AtomicU64>,
	format: WireFormat,
}

impl WsClient {
	pub async fn connect(url: &str, format: WireFormat) -> Result<Self, ValueError> {
		Self::connect_with_options(url, WsClientOptions::new(format)).await
	}

	pub async fn connect_with_options(url: &str, options: WsClientOptions) -> Result<Self, ValueError> {
		let url = if !url.starts_with("ws://") && !url.starts_with("wss://") {
			format!("ws://{}", url)
		} else {
			url.to_string()
		};

		let (ws_stream, _) = connect_async_with_config(&url, None, true)
			.await
			.map_err(|e| ClientError::Transport(format!("Failed to connect: {}", e)))?;
		let (write, read) = ws_stream.split();

		let (request_tx, request_rx) = mpsc::channel::<(Request, oneshot::Sender<ClientResponse>)>(32);
		let (shutdown_tx, shutdown_rx) = mpsc::channel::<()>(1);

		let shared = Shared {
			pending: Arc::new(Mutex::new(HashMap::new())),
			active_subs: Arc::new(Mutex::new(HashMap::new())),
			server_to_client_sub: Arc::new(Mutex::new(HashMap::new())),
			pending_sub_acks: Arc::new(Mutex::new(HashMap::new())),
			resubscribing: Arc::new(Mutex::new(HashSet::new())),
			durable_consumers: Arc::new(Mutex::new(HashMap::new())),
			pending_durable_consumes: Arc::new(Mutex::new(HashMap::new())),
			format: options.format,
		};

		let token = Arc::new(Mutex::new(None));

		let task_shared = shared.clone();
		let task_token = token.clone();
		let task_url = url.clone();
		let reconnect = options.reconnect;
		spawn(async move {
			Self::run_connection(
				task_url,
				reconnect,
				write,
				read,
				request_rx,
				shutdown_rx,
				task_shared,
				task_token,
			)
			.await;
		});

		Ok(Self {
			request_tx,
			shutdown_tx,
			is_authenticated: false,
			shared,
			token,
			sub_id_counter: Arc::new(AtomicU64::new(1)),
			call_id_counter: Arc::new(AtomicU64::new(1)),
			format: options.format,
		})
	}

	fn wire_format(&self) -> Option<WireFormat> {
		Some(self.format)
	}

	pub async fn authenticate(&mut self, token: &str) -> Result<(), ValueError> {
		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::Auth(AuthRequest {
				token: Some(token.to_string()),
				method: None,
				credentials: None,
			}),
		};

		let response = self.send_request_json(request).await?;

		match response.payload {
			ResponsePayload::Auth(_) => {
				self.is_authenticated = true;
				*self.token.lock().await = Some(token.to_string());
				Ok(())
			}
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => {
				Err(ClientError::UnexpectedResponse("unexpected response type for auth".to_string())
					.into())
			}
		}
	}

	pub async fn login_with_password(
		&mut self,
		identifier: &str,
		password: &str,
	) -> Result<LoginResult, ValueError> {
		let mut credentials = HashMap::new();
		credentials.insert("identifier".to_string(), identifier.to_string());
		credentials.insert("password".to_string(), password.to_string());
		self.login("password", credentials).await
	}

	pub async fn login_with_token(&mut self, token: &str) -> Result<LoginResult, ValueError> {
		let mut credentials = HashMap::new();
		credentials.insert("token".to_string(), token.to_string());
		self.login("token", credentials).await
	}

	pub async fn login(
		&mut self,
		method: &str,
		credentials: HashMap<String, String>,
	) -> Result<LoginResult, ValueError> {
		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::Auth(AuthRequest {
				token: None,
				method: Some(method.to_string()),
				credentials: Some(credentials),
			}),
		};

		let response = self.send_request_json(request).await?;

		match response.payload {
			ResponsePayload::Auth(auth) => {
				if auth.status.as_deref() == Some("authenticated") {
					let token = auth.token.unwrap_or_default();
					let identity = auth.identity.unwrap_or_default();
					self.is_authenticated = true;
					*self.token.lock().await = Some(token.clone());
					Ok(LoginResult {
						token,
						identity,
					})
				} else {
					Err(ClientError::NotAuthenticated(format!(
						"login was not accepted, server reported status {:?}",
						auth.status
					))
					.into())
				}
			}
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => Err(ClientError::UnexpectedResponse("unexpected response type for login".to_string())
				.into()),
		}
	}

	pub async fn logout(&mut self) -> Result<(), ValueError> {
		if !self.is_authenticated {
			return Ok(());
		}

		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::Logout,
		};

		let response = self.send_request_json(request).await?;

		match response.payload {
			ResponsePayload::Logout(_) => {
				self.is_authenticated = false;
				*self.token.lock().await = None;
				Ok(())
			}
			ResponsePayload::Err(err) => Err(ValueError(Box::new(err.diagnostic.value))),
			_ => Err(ClientError::UnexpectedResponse("unexpected response type for logout".to_string())
				.into()),
		}
	}

	pub async fn admin(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		Ok(self.admin_with_meta(rql, params).await?.result_sets)
	}

	pub async fn admin_with_meta(&self, rql: &str, params: Option<Params>) -> Result<AdminResult, ValueError> {
		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::Admin(AdminRequest {
				rql: rql.to_string(),
				params: params.and_then(params_to_wire),
				format: self.wire_format(),
			}),
		};

		match self.send_request(request).await? {
			ClientResponse::ResultSets(result_sets, meta) => Ok(AdminResult {
				result_sets,
				meta,
			}),
			ClientResponse::Json(resp) => parse_admin_response(*resp),
		}
	}

	pub async fn command(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		Ok(self.command_with_meta(rql, params).await?.result_sets)
	}

	pub async fn command_with_meta(&self, rql: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::Command(CommandRequest {
				rql: rql.to_string(),
				params: params.and_then(params_to_wire),
				format: self.wire_format(),
			}),
		};

		match self.send_request(request).await? {
			ClientResponse::ResultSets(result_sets, meta) => Ok(CommandResult {
				result_sets,
				meta,
			}),
			ClientResponse::Json(resp) => parse_command_response(*resp),
		}
	}

	pub async fn query(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		Ok(self.query_with_meta(rql, params).await?.result_sets)
	}

	pub async fn query_with_meta(&self, rql: &str, params: Option<Params>) -> Result<QueryResult, ValueError> {
		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::Query(QueryRequest {
				rql: rql.to_string(),
				params: params.and_then(params_to_wire),
				format: self.wire_format(),
			}),
		};

		match self.send_request(request).await? {
			ClientResponse::ResultSets(result_sets, meta) => Ok(QueryResult {
				result_sets,
				meta,
			}),
			ClientResponse::Json(resp) => parse_query_response(*resp),
		}
	}

	pub async fn call(&self, name: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		Ok(self.call_with_meta(name, params).await?.result_sets)
	}

	pub async fn call_with_meta(&self, name: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::Call(CallRequest {
				name: name.to_string(),
				params: params.and_then(params_to_wire),
				format: self.wire_format(),
			}),
		};

		match self.send_request(request).await? {
			ClientResponse::ResultSets(result_sets, meta) => Ok(CommandResult {
				result_sets,
				meta,
			}),
			ClientResponse::Json(resp) => parse_call_response(*resp),
		}
	}

	pub async fn queue_claim(&self, request: QueueClaimRequest) -> Result<Vec<ResultSet>, ValueError> {
		let id = generate_request_id();
		let request = Request {
			id,
			payload: RequestPayload::QueueClaim(WsQueueClaimRequest {
				queue: request.queue,
				worker: request.worker,
				count_max: request.count_max,
				lease_ttl: request.lease_ttl,
				wait_for: request.wait_for,
				format: self.wire_format(),
			}),
		};

		match self.send_request(request).await? {
			ClientResponse::ResultSets(result_sets, _) => Ok(result_sets),
			ClientResponse::Json(resp) => parse_call_response(*resp).map(|result| result.result_sets),
		}
	}

	async fn send_request(&self, request: Request) -> Result<ClientResponse, ValueError> {
		let (tx, rx) = oneshot::channel();

		if self.request_tx.send((request, tx)).await.is_err() {
			return Err(ClientError::ConnectionLost.into());
		}

		match rx.await {
			Ok(response) => Ok(response),
			Err(_) => Err(ClientError::ConnectionLost.into()),
		}
	}

	async fn send_request_json(&self, request: Request) -> Result<Response, ValueError> {
		match self.send_request(request).await? {
			ClientResponse::Json(resp) => Ok(*resp),
			ClientResponse::ResultSets(_, _) => Err(ClientError::UnexpectedResponse(
				"expected a json response, got binary result sets".to_string(),
			)
			.into()),
		}
	}

	pub async fn close(self) -> Result<(), ValueError> {
		let _ = self.shutdown_tx.send(()).await;
		Ok(())
	}

	pub async fn disconnect(&self) {
		let _ = self.shutdown_tx.send(()).await;
	}

	pub fn is_authenticated(&self) -> bool {
		self.is_authenticated
	}
}

impl Drop for WsClient {
	fn drop(&mut self) {
		let _ = self.shutdown_tx.try_send(());
	}
}

pub struct WsEphemeralSubscription {
	ephemeral_subscription_id: String,
	change_rx: mpsc::Receiver<ChangePayload>,
	close_reason: Arc<OnceLock<Diagnostic>>,
}

impl WsEphemeralSubscription {
	pub fn ephemeral_subscription_id(&self) -> &str {
		&self.ephemeral_subscription_id
	}

	pub async fn ephemeral_recv(&mut self) -> Option<ChangePayload> {
		self.change_rx.recv().await
	}

	pub fn ephemeral_close_reason(&self) -> Option<&Diagnostic> {
		self.close_reason.get()
	}
}

pub struct WsDurableConsumer {
	durable_consumer_id: String,
	records_rx: mpsc::Receiver<DurableRecords>,
	close_reason: Arc<OnceLock<Diagnostic>>,
}

impl WsDurableConsumer {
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
