// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::{Arc, OnceLock},
};

use reifydb_codec::frame::{Frame, decode::decode_frames};
pub use reifydb_codec::wire::RawChangePayload;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
	value::queue::claim_count::ClaimCount,
};
use tokio::{
	spawn,
	sync::{Mutex, mpsc},
};
use tonic::{
	Request,
	codec::Streaming,
	metadata::{Ascii, MetadataMap, MetadataValue},
	transport::Channel,
};

use super::generated::{
	AdminRequest as ProtoAdminRequest, AuthenticateRequest as ProtoAuthenticateRequest,
	CommandRequest as ProtoCommandRequest, EphemeralSubscribeItem as ProtoEphemeralSubscribeItem,
	EphemeralSubscriptionEvent,
	EphemeralSubscriptionSubscribeRequest as ProtoEphemeralSubscriptionSubscribeRequest,
	EphemeralSubscriptionUnsubscribeRequest as ProtoEphemeralSubscriptionUnsubscribeRequest,
	LogoutRequest as ProtoLogoutRequest, OperationRequest as ProtoOperationRequest,
	QueryRequest as ProtoQueryRequest, QueueClaimRequest as ProtoQueueClaimRequest, ephemeral_subscription_event,
	reify_db_client::ReifyDbClient,
};
use crate::{
	AdminResult, CommandResult, FrameChange, LoginResult, QueryResult, QueueClaimRequest, ReconnectOptions,
	ResponseMeta, WireFormat,
	changes::frames_to_changes,
	durable_subscription::DurableRecords,
	ephemeral_subscription::EphemeralSubscribeItem,
	error::ClientError,
	grpc::client::{
		proto::{decode_rbcf, ephemeral_subscription_options_to_proto, params_to_proto, status_to_error},
		stream::{StreamReader, StreamTask},
	},
};

mod client_trait;
mod durable_consume;
mod proto;
mod stream;

type RouteSender = mpsc::UnboundedSender<Result<RawChangePayload, ValueError>>;

struct Route {
	handle_id: String,
	sender: RouteSender,
}

type Routes = Arc<Mutex<HashMap<String, Route>>>;

fn extract_meta(metadata: &MetadataMap) -> Option<ResponseMeta> {
	let fingerprint = metadata.get("x-fingerprint").and_then(|v| v.to_str().ok())?;
	let duration = metadata.get("x-duration").and_then(|v| v.to_str().ok())?;
	Some(ResponseMeta {
		fingerprint: fingerprint.to_string(),
		duration: duration.to_string(),
	})
}

#[derive(Debug, Clone)]
pub struct GrpcChange {
	pub changes: Vec<FrameChange>,
	pub decode_error: Option<String>,
}

fn to_grpc_change(frames: Vec<Frame>) -> GrpcChange {
	GrpcChange {
		changes: frames_to_changes(frames),
		decode_error: None,
	}
}

fn change_from_rbcf(bytes: &[u8]) -> GrpcChange {
	match decode_frames(bytes) {
		Ok(frames) => to_grpc_change(frames),
		Err(e) => GrpcChange {
			decode_error: Some(e.to_string()),
			..to_grpc_change(Vec::new())
		},
	}
}

#[derive(Clone)]
pub struct GrpcClientOptions {
	pub format: WireFormat,
	pub reconnect: ReconnectOptions,
}

impl GrpcClientOptions {
	pub fn new(format: WireFormat) -> Self {
		Self {
			format,
			reconnect: ReconnectOptions::default(),
		}
	}
}

#[derive(Clone)]
pub struct GrpcClient {
	inner: ReifyDbClient<Channel>,
	token: Option<String>,
	format: WireFormat,
	reconnect: ReconnectOptions,
	routes: Routes,
}

impl GrpcClient {
	pub async fn connect(url: &str, format: WireFormat) -> Result<Self, ValueError> {
		Self::connect_with_options(url, GrpcClientOptions::new(format)).await
	}

	pub async fn connect_with_options(url: &str, options: GrpcClientOptions) -> Result<Self, ValueError> {
		if options.format == WireFormat::Frames {
			return Err(ClientError::UnsupportedWireFormat(
				"WireFormat::Frames is not supported for GrpcClient".to_string(),
			)
			.into());
		}

		let channel = open_channel(url).await?;

		Ok(Self {
			inner: ReifyDbClient::new(channel),
			token: None,
			format: options.format,
			reconnect: options.reconnect,
			routes: Arc::new(Mutex::new(HashMap::new())),
		})
	}

	pub fn authenticate(&mut self, token: &str) {
		self.token = Some(token.to_string());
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
		let request = ProtoAuthenticateRequest {
			method: method.to_string(),
			credentials,
		};

		let mut request = Request::new(request);
		attach_token(&mut request, &self.token);
		let mut client = self.inner.clone();
		let response = client.authenticate(request).await.map_err(status_to_error)?;
		let inner = response.into_inner();

		if inner.status == "authenticated" {
			self.token = Some(inner.token.clone());
			Ok(LoginResult {
				token: inner.token,
				identity: inner.identity,
			})
		} else {
			Err(ClientError::NotAuthenticated(inner.reason).into())
		}
	}

	pub async fn logout(&mut self) -> Result<(), ValueError> {
		if self.token.is_none() {
			return Ok(());
		}

		let request = ProtoLogoutRequest {};
		let mut client = self.inner.clone();
		let mut req = Request::new(request);
		self.attach_auth(&mut req);

		client.logout(req).await.map_err(status_to_error)?;
		self.token = None;
		Ok(())
	}

	pub async fn admin(&self, rql: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		Ok(self.admin_with_meta(rql, params).await?.frames)
	}

	pub async fn admin_with_meta(&self, rql: &str, params: Option<Params>) -> Result<AdminResult, ValueError> {
		let request = ProtoAdminRequest {
			rql: rql.to_string(),
			params: params_to_proto(params.unwrap_or(Params::None))?,
		};

		let mut client = self.inner.clone();
		let mut req = Request::new(request);
		self.attach_auth(&mut req);

		let response = client.admin(req).await.map_err(status_to_error)?;
		let meta = extract_meta(response.metadata());
		let frames = decode_rbcf(&response.into_inner().rbcf)?;
		Ok(AdminResult {
			frames,
			meta,
		})
	}

	pub async fn command(&self, rql: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		Ok(self.command_with_meta(rql, params).await?.frames)
	}

	pub async fn command_with_meta(&self, rql: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		let request = ProtoCommandRequest {
			rql: rql.to_string(),
			params: params_to_proto(params.unwrap_or(Params::None))?,
		};

		let mut client = self.inner.clone();
		let mut req = Request::new(request);
		self.attach_auth(&mut req);

		let response = client.command(req).await.map_err(status_to_error)?;
		let meta = extract_meta(response.metadata());
		let frames = decode_rbcf(&response.into_inner().rbcf)?;
		Ok(CommandResult {
			frames,
			meta,
		})
	}

	pub async fn query(&self, rql: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		Ok(self.query_with_meta(rql, params).await?.frames)
	}

	pub async fn query_with_meta(&self, rql: &str, params: Option<Params>) -> Result<QueryResult, ValueError> {
		let request = ProtoQueryRequest {
			rql: rql.to_string(),
			params: params_to_proto(params.unwrap_or(Params::None))?,
		};

		let mut client = self.inner.clone();
		let mut req = Request::new(request);
		self.attach_auth(&mut req);

		let response = client.query(req).await.map_err(status_to_error)?;
		let meta = extract_meta(response.metadata());
		let frames = decode_rbcf(&response.into_inner().rbcf)?;
		Ok(QueryResult {
			frames,
			meta,
		})
	}

	pub async fn call(&self, name: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		Ok(self.call_with_meta(name, params).await?.frames)
	}

	pub async fn call_with_meta(&self, name: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		let request = ProtoOperationRequest {
			name: name.to_string(),
			params: params_to_proto(params.unwrap_or(Params::None))?,
		};

		let mut client = self.inner.clone();
		let mut req = Request::new(request);
		self.attach_auth(&mut req);

		let response = client.call(req).await.map_err(status_to_error)?;
		let meta = extract_meta(response.metadata());
		let frames = decode_rbcf(&response.into_inner().rbcf)?;
		Ok(CommandResult {
			frames,
			meta,
		})
	}

	pub async fn queue_claim(&self, request: QueueClaimRequest) -> Result<Vec<Frame>, ValueError> {
		let mut client = self.inner.clone();
		let mut req = Request::new(ProtoQueueClaimRequest {
			queue: request.queue,
			worker: request.worker,
			max_n: request.count_max.map(ClaimCount::count),
			lease_ttl: request.lease_ttl,
			wait_for: request.wait_for,
		});
		self.attach_auth(&mut req);

		let response = client.queue_claim(req).await.map_err(status_to_error)?;
		decode_rbcf(&response.into_inner().rbcf)
	}

	pub async fn ephemeral_subscribe(
		&self,
		items: &[EphemeralSubscribeItem<'_>],
	) -> Result<Vec<GrpcEphemeralSubscription>, ValueError> {
		let items: Vec<ProtoEphemeralSubscribeItem> = items
			.iter()
			.map(|item| {
				Ok(ProtoEphemeralSubscribeItem {
					rql: item.rql.to_string(),
					options: Some(ephemeral_subscription_options_to_proto(&item.config)?),
				})
			})
			.collect::<Result<_, ValueError>>()?;

		let mut client = self.inner.clone();
		let mut req = Request::new(ProtoEphemeralSubscriptionSubscribeRequest {
			ephemeral_subscriptions: items.clone(),
		});
		self.attach_auth(&mut req);

		let response = client.ephemeral_subscription_subscribe(req).await.map_err(status_to_error)?;
		let mut stream = response.into_inner();
		let server_ids = consume_ephemeral_subscribed(&mut stream, items.len()).await?;

		let mut receivers = Vec::with_capacity(server_ids.len());
		{
			let mut routes = self.routes.lock().await;
			for server_id in &server_ids {
				let (sender, receiver) = mpsc::unbounded_channel();
				routes.insert(
					server_id.clone(),
					Route {
						handle_id: server_id.clone(),
						sender,
					},
				);
				receivers.push(receiver);
			}
		}

		let reader = StreamReader {
			items,
			server_ids: server_ids.clone(),
			routes: self.routes.clone(),
			client: self.inner.clone(),
			token: self.token.clone(),
			reconnect: self.reconnect.clone(),
		};
		let task = Arc::new(StreamTask(spawn(reader.run(stream))));

		Ok(server_ids
			.into_iter()
			.zip(receivers)
			.map(|(ephemeral_subscription_id, rx)| GrpcEphemeralSubscription {
				ephemeral_subscription_id,
				rx,
				_task: task.clone(),
			})
			.collect())
	}

	pub async fn ephemeral_unsubscribe(&self, ephemeral_subscription_ids: &[&str]) -> Result<(), ValueError> {
		let targets: Vec<String> = {
			let mut routes = self.routes.lock().await;
			ephemeral_subscription_ids
				.iter()
				.map(|handle_id| {
					let server_id = routes
						.iter()
						.find(|(_, route)| route.handle_id == *handle_id)
						.map(|(server_id, _)| server_id.clone());
					match server_id {
						Some(server_id) => {
							routes.remove(&server_id);
							server_id
						}
						None => handle_id.to_string(),
					}
				})
				.collect()
		};
		let request = ProtoEphemeralSubscriptionUnsubscribeRequest {
			ephemeral_subscription_ids: targets,
		};
		let mut client = self.inner.clone();
		let mut req = Request::new(request);
		self.attach_auth(&mut req);
		client.ephemeral_subscription_unsubscribe(req).await.map_err(status_to_error)?;
		Ok(())
	}

	fn attach_auth<T>(&self, request: &mut Request<T>) {
		attach_token(request, &self.token);
	}
}

async fn open_channel(url: &str) -> Result<Channel, ValueError> {
	let endpoint = Channel::from_shared(url.to_string())
		.map_err(|e| ClientError::Transport(format!("Invalid gRPC url: {}", e)))?;
	endpoint.tcp_nodelay(true)
		.connect()
		.await
		.map_err(|e| ClientError::Transport(format!("Failed to connect: {}", e)).into())
}

fn attach_token<T>(request: &mut Request<T>, token: &Option<String>) {
	if let Some(token) = token {
		let bearer = format!("Bearer {}", token);
		if let Ok(value) = bearer.parse::<MetadataValue<Ascii>>() {
			request.metadata_mut().insert("authorization", value);
		}
	}
}

pub(crate) async fn consume_ephemeral_subscribed(
	stream: &mut Streaming<EphemeralSubscriptionEvent>,
	expected: usize,
) -> Result<Vec<String>, ValueError> {
	let first = stream.message().await.map_err(status_to_error)?.ok_or_else(|| {
		ClientError::UnexpectedResponse("Stream closed before receiving subscription IDs".to_string())
	})?;
	let Some(ephemeral_subscription_event::Event::EphemeralSubscribed(subscribed)) = first.event else {
		return Err(ClientError::UnexpectedResponse(
			"Expected EphemeralSubscribedEvent as first message".to_string(),
		)
		.into());
	};
	let mut acked = subscribed.ephemeral_subscriptions;
	if acked.len() != expected {
		return Err(ClientError::UnexpectedResponse(format!(
			"Subscribed acknowledged {} of {} subscriptions",
			acked.len(),
			expected
		))
		.into());
	}
	acked.sort_by_key(|item| item.index);
	Ok(acked.into_iter().map(|item| item.ephemeral_subscription_id).collect())
}

pub struct GrpcEphemeralSubscription {
	ephemeral_subscription_id: String,
	rx: mpsc::UnboundedReceiver<Result<RawChangePayload, ValueError>>,
	_task: Arc<StreamTask>,
}

impl GrpcEphemeralSubscription {
	pub fn ephemeral_subscription_id(&self) -> &str {
		&self.ephemeral_subscription_id
	}

	pub async fn ephemeral_recv(&mut self) -> Option<GrpcChange> {
		match self.rx.recv().await? {
			Ok(RawChangePayload::Rbcf(bytes)) => Some(change_from_rbcf(&bytes)),
			Ok(RawChangePayload::Empty) => Some(to_grpc_change(Vec::new())),
			Err(_) => None,
		}
	}

	pub async fn ephemeral_recv_raw(&mut self) -> Result<Option<RawChangePayload>, ValueError> {
		self.rx.recv().await.transpose()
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

pub struct GrpcEphemeralSubscriptionAdapter {
	inner: GrpcEphemeralSubscription,
}

#[cfg(test)]
mod tests;
