// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::actors::server::{
	ServerAuthResponse, ServerLogoutResponse, ServerMessage, method_not_enabled_reason,
};
use reifydb_model::interface::catalog::{
	ephemeral_subscription::EphemeralSubscribeOptions, id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_runtime::actor::reply::reply_channel;
use reifydb_sub_core::{
	cleanup::cleanup_ephemeral_subscription_sync, handler::handle_ephemeral_subscribe as shared_ephemeral_subscribe,
};
use reifydb_sub_server::{
	binding::dispatch_binding,
	claim::{WireClaimRequest, native::dispatch_claim},
	dispatch::dispatch,
	rql_length::RqlLength,
};
use reifydb_value::{
	params::Params,
	value::{queue::claim_count::ClaimCount, uuid::Uuid7},
};
use tokio::{
	sync::{Notify, mpsc},
	task::spawn_blocking,
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{Code, Request, Response, Status};
use tracing::debug;

use crate::{
	convert::proto_ephemeral_subscribe_options,
	durable_subscription::{
		DurableStream, GrpcDurableDelivery, acknowledgement, every_token, parse_consume, parse_consumer_id,
		parse_positive_duration,
	},
	ephemeral_subscription::WireFormat,
	error::{SubServerGrpcError, diagnostic_status, refusal_status},
	generated::{
		AdminRequest, AdminResponse, AuthenticateRequest, AuthenticateResponse, CommandRequest,
		CommandResponse, DurableSubscriptionAcknowledgeRequest, DurableSubscriptionAcknowledgeResponse,
		DurableSubscriptionCancelRequest, DurableSubscriptionCancelResponse, DurableSubscriptionConsumeRequest,
		DurableSubscriptionEvent, DurableSubscriptionExtendRequest, DurableSubscriptionExtendResponse,
		EphemeralSubscriptionEvent, EphemeralSubscriptionSubscribeRequest,
		EphemeralSubscriptionUnsubscribeRequest, EphemeralSubscriptionUnsubscribeResponse, LogoutRequest,
		LogoutResponse, OperationRequest, OperationResponse, QueryRequest, QueryResponse, QueueClaimRequest,
		QueueClaimResponse, reify_db_server::ReifyDb,
	},
	service::{ReifyDbService, encode_rbcf, ephemeral_subscribe_error_to_status, insert_meta_headers},
};

fn invalid_request(message: String) -> Status {
	diagnostic_status(Code::InvalidArgument, "INVALID_REQUEST", message)
}

fn invalid_consumer_id(message: String) -> Status {
	diagnostic_status(Code::InvalidArgument, "INVALID_DURABLE_CONSUMER_ID", message)
}

#[tonic::async_trait]
impl ReifyDb for ReifyDbService {
	async fn admin(&self, request: Request<AdminRequest>) -> Result<Response<AdminResponse>, Status> {
		if !self.admin_enabled {
			return Err(Status::not_found("not found"));
		}
		let ctx = self.admin_context(request)?;
		let (result_sets, metrics) = dispatch(&self.state, ctx).await.map_err(SubServerGrpcError::from)?;
		Ok(Self::build_admin_response(encode_rbcf(result_sets)?, &metrics))
	}

	async fn command(&self, request: Request<CommandRequest>) -> Result<Response<CommandResponse>, Status> {
		let ctx = self.command_context(request)?;
		let (result_sets, metrics) = dispatch(&self.state, ctx).await.map_err(SubServerGrpcError::from)?;
		Ok(Self::build_command_response(encode_rbcf(result_sets)?, &metrics))
	}

	async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
		let ctx = self.query_context(request)?;
		let (result_sets, metrics) = dispatch(&self.state, ctx).await.map_err(SubServerGrpcError::from)?;
		Ok(Self::build_query_response(encode_rbcf(result_sets)?, &metrics))
	}

	type EphemeralSubscriptionSubscribeStream = UnboundedReceiverStream<Result<EphemeralSubscriptionEvent, Status>>;

	async fn ephemeral_subscription_subscribe(
		&self,
		request: Request<EphemeralSubscriptionSubscribeRequest>,
	) -> Result<Response<Self::EphemeralSubscriptionSubscribeStream>, Status> {
		let identity = self.extract_identity(&request)?;
		let metadata = Self::build_metadata(&request);
		let owner = Self::stream_owner(&request, identity);
		let token = Self::bearer_token(&request);
		let inner = request.into_inner();
		let format = WireFormat::Rbcf;

		let (tx, rx, connection_id, sink) = self.build_stream_sink();

		let queries: Vec<(String, Params, EphemeralSubscribeOptions)> = inner
			.ephemeral_subscriptions
			.into_iter()
			.enumerate()
			.map(|(index, subscription)| {
				let options = proto_ephemeral_subscribe_options(subscription.options).map_err(|e| {
					SubServerGrpcError::InvalidEphemeralSubscribeOptions {
						index,
						message: format!("subscription {index}: {e}"),
					}
				})?;
				Ok((subscription.rql, Params::None, options))
			})
			.collect::<Result<_, SubServerGrpcError>>()?;
		RqlLength::of(queries.iter().map(|(rql, _, _)| rql.as_str()))
			.check()
			.map_err(SubServerGrpcError::from)?;
		let host = self.state.ephemeral_subscribe_host(metadata);
		match shared_ephemeral_subscribe(
			&host,
			connection_id,
			identity,
			&queries,
			sink,
			&self.registry,
			format,
			self.shutdown_rx.clone(),
		)
		.await
		.unwrap_or_else(|e| panic!("gRPC subscribe failed: {e}"))
		{
			Ok(ack) => Ok(self.spawn_stream_cleanup(ack, tx, rx, connection_id, owner, token)),
			Err(err) => Err(ephemeral_subscribe_error_to_status(err)),
		}
	}

	async fn ephemeral_subscription_unsubscribe(
		&self,
		request: Request<EphemeralSubscriptionUnsubscribeRequest>,
	) -> Result<Response<EphemeralSubscriptionUnsubscribeResponse>, Status> {
		let identity = self.extract_identity(&request)?;
		let caller = Self::stream_owner(&request, identity);
		let inner = request.into_inner();
		let ephemeral_subscription_ids = inner
			.ephemeral_subscription_ids
			.iter()
			.map(|raw| raw.parse::<u64>().map(EphemeralSubscriptionId))
			.collect::<Result<Vec<_>, _>>()
			.map_err(|_| Status::invalid_argument("Invalid subscription ID"))?;

		for ephemeral_subscription_id in ephemeral_subscription_ids {
			let removed = self
				.registry
				.connection_of(&ephemeral_subscription_id)
				.filter(|connection_id| self.owns(caller, connection_id))
				.map(|connection_id| {
					self.registry.ephemeral_unsubscribe_owned(
						connection_id,
						&[ephemeral_subscription_id],
					)
				})
				.unwrap_or_default();
			for ephemeral_subscription_id in removed {
				let engine = self.state.engine_clone();
				let result = spawn_blocking(move || {
					cleanup_ephemeral_subscription_sync(&engine, ephemeral_subscription_id)
				})
				.await;
				match result {
					Ok(Ok(())) => {
						debug!("gRPC subscription {} unsubscribed", ephemeral_subscription_id)
					}
					Ok(Err(e)) => panic!("gRPC unsubscribe failed: {e}"),
					Err(e) => {
						panic!(
							"gRPC unsubscribe task for subscription {ephemeral_subscription_id} failed: {e}"
						)
					}
				}
			}
		}

		Ok(Response::new(EphemeralSubscriptionUnsubscribeResponse {
			ephemeral_subscription_ids: inner.ephemeral_subscription_ids,
		}))
	}

	async fn authenticate(
		&self,
		request: Request<AuthenticateRequest>,
	) -> Result<Response<AuthenticateResponse>, Status> {
		let caller = self.extract_identity(&request)?;
		let inner = request.into_inner();

		let (reply, receiver) = reply_channel();
		let (actor_ref, _handle) = self.state.spawn_actor();
		actor_ref
			.send(ServerMessage::Authenticate {
				caller,
				method: inner.method,
				credentials: inner.credentials,
				reply,
			})
			.ok()
			.ok_or_else(|| Status::internal("actor mailbox closed"))?;

		let auth_response = receiver.recv().await.map_err(|_| Status::internal("actor stopped"))?;

		match auth_response {
			ServerAuthResponse::Authenticated {
				identity,
				token,
			} => Ok(Response::new(AuthenticateResponse {
				status: "authenticated".to_string(),
				token,
				identity: identity.to_string(),
				reason: String::new(),
			})),
			ServerAuthResponse::Failed {
				reason,
			} => Ok(Response::new(AuthenticateResponse {
				status: "failed".to_string(),
				token: String::new(),
				identity: String::new(),
				reason,
			})),
			ServerAuthResponse::MethodNotEnabled {
				method,
			} => Ok(Response::new(AuthenticateResponse {
				status: "method_not_enabled".to_string(),
				token: String::new(),
				identity: String::new(),
				reason: method_not_enabled_reason(&method),
			})),
			ServerAuthResponse::Challenge {
				..
			} => Err(Status::unimplemented("Challenge-response auth not supported over gRPC")),
			ServerAuthResponse::Error(error) if error.is_caller_mistake => {
				Err(Status::invalid_argument(error.reason))
			}
			ServerAuthResponse::Error(error) => Err(Status::internal(error.reason)),
		}
	}

	async fn logout(&self, request: Request<LogoutRequest>) -> Result<Response<LogoutResponse>, Status> {
		let token = request
			.metadata()
			.get("authorization")
			.and_then(|v| v.to_str().ok())
			.and_then(|h| h.strip_prefix("Bearer "))
			.map(|t| t.trim().to_string())
			.ok_or_else(|| Status::unauthenticated("Missing authorization token"))?;

		if token.is_empty() {
			return Err(Status::unauthenticated("Empty token"));
		}

		let (reply, receiver) = reply_channel();
		let (actor_ref, _handle) = self.state.spawn_actor();
		actor_ref
			.send(ServerMessage::Logout {
				token,
				reply,
			})
			.ok()
			.ok_or_else(|| Status::internal("actor mailbox closed"))?;

		let logout_response = receiver.recv().await.map_err(|_| Status::internal("actor stopped"))?;

		match logout_response {
			ServerLogoutResponse::Ok => Ok(Response::new(LogoutResponse {
				status: "ok".to_string(),
			})),
			ServerLogoutResponse::InvalidToken => Err(Status::unauthenticated("Invalid or expired token")),
			ServerLogoutResponse::Error(reason) => Err(Status::internal(reason)),
		}
	}

	async fn call(&self, request: Request<OperationRequest>) -> Result<Response<OperationResponse>, Status> {
		let identity = self.extract_identity(&request)?;
		let metadata = Self::build_metadata(&request);
		let inner = request.into_inner();

		let binding = self.resolve_binding(&inner.name)?;
		let (procedure, namespace) = self.resolve_procedure_namespace(&binding)?;
		let params = Self::extract_params(inner.params)?;
		Self::validate_call_params(&procedure, &params)?;

		let (result_sets, metrics) =
			dispatch_binding(&self.state, namespace.name(), procedure.name(), params, identity, metadata)
				.await
				.map_err(SubServerGrpcError::from)?;
		Ok(Self::build_call_response(encode_rbcf(result_sets)?, &metrics))
	}

	async fn queue_claim(
		&self,
		request: Request<QueueClaimRequest>,
	) -> Result<Response<QueueClaimResponse>, Status> {
		let identity = self.extract_identity(&request)?;
		let metadata = Self::build_metadata(&request);
		let inner = request.into_inner();

		let claim = WireClaimRequest {
			queue: inner.queue,
			worker: inner.worker,
			count_max: inner.max_n.map(ClaimCount::new),
			lease_ttl: inner.lease_ttl,
			wait_for: inner.wait_for,
		}
		.into_claim_request()
		.map_err(Status::invalid_argument)?;

		let (result_sets, metrics) = dispatch_claim(&self.state, identity, claim, metadata)
			.await
			.map_err(SubServerGrpcError::from)?;

		let mut response = Response::new(QueueClaimResponse {
			rbcf: encode_rbcf(result_sets)?,
		});
		insert_meta_headers(response.metadata_mut(), &metrics);
		Ok(response)
	}

	type DurableSubscriptionConsumeStream = UnboundedReceiverStream<Result<DurableSubscriptionEvent, Status>>;

	async fn durable_subscription_consume(
		&self,
		request: Request<DurableSubscriptionConsumeRequest>,
	) -> Result<Response<Self::DurableSubscriptionConsumeStream>, Status> {
		let identity = self.extract_identity(&request)?;
		let token = Self::bearer_token(&request);
		let consume = parse_consume(request.into_inner()).map_err(invalid_request)?;
		let durable = self.durable()?;

		let (tx, rx) = mpsc::unbounded_channel();
		let connection_id = Uuid7::generate(self.state.clock(), self.state.rng());
		let done = Arc::new(Notify::new());
		let delivery = Arc::new(GrpcDurableDelivery::new(done.clone()));

		match durable
			.consume(connection_id, identity, consume, delivery.clone())
			.await
			.unwrap_or_else(|e| panic!("gRPC durable consume failed: {e}"))
		{
			Ok(consuming) => {
				let stream = DurableStream {
					identity,
					consumer: consuming.consumer,
					done,
				};
				delivery.start(tx.clone(), connection_id, consuming);
				Ok(self.spawn_durable_stream_cleanup(
					durable.clone(),
					tx,
					rx,
					connection_id,
					stream,
					token,
				))
			}
			Err(refusal) => Err(refusal_status(refusal)),
		}
	}

	async fn durable_subscription_acknowledge(
		&self,
		request: Request<DurableSubscriptionAcknowledgeRequest>,
	) -> Result<Response<DurableSubscriptionAcknowledgeResponse>, Status> {
		let identity = self.extract_identity(&request)?;
		let inner = request.into_inner();
		let durable = self.durable()?;
		let consumer = parse_consumer_id(&inner.consumer_id).map_err(invalid_consumer_id)?;
		let owned = self.durable_streams.owned(&inner.connection_id, consumer, identity);
		let consumer_id = inner.consumer_id.clone();
		let ack = acknowledgement(inner);

		let stale = match owned {
			Some((connection_id, _)) => durable
				.acknowledge(connection_id, consumer, ack)
				.await
				.unwrap_or_else(|e| panic!("gRPC durable acknowledge failed: {e}"))
				.map_err(refusal_status)?,
			None => every_token(ack),
		};
		Ok(Response::new(DurableSubscriptionAcknowledgeResponse {
			consumer_id,
			stale,
		}))
	}

	async fn durable_subscription_extend(
		&self,
		request: Request<DurableSubscriptionExtendRequest>,
	) -> Result<Response<DurableSubscriptionExtendResponse>, Status> {
		let identity = self.extract_identity(&request)?;
		let inner = request.into_inner();
		let durable = self.durable()?;
		let consumer = parse_consumer_id(&inner.consumer_id).map_err(invalid_consumer_id)?;
		let by = parse_positive_duration("by", &inner.by).map_err(invalid_request)?;

		let stale = match self.durable_streams.owned(&inner.connection_id, consumer, identity) {
			Some((connection_id, _)) => durable
				.extend(connection_id, consumer, inner.tokens, by)
				.await
				.unwrap_or_else(|e| panic!("gRPC durable extend failed: {e}"))
				.map_err(refusal_status)?,
			None => inner.tokens,
		};
		Ok(Response::new(DurableSubscriptionExtendResponse {
			consumer_id: inner.consumer_id,
			stale,
		}))
	}

	async fn durable_subscription_cancel(
		&self,
		request: Request<DurableSubscriptionCancelRequest>,
	) -> Result<Response<DurableSubscriptionCancelResponse>, Status> {
		let identity = self.extract_identity(&request)?;
		let inner = request.into_inner();
		let durable = self.durable()?;
		let consumer = parse_consumer_id(&inner.consumer_id).map_err(invalid_consumer_id)?;

		if let Some((connection_id, stream)) =
			self.durable_streams.owned(&inner.connection_id, consumer, identity)
		{
			durable.cancel(connection_id, &[consumer]);
			stream.done.notify_one();
		}
		Ok(Response::new(DurableSubscriptionCancelResponse {
			consumer_id: inner.consumer_id,
		}))
	}
}
