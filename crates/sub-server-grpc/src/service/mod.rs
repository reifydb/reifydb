// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use reifydb_codec::result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions};
use reifydb_core::actors::server::Operation;
use reifydb_engine_api::ephemeral_subscription::HydrateError;
use reifydb_model::{
	interface::catalog::{binding::Binding, namespace::Namespace, procedure::Procedure},
	metrics::execution::ExecutionMetrics,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sub_core::{
	cleanup::cleanup_ephemeral_subscription_sync,
	errors::CreateEphemeralSubscriptionError,
	handler::{EphemeralSubscribeAck, EphemeralSubscribeError},
};
use reifydb_sub_server::{
	auth::{AuthError, extract_identity_from_auth_header},
	execute::ExecuteError,
	interceptor::{Protocol, RequestContext, RequestMetadata},
};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_value::{
	params::Params,
	value::{identity::IdentityId, uuid::Uuid7},
};
use tokio::{
	select, spawn,
	sync::{mpsc, watch},
	task::spawn_blocking,
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{
	Code, Request, Response, Status,
	metadata::{KeyAndValueRef, MetadataMap},
};
use tracing::debug;

use crate::{
	convert::proto_params_to_params,
	durable_subscription::{DurableEventSender, DurableStream, DurableStreams},
	ephemeral_subscription::{EphemeralSubscriptionRegistry, GrpcWireSink},
	error::{SubServerGrpcError, diagnostic_status, with_ephemeral_subscribe_index},
	generated::{
		AdminRequest, AdminResponse, CommandRequest, CommandResponse, DurableSubscriptionEvent,
		EphemeralSubscriptionEvent, OperationResponse, Params as ProtoParams, QueryRequest, QueryResponse,
	},
	server_state::GrpcServerState,
	service::revoke::{revoked_status, until_revoked},
};

mod revoke;
mod rpc;

type StreamSink = (
	mpsc::UnboundedSender<Result<EphemeralSubscriptionEvent, Status>>,
	mpsc::UnboundedReceiver<Result<EphemeralSubscriptionEvent, Status>>,
	Uuid7,
	GrpcWireSink,
);

#[derive(Clone, Copy, PartialEq, Eq)]
struct StreamOwner {
	peer: SocketAddr,
	identity: IdentityId,
}

pub struct ReifyDbService {
	state: GrpcServerState,
	admin_enabled: bool,
	registry: Arc<EphemeralSubscriptionRegistry>,
	owners: Arc<Mutex<HashMap<Uuid7, StreamOwner>>>,
	durable: Option<DurableSubscriptionConsumers>,
	durable_streams: DurableStreams,
	shutdown_rx: watch::Receiver<bool>,
}

impl ReifyDbService {
	pub fn new(
		state: GrpcServerState,
		admin_enabled: bool,
		registry: Arc<EphemeralSubscriptionRegistry>,
		durable: Option<DurableSubscriptionConsumers>,
		shutdown_rx: watch::Receiver<bool>,
	) -> Self {
		Self {
			state,
			admin_enabled,
			registry,
			owners: Arc::new(Mutex::new(HashMap::new())),
			durable,
			durable_streams: DurableStreams::default(),
			shutdown_rx,
		}
	}

	fn stream_owner<T>(request: &Request<T>, identity: IdentityId) -> Option<StreamOwner> {
		request.remote_addr().map(|peer| StreamOwner {
			peer,
			identity,
		})
	}

	fn owns(&self, caller: Option<StreamOwner>, connection_id: &Uuid7) -> bool {
		caller.is_some_and(|caller| self.owners.lock().get(connection_id) == Some(&caller))
	}

	fn extract_identity<T>(&self, request: &Request<T>) -> Result<IdentityId, SubServerGrpcError> {
		let metadata = request.metadata();

		if let Some(auth) = metadata.get("authorization") {
			let header = auth
				.to_str()
				.map_err(|_| SubServerGrpcError::Unauthenticated(AuthError::InvalidHeader))?;
			return Ok(extract_identity_from_auth_header(self.state.auth_service(), header)?);
		}

		Ok(IdentityId::anonymous())
	}

	fn bearer_token<T>(request: &Request<T>) -> Option<String> {
		let header = request.metadata().get("authorization")?.to_str().ok()?;
		header.strip_prefix("Bearer ").map(|token| token.trim().to_string())
	}

	fn build_metadata<T>(request: &Request<T>) -> RequestMetadata {
		let mut meta = RequestMetadata::new(Protocol::Grpc);
		for key_and_value in request.metadata().iter() {
			if let KeyAndValueRef::Ascii(key, value) = key_and_value
				&& let Ok(v) = value.to_str()
			{
				meta.insert(key.as_str(), v);
			}
		}
		meta
	}

	fn extract_params(params: Option<ProtoParams>) -> Result<Params, SubServerGrpcError> {
		match params {
			None => Ok(Params::None),
			Some(p) => proto_params_to_params(p),
		}
	}

	#[inline]
	fn admin_context(&self, request: Request<AdminRequest>) -> Result<RequestContext, SubServerGrpcError> {
		let identity = self.extract_identity(&request)?;
		let metadata = Self::build_metadata(&request);
		let inner = request.into_inner();
		let params = Self::extract_params(inner.params)?;
		let ctx = RequestContext {
			identity,
			operation: Operation::Admin,
			rql: inner.rql,
			params,
			metadata,
		};
		Ok(ctx)
	}

	#[inline]
	fn build_admin_response(rbcf: Vec<u8>, metrics: &ExecutionMetrics) -> Response<AdminResponse> {
		let mut response = Response::new(AdminResponse {
			rbcf,
		});
		insert_meta_headers(response.metadata_mut(), metrics);
		response
	}

	#[inline]
	fn command_context(&self, request: Request<CommandRequest>) -> Result<RequestContext, SubServerGrpcError> {
		let identity = self.extract_identity(&request)?;
		let metadata = Self::build_metadata(&request);
		let inner = request.into_inner();
		let params = Self::extract_params(inner.params)?;
		let ctx = RequestContext {
			identity,
			operation: Operation::Command,
			rql: inner.rql,
			params,
			metadata,
		};
		Ok(ctx)
	}

	#[inline]
	fn build_command_response(rbcf: Vec<u8>, metrics: &ExecutionMetrics) -> Response<CommandResponse> {
		let mut response = Response::new(CommandResponse {
			rbcf,
		});
		insert_meta_headers(response.metadata_mut(), metrics);
		response
	}

	#[inline]
	fn query_context(&self, request: Request<QueryRequest>) -> Result<RequestContext, SubServerGrpcError> {
		let identity = self.extract_identity(&request)?;
		let metadata = Self::build_metadata(&request);
		let inner = request.into_inner();
		let params = Self::extract_params(inner.params)?;
		let ctx = RequestContext {
			identity,
			operation: Operation::Query,
			rql: inner.rql,
			params,
			metadata,
		};
		Ok(ctx)
	}

	#[inline]
	fn build_query_response(rbcf: Vec<u8>, metrics: &ExecutionMetrics) -> Response<QueryResponse> {
		let mut response = Response::new(QueryResponse {
			rbcf,
		});
		insert_meta_headers(response.metadata_mut(), metrics);
		response
	}

	#[inline]
	fn build_stream_sink(&self) -> StreamSink {
		let (tx, rx) = mpsc::unbounded_channel();
		let connection_id = Uuid7::generate(self.state.clock(), self.state.rng());
		let sink = GrpcWireSink::new(tx.clone());
		(tx, rx, connection_id, sink)
	}

	#[inline]
	fn spawn_stream_cleanup(
		&self,
		ack: EphemeralSubscribeAck,
		tx: mpsc::UnboundedSender<Result<EphemeralSubscriptionEvent, Status>>,
		rx: mpsc::UnboundedReceiver<Result<EphemeralSubscriptionEvent, Status>>,
		connection_id: Uuid7,
		owner: Option<StreamOwner>,
		token: Option<String>,
	) -> Response<UnboundedReceiverStream<Result<EphemeralSubscriptionEvent, Status>>> {
		let registry = self.registry.clone();
		let engine = self.state.engine_clone();
		let state = self.state.clone();
		let mut shutdown_rx = self.shutdown_rx.clone();
		let remote_handles = ack.remote_handles;
		let owners = self.owners.clone();
		if let Some(owner) = owner {
			owners.lock().insert(connection_id, owner);
		}
		spawn(async move {
			let client_disconnected = select! {
				_ = tx.closed() => true,
				_ = until_revoked(&state, connection_id, token.as_deref()) => {
					let _ = tx.send(Err(revoked_status()));
					true
				}
				_ = shutdown_rx.changed() => { drop(tx); false }
			};

			debug!(
				"gRPC subscription stream {} closed, cleaning up (client_disconnected={})",
				connection_id, client_disconnected
			);

			for (_, handle) in remote_handles {
				handle.abort();
			}
			let removed = registry.cleanup_connection(connection_id);
			owners.lock().remove(&connection_id);

			if client_disconnected {
				for ephemeral_subscription_id in removed {
					let engine = engine.clone();
					match spawn_blocking(move || {
						cleanup_ephemeral_subscription_sync(&engine, ephemeral_subscription_id)
					})
					.await
					{
						Ok(Ok(())) => {}
						Ok(Err(e)) => panic!("gRPC subscription stream cleanup failed: {e}"),
						Err(e) => panic!(
							"gRPC cleanup task for subscription {ephemeral_subscription_id} failed: {e}"
						),
					}
				}
			}
		});

		debug!(
			"gRPC subscription stream {} created ({} subscriptions)",
			connection_id,
			ack.ephemeral_subscriptions.len()
		);
		Response::new(UnboundedReceiverStream::new(rx))
	}

	fn durable(&self) -> Result<&DurableSubscriptionConsumers, Status> {
		self.durable.as_ref().ok_or_else(|| {
			diagnostic_status(
				Code::FailedPrecondition,
				"DURABLE_SUBSCRIPTION_SERVICE_UNAVAILABLE",
				"the durable subscription subsystem is not running on this server".to_string(),
			)
		})
	}

	fn spawn_durable_stream_cleanup(
		&self,
		durable: DurableSubscriptionConsumers,
		tx: DurableEventSender,
		rx: mpsc::UnboundedReceiver<Result<DurableSubscriptionEvent, Status>>,
		connection_id: Uuid7,
		stream: DurableStream,
		token: Option<String>,
	) -> Response<UnboundedReceiverStream<Result<DurableSubscriptionEvent, Status>>> {
		let streams = self.durable_streams.clone();
		let state = self.state.clone();
		let mut shutdown_rx = self.shutdown_rx.clone();
		let done = stream.done.clone();
		streams.insert(connection_id, stream);
		spawn(async move {
			select! {
				_ = tx.closed() => {}
				_ = done.notified() => {}
				_ = until_revoked(&state, connection_id, token.as_deref()) => {
					let _ = tx.send(Err(revoked_status()));
				}
				_ = shutdown_rx.changed() => {}
			}
			drop(tx);
			streams.remove(&connection_id);
			durable.close_connection(connection_id);
			debug!("gRPC durable consume stream {} closed", connection_id);
		});

		debug!("gRPC durable consume stream {} created", connection_id);
		Response::new(UnboundedReceiverStream::new(rx))
	}

	#[inline]
	fn resolve_binding(&self, name: &str) -> Result<Binding, Status> {
		self.state.engine().catalog().cache().find_grpc_binding_by_name(name).ok_or_else(|| {
			diagnostic_status(Code::NotFound, "NOT_FOUND", format!("no gRPC binding named `{}`", name))
		})
	}

	#[inline]
	fn resolve_procedure_namespace(&self, binding: &Binding) -> Result<(Procedure, Namespace), Status> {
		let procedure = self.state.engine().catalog().cache().find_procedure(binding.procedure_id).ok_or_else(
			|| {
				diagnostic_status(
					Code::Internal,
					"INTERNAL_ERROR",
					"binding references missing procedure".to_string(),
				)
			},
		)?;
		let namespace =
			self.state.engine().catalog().cache().find_namespace(binding.namespace).ok_or_else(|| {
				diagnostic_status(
					Code::Internal,
					"INTERNAL_ERROR",
					"binding references missing namespace".to_string(),
				)
			})?;
		Ok((procedure, namespace))
	}

	#[inline]
	fn validate_call_params(procedure: &Procedure, params: &Params) -> Result<(), Status> {
		match params {
			Params::None => {
				if let Some(p) = procedure.params().first() {
					return Err(diagnostic_status(
						Code::InvalidArgument,
						"INVALID_PARAMS",
						format!("missing required parameter `{}`", p.name),
					));
				}
			}
			Params::Named(map) => {
				for k in map.keys() {
					if !procedure.params().iter().any(|p| &p.name == k) {
						return Err(diagnostic_status(
							Code::InvalidArgument,
							"INVALID_PARAMS",
							format!("unknown parameter `{}`", k),
						));
					}
				}
				for p in procedure.params() {
					if !map.contains_key(&p.name) {
						return Err(diagnostic_status(
							Code::InvalidArgument,
							"INVALID_PARAMS",
							format!("missing required parameter `{}`", p.name),
						));
					}
				}
			}
			Params::Ordinal(_) => {
				return Err(diagnostic_status(
					Code::InvalidArgument,
					"INVALID_PARAMS",
					"Call requires named params".to_string(),
				));
			}
		}
		Ok(())
	}

	#[inline]
	fn build_call_response(rbcf: Vec<u8>, metrics: &ExecutionMetrics) -> Response<OperationResponse> {
		let mut response = Response::new(OperationResponse {
			rbcf,
		});
		insert_meta_headers(response.metadata_mut(), metrics);
		response
	}
}

fn encode_rbcf(result_sets: Vec<ResultSet>) -> Result<Vec<u8>, Status> {
	encode_result_sets(&result_sets, &EncodeOptions::fast())
		.map_err(|e| Status::internal(format!("failed to RBCF-encode response: {}", e)))
}

fn insert_meta_headers(metadata: &mut MetadataMap, metrics: &ExecutionMetrics) {
	metadata.insert("x-fingerprint", metrics.fingerprint.to_hex().parse().unwrap());
	metadata.insert("x-duration", metrics.total.to_string().parse().unwrap());
	if let Some(version) = metrics.commit_version {
		metadata.insert("x-commit-version", version.0.into());
	}
	metadata.insert("x-written-version", metrics.written_version.0.into());
	metadata.insert("x-durable-version", metrics.durable_version.0.into());
}

fn ephemeral_subscribe_error_to_status(err: EphemeralSubscribeError<ExecuteError>) -> Status {
	let index = err.index();
	let status = match err {
		EphemeralSubscribeError::Empty => Status::invalid_argument("Subscribe requires at least one query"),
		EphemeralSubscribeError::Create {
			error: CreateEphemeralSubscriptionError::Execute(e),
			..
		} => Status::from(SubServerGrpcError::from(e)),
		EphemeralSubscribeError::RemoteConnect {
			message,
			..
		} => Status::unavailable(message),
		EphemeralSubscribeError::RemoteRejected {
			diagnostic,
			..
		} => Status::from(SubServerGrpcError::from(ExecuteError::Engine {
			diagnostic: Arc::from(diagnostic),
			rql: String::new(),
		})),
		EphemeralSubscribeError::LeaseFailed {
			code,
			message,
		} if code == "TXN_012" || code == "HYDRATION_VERSION_EVICTED" => Status::out_of_range(message),
		EphemeralSubscribeError::LeaseFailed {
			message,
			..
		} => Status::internal(message),
		EphemeralSubscribeError::HydrationBackpressure => Status::resource_exhausted(
			"Live diffs overflowed warming buffer during hydration; retry with a smaller hydrate",
		),
		EphemeralSubscribeError::HydrationFailed {
			error,
			..
		} => hydrate_error_to_status(error),
		EphemeralSubscribeError::HydrationServiceUnavailable(msg) => {
			Status::internal(format!("subscription service unavailable: {}", msg))
		}
	};
	match index {
		Some(index) => with_ephemeral_subscribe_index(status, index),
		None => status,
	}
}

fn hydrate_error_to_status(err: HydrateError) -> Status {
	let msg = err.wire_message();
	let evicted = err.is_version_evicted();
	match err {
		HydrateError::EphemeralSubscriptionNotFound => Status::not_found(msg),
		HydrateError::UnsupportedSourceType => Status::unimplemented(msg),
		HydrateError::Engine(_) if evicted => Status::out_of_range(msg),
		HydrateError::Engine(_) => Status::internal(msg),
		HydrateError::Internal(_) => Status::internal(msg),
	}
}

#[cfg(test)]
mod tests;
